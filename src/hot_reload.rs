use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tracing::{error, info};

use crate::database::Database;
use crate::yaml::FileWatcher;
use crate::yaml::parser::parse_yaml_database;
use crate::yaml::schema::AuthConfig;

/// Manages hot reloading of YAML database files
pub struct HotReloadManager {
    yaml_path: PathBuf,
    database: Arc<RwLock<Database>>,
    auth_config: Arc<RwLock<Option<AuthConfig>>>,
    reload_task: Option<JoinHandle<()>>,
}

impl HotReloadManager {
    /// Create a new hot reload manager
    pub fn new(
        yaml_path: PathBuf,
        database: Arc<RwLock<Database>>,
        auth_config: Arc<RwLock<Option<AuthConfig>>>,
    ) -> Self {
        Self {
            yaml_path,
            database,
            auth_config,
            reload_task: None,
        }
    }

    /// Start watching for file changes
    pub async fn start_watching(&mut self) -> crate::Result<()> {
        self.stop_watching().await;

        let yaml_path = self.yaml_path.clone();
        let database = Arc::clone(&self.database);
        let auth_config = Arc::clone(&self.auth_config);

        let (watcher, mut changes) = FileWatcher::new(yaml_path.clone());
        watcher
            .start()
            .map_err(|e| crate::YamlBaseError::Io(std::io::Error::other(e)))?;

        self.reload_task = Some(tokio::spawn(async move {
            while changes.recv().await.is_some() {
                match Self::reload_database(&yaml_path, &database, &auth_config).await {
                    Ok(stats) => info!(
                        "Reloaded {} tables with {} rows",
                        stats.table_count, stats.total_rows
                    ),
                    Err(e) => error!("Reload failed, keeping the previous data: {e}"),
                }
            }
        }));
        Ok(())
    }

    /// Reload the database from the YAML file
    async fn reload_database(
        yaml_path: &Path,
        database: &Arc<RwLock<Database>>,
        auth_config: &Arc<RwLock<Option<AuthConfig>>>,
    ) -> crate::Result<ReloadStats> {
        // Parse the new database
        let (new_db, new_auth) = parse_yaml_database(yaml_path).await?;

        // Get statistics before replacing
        let stats = ReloadStats {
            table_count: new_db.tables.len(),
            total_rows: new_db.tables.values().map(|t| t.rows.len()).sum(),
        };

        // Replace the database atomically
        {
            let mut db_guard = database.write().await;
            *db_guard = new_db;
        }

        // Replace auth config atomically
        {
            let mut auth_guard = auth_config.write().await;
            *auth_guard = new_auth;
        }

        Ok(stats)
    }

    /// Stop watching for file changes
    pub async fn stop_watching(&mut self) {
        if let Some(task) = self.reload_task.take() {
            // The watcher stops once the task that listens to it is gone.
            task.abort();
            info!("Stopped watching for file changes");
        }
    }
}

impl Drop for HotReloadManager {
    fn drop(&mut self) {
        if let Some(task) = &self.reload_task {
            task.abort();
        }
    }
}

struct ReloadStats {
    table_count: usize,
    total_rows: usize,
}

/// Extension trait for Database to support validation before hot reload
impl Database {
    /// Validate that a new database schema is compatible with the current one
    pub fn validate_schema_compatibility(&self, new_db: &Database) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();

        // Check for tables that exist in both old and new
        for (table_name, old_table) in &self.tables {
            if let Some(new_table) = new_db.tables.get(table_name) {
                // Check column compatibility
                for old_col in &old_table.columns {
                    if let Some(new_col) = new_table.columns.iter().find(|c| c.name == old_col.name)
                    {
                        // Warn about type changes
                        if old_col.sql_type != new_col.sql_type {
                            errors.push(format!(
                                "Table '{}': Column '{}' type changed from {:?} to {:?}",
                                table_name, old_col.name, old_col.sql_type, new_col.sql_type
                            ));
                        }
                    }
                }
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_hot_reload_detection() {
        // Create a temporary YAML file
        let temp_dir = tempfile::tempdir().unwrap();
        let file_path = temp_dir.path().join("test.yaml");

        // Write initial content
        tokio::fs::write(
            &file_path,
            r#"database:
  name: test_db

tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
    data:
      - id: 1
        name: "Alice"
"#,
        )
        .await
        .unwrap();

        // Parse initial database
        let (db, auth) = parse_yaml_database(&file_path).await.unwrap();

        let database = Arc::new(RwLock::new(db));
        let auth_config = Arc::new(RwLock::new(auth));

        // Verify initial data
        {
            let db = database.read().await;
            assert_eq!(db.tables.len(), 1);
            assert!(db.tables.contains_key("users"));
            let users_table = db.tables.get("users").unwrap();
            assert_eq!(users_table.rows.len(), 1);
        }

        // Test reload_database directly without file watching
        // Write new content
        tokio::fs::write(
            &file_path,
            r#"database:
  name: test_db

tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
    data:
      - id: 1
        name: "Alice"
      - id: 2
        name: "Bob"
"#,
        )
        .await
        .unwrap();

        // Reload database directly
        let stats = HotReloadManager::reload_database(&file_path, &database, &auth_config)
            .await
            .unwrap();

        // Verify reloaded data
        assert_eq!(stats.table_count, 1);
        assert_eq!(stats.total_rows, 2);

        let db = database.read().await;
        assert_eq!(db.tables.len(), 1);
        let users_table = db.tables.get("users").unwrap();
        assert_eq!(users_table.rows.len(), 2);
    }

    #[tokio::test]
    async fn watching_reloads_every_change_until_stopped() {
        let yaml = |name: &str| format!("database:\n  name: {name}\ntables: {{}}\n");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db.yaml");
        std::fs::write(&path, yaml("first")).unwrap();
        let (db, auth) = parse_yaml_database(&path).await.unwrap();
        let database = Arc::new(RwLock::new(db));
        let mut manager = HotReloadManager::new(
            path.clone(),
            Arc::clone(&database),
            Arc::new(RwLock::new(auth)),
        );
        manager.start_watching().await.unwrap();

        for name in ["second", "the-third"] {
            std::fs::write(&path, yaml(name)).unwrap();
            let reloaded = async {
                while database.read().await.name != name {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            };
            tokio::time::timeout(std::time::Duration::from_secs(20), reloaded)
                .await
                .unwrap_or_else(|_| panic!("{name} was not loaded"));
        }

        manager.stop_watching().await;
        std::fs::write(&path, yaml("after-stopping")).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(database.read().await.name, "the-third");
    }
}
