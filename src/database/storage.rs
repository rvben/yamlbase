use dashmap::DashMap;
use std::sync::{Arc, PoisonError};
use tokio::sync::RwLock;

use crate::database::{Database, Value};

/// The database being served. Clones share it, so a replacement is seen by all.
#[derive(Clone)]
pub struct Storage {
    current: Arc<std::sync::RwLock<Arc<Version>>>,
}

/// One loaded version of the database with the indexes that belong to it.
struct Version {
    database: Arc<RwLock<Database>>,
    primary_key_index: DashMap<String, DashMap<Value, usize>>, // table -> pk_value -> row_idx
}

impl Version {
    fn new(database: Database) -> Self {
        let primary_key_index = DashMap::new();
        index_primary_keys(&primary_key_index, &database);
        Self {
            database: Arc::new(RwLock::new(database)),
            primary_key_index,
        }
    }
}

fn index_primary_keys(index: &DashMap<String, DashMap<Value, usize>>, db: &Database) {
    index.clear();
    for (table_name, table) in &db.tables {
        if let Some(pk_idx) = table.primary_key_index {
            let rows = table.rows.iter().enumerate();
            let table_index = rows.map(|(row_idx, row)| (row[pk_idx].clone(), row_idx));
            index.insert(table_name.clone(), table_index.collect());
        }
    }
}

impl Storage {
    pub fn new(database: Database) -> Self {
        Self {
            current: Arc::new(std::sync::RwLock::new(Arc::new(Version::new(database)))),
        }
    }

    fn version(&self) -> Arc<Version> {
        let current = self.current.read().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&current)
    }

    /// The version of the database being served now. It is not updated by
    /// `replace_database`, so ask again instead of keeping it.
    pub fn database(&self) -> Arc<RwLock<Database>> {
        Arc::clone(&self.version().database)
    }

    /// A storage that stays on the version being served now, for a query that
    /// reads the database more than once.
    pub fn snapshot(&self) -> Self {
        Self {
            current: Arc::new(std::sync::RwLock::new(self.version())),
        }
    }

    /// Swaps in a new version of the database along with its indexes. This
    /// waits for nothing: running queries finish on the version they started
    /// with, which is freed after the last of them.
    pub async fn replace_database(&self, new_database: Database) {
        let new = Arc::new(Version::new(new_database));
        let old = {
            let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
            std::mem::replace(&mut *current, new)
        };
        // Freeing a large version takes a while, so it happens outside the lock.
        drop(old);
    }

    /// Rebuilds the indexes after the rows were changed through `database()`.
    pub async fn rebuild_indexes(&self) {
        let version = self.version();
        let db = version.database.read().await;
        index_primary_keys(&version.primary_key_index, &db);
    }

    pub async fn find_by_primary_key(
        &self,
        table_name: &str,
        pk_value: &Value,
    ) -> Option<Vec<Value>> {
        let version = self.version();
        // The index entry is copied out, so it is not held while waiting for
        // the database.
        let row_idx = *version.primary_key_index.get(table_name)?.get(pk_value)?;
        let db = version.database.read().await;
        db.get_table(table_name)?.rows.get(row_idx).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::yaml::parse_yaml_database_str;
    use std::time::Duration;

    fn database(table: &str, name: &str) -> Database {
        let yaml = format!(
            "database:\n  name: d\ntables:\n  {table}:\n    columns:\n      id: \"INTEGER PRIMARY KEY\"\n      name: TEXT\n    data:\n      - id: 1\n        name: {name}\n"
        );
        parse_yaml_database_str(&yaml).unwrap().0
    }

    #[tokio::test]
    async fn replacing_the_database_replaces_its_index() {
        let storage = Storage::new(database("users", "old"));
        storage.rebuild_indexes().await;

        storage.replace_database(database("people", "new")).await;
        let id = Value::Integer(1);
        assert_eq!(storage.find_by_primary_key("users", &id).await, None);
        assert_eq!(
            storage.find_by_primary_key("people", &id).await,
            Some(vec![id.clone(), Value::Text("new".to_string())])
        );
    }

    #[tokio::test]
    async fn a_replacement_does_not_wait_for_a_running_query() {
        let storage = Storage::new(database("users", "old"));
        let query = storage.snapshot();
        let db = query.database();
        let reading = db.read().await;

        tokio::time::timeout(
            Duration::from_secs(5),
            storage.replace_database(database("users", "new")),
        )
        .await
        .expect("the replacement must not wait for the query");

        // The query can lock again and keeps seeing the version it started on.
        let id = Value::Integer(1);
        let row = tokio::time::timeout(
            Duration::from_secs(5),
            query.find_by_primary_key("users", &id),
        )
        .await
        .expect("the query must not wait for the replacement");
        assert_eq!(row.unwrap()[1], Value::Text("old".to_string()));
        drop(reading);

        let row = storage.find_by_primary_key("users", &id).await;
        assert_eq!(row.unwrap()[1], Value::Text("new".to_string()));
    }

    #[tokio::test]
    async fn the_index_is_ready_as_soon_as_the_storage_is() {
        let storage = Storage::new(database("users", "Ann"));
        let row = storage
            .find_by_primary_key("users", &Value::Integer(1))
            .await;
        assert_eq!(row.unwrap()[1], Value::Text("Ann".to_string()));
    }

    #[tokio::test]
    async fn a_replacement_reaches_clones() {
        let storage = Storage::new(database("users", "old"));
        let clone = storage.clone();
        storage.replace_database(database("people", "new")).await;
        assert!(clone.database().read().await.get_table("people").is_some());
    }
}
