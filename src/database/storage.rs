use dashmap::DashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

use crate::database::{Database, Value};

pub struct Storage {
    database: Arc<RwLock<Database>>,
    primary_key_index: Arc<DashMap<String, DashMap<Value, usize>>>, // table -> pk_value -> row_idx
}

impl Storage {
    pub fn new(database: Database) -> Self {
        let storage = Self {
            database: Arc::new(RwLock::new(database)),
            primary_key_index: Arc::new(DashMap::new()),
        };

        // Build initial indexes - try to spawn if in tokio context, otherwise do it synchronously
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn({
                let storage = storage.clone();
                async move {
                    storage.rebuild_indexes().await;
                }
            });
        } else {
            // We're not in a tokio runtime, build indexes synchronously
            // This is mainly for benchmarks and tests that don't run in async context
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                storage.rebuild_indexes().await;
            });
        }

        storage
    }

    pub fn database(&self) -> Arc<RwLock<Database>> {
        Arc::clone(&self.database)
    }

    /// Swaps in a new version of the database along with its indexes.
    ///
    /// Queries lock the database for reading and lock it again for subqueries,
    /// set operations and primary key lookups. The lock is fair, so a writer
    /// waiting in its queue would block that second read while the first one
    /// blocks the writer. This therefore takes the lock only when it is free.
    pub async fn replace_database(&self, new_database: Database) {
        loop {
            if let Ok(mut db) = self.database.try_write() {
                *db = new_database;
                self.index_primary_keys(&db);
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub async fn rebuild_indexes(&self) {
        let db = self.database.read().await;
        self.index_primary_keys(&db);
    }

    fn index_primary_keys(&self, db: &Database) {
        self.primary_key_index.retain(|table_name, _| {
            db.tables
                .get(table_name)
                .is_some_and(|table| table.primary_key_index.is_some())
        });

        for (table_name, table) in &db.tables {
            if let Some(pk_idx) = table.primary_key_index {
                let table_index = self
                    .primary_key_index
                    .entry(table_name.clone())
                    .or_default();

                table_index.clear();

                for (row_idx, row) in table.rows.iter().enumerate() {
                    let pk_value = row[pk_idx].clone();
                    table_index.insert(pk_value, row_idx);
                }
            }
        }
    }

    pub async fn find_by_primary_key(
        &self,
        table_name: &str,
        pk_value: &Value,
    ) -> Option<Vec<Value>> {
        // The index entry is copied out: holding it while waiting for the
        // database would block `replace_database`, which updates the index.
        let row_idx = *self.primary_key_index.get(table_name)?.get(pk_value)?;
        let db = self.database.read().await;
        db.get_table(table_name)?.rows.get(row_idx).cloned()
    }
}

impl Clone for Storage {
    fn clone(&self) -> Self {
        Self {
            database: Arc::clone(&self.database),
            primary_key_index: Arc::clone(&self.primary_key_index),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::yaml::parse_yaml_database_str;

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
    async fn a_running_query_can_lock_again_while_a_replacement_waits() {
        let storage = Storage::new(database("users", "old"));
        storage.rebuild_indexes().await;
        let db = storage.database();
        let query = db.read().await;

        let replacement = tokio::spawn({
            let storage = storage.clone();
            async move { storage.replace_database(database("users", "new")).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!replacement.is_finished());

        let id = Value::Integer(1);
        let row = tokio::time::timeout(
            Duration::from_secs(5),
            storage.find_by_primary_key("users", &id),
        )
        .await
        .expect("the second read must not wait for the replacement");
        assert_eq!(row.unwrap()[1], Value::Text("old".to_string()));

        drop(query);
        tokio::time::timeout(Duration::from_secs(5), replacement)
            .await
            .expect("the replacement must finish once the query has")
            .unwrap();
        let row = storage.find_by_primary_key("users", &id).await;
        assert_eq!(row.unwrap()[1], Value::Text("new".to_string()));
    }
}
