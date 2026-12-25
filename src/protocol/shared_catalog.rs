use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;

use super::catalog_router::CatalogRouter;
use super::postgres_catalog::PostgresCatalog;
use super::postgres_information_schema::PostgresInformationSchema;
use crate::database::Storage;

/// Shared catalog state that persists across connections
pub struct SharedCatalogState {
    pub catalog_router: Arc<CatalogRouter>,
}

impl SharedCatalogState {
    pub async fn new(storage: Arc<Storage>) -> crate::Result<Self> {
        // Initialize catalog and information schema with user tables
        let mut catalog = PostgresCatalog::new(storage.clone());
        let mut information_schema = PostgresInformationSchema::new(storage.clone());

        // Add user tables to catalog and information schema
        let db_arc = storage.database();
        let db = db_arc.read().await;

        catalog.add_database(&db);
        information_schema.add_database(&db);
        info!("Catalog built for {} tables", db.tables.len());

        drop(db);

        Ok(Self {
            catalog_router: Arc::new(CatalogRouter::new(catalog, information_schema)),
        })
    }
}

pub type SharedCatalog = Arc<RwLock<SharedCatalogState>>;

/// Create a new shared catalog instance
pub async fn create_shared_catalog(storage: Arc<Storage>) -> crate::Result<SharedCatalog> {
    let state = SharedCatalogState::new(storage).await?;
    Ok(Arc::new(RwLock::new(state)))
}
