use sqlparser::ast::Statement;

use super::catalog_query::{CatalogQuery, reads_catalog};
use super::postgres_catalog::PostgresCatalog;
use super::postgres_information_schema::PostgresInformationSchema;
use crate::sql::executor::QueryResult;
use crate::sql::parser::{SqlDialect, parse_sql, parse_sql_with_dialect};

/// Answers queries on `pg_catalog` and `information_schema`.
#[derive(Clone)]
pub struct CatalogRouter {
    pg_catalog: PostgresCatalog,
    information_schema: PostgresInformationSchema,
}

impl CatalogRouter {
    pub fn new(pg_catalog: PostgresCatalog, information_schema: PostgresInformationSchema) -> Self {
        Self {
            pg_catalog,
            information_schema,
        }
    }

    /// Parses what a client sent. Queries on the catalog use operators that
    /// only the PostgreSQL dialect knows; all others are read more leniently.
    pub fn parse(sql: &str) -> crate::Result<Vec<Statement>> {
        if let Ok(statements) = parse_sql_with_dialect(sql, SqlDialect::PostgreSQL)
            && statements.iter().any(is_catalog_query)
        {
            return Ok(statements);
        }
        parse_sql(sql)
    }

    /// The result of a query on the catalog, or `None` for any other statement.
    pub fn route_statement(&self, statement: &Statement) -> crate::Result<Option<QueryResult>> {
        match statement {
            Statement::Query(query) if reads_catalog(query) => {
                let catalog = CatalogQuery {
                    pg_catalog: &self.pg_catalog,
                    information_schema: &self.information_schema,
                };
                catalog.run(query).map(Some)
            }
            _ => Ok(None),
        }
    }
}

fn is_catalog_query(statement: &Statement) -> bool {
    matches!(statement, Statement::Query(query) if reads_catalog(query))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::{Column, Database, Storage, Table, Value};
    use crate::protocol::shared_catalog::SharedCatalogState;
    use crate::yaml::schema::SqlType;
    use std::sync::Arc;

    async fn router_with_tables(names: &[&str]) -> Arc<CatalogRouter> {
        let mut db = Database::new("shop".to_string());
        for name in names {
            let column = Column {
                name: "id".to_string(),
                sql_type: SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            };
            db.add_table(Table::new(name.to_string(), vec![column]))
                .unwrap();
        }
        SharedCatalogState::new(Arc::new(Storage::new(db)))
            .await
            .unwrap()
            .catalog_router
    }

    fn rows(router: &CatalogRouter, sql: &str) -> Vec<Vec<Value>> {
        let statement = crate::sql::parse_sql(sql).unwrap().remove(0);
        router
            .route_statement(&statement)
            .unwrap()
            .unwrap_or_else(|| panic!("{sql} is a catalog query"))
            .rows
    }

    #[tokio::test]
    async fn route_statement_applies_limit_and_offset() {
        let router = router_with_tables(&["a", "b", "c"]).await;

        for table in ["information_schema.tables", "pg_catalog.pg_tables"] {
            let all = rows(&router, &format!("SELECT * FROM {table}"));
            assert!(all.len() >= 3, "{table}");
            assert_eq!(
                rows(&router, &format!("SELECT * FROM {table} OFFSET 1")),
                all[1..],
                "{table}"
            );
            assert_eq!(
                rows(&router, &format!("SELECT * FROM {table} LIMIT 1 OFFSET 2")),
                all[2..3],
                "{table}"
            );
            assert_eq!(
                rows(&router, &format!("SELECT * FROM {table} LIMIT 2")),
                all[..2],
                "{table}"
            );
        }
    }

    #[tokio::test]
    async fn route_statement_rejects_a_negative_offset() {
        let router = router_with_tables(&["a"]).await;
        let statement = crate::sql::parse_sql("SELECT * FROM pg_catalog.pg_tables OFFSET -1")
            .unwrap()
            .remove(0);
        assert!(router.route_statement(&statement).is_err());
    }
}
