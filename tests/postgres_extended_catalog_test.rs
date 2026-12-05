//! Catalog tables queried over the extended protocol (prepared statements),
//! which is how drivers such as tokio-postgres send every `query` call.

mod common;

use common::TestServer;
use postgres::{Client, NoTls, SimpleQueryMessage};
use std::io::Write;

const YAML: &str = r#"
database:
  name: "shop"
  auth:
    username: "admin"
    password: "password"

tables:
  orders:
    columns:
      id: "INTEGER PRIMARY KEY"
      status: "VARCHAR(20)"
    data:
      - id: 1
        status: "a"
  customers:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(20)"
    data:
      - id: 10
        name: "ann"
"#;

struct Fixture {
    _yaml: tempfile::NamedTempFile,
    _server: TestServer,
    client: Client,
}

fn fixture() -> Fixture {
    let mut yaml = tempfile::NamedTempFile::new().expect("temp file");
    yaml.write_all(YAML.as_bytes()).expect("write yaml");
    let server = TestServer::start_postgres(yaml.path().to_str().expect("utf-8 path"));
    let client = Client::connect(
        &format!(
            "host=127.0.0.1 port={} user=admin password=password dbname=shop",
            server.port
        ),
        NoTls,
    )
    .expect("connect");
    Fixture {
        _yaml: yaml,
        _server: server,
        client,
    }
}

/// Every row as text, read over the simple query protocol.
fn simple_rows(client: &mut Client, sql: &str) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    for message in client
        .simple_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    {
        if let SimpleQueryMessage::Row(row) = message {
            columns = row.columns().iter().map(|c| c.name().to_string()).collect();
            rows.push(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_string))
                    .collect(),
            );
        }
    }
    (columns, rows)
}

/// The same query over the extended protocol must describe the columns the
/// rows actually carry, and return the same rows as the simple protocol.
#[test]
fn prepared_catalog_queries_describe_the_returned_columns() {
    let mut fx = fixture();

    for table in [
        "information_schema.tables",
        "information_schema.columns",
        "information_schema.schemata",
        "pg_catalog.pg_tables",
        "pg_catalog.pg_namespace",
        "pg_catalog.pg_database",
    ] {
        let sql = format!("SELECT * FROM {table}");
        let (simple_columns, simple) = simple_rows(&mut fx.client, &sql);
        assert!(!simple.is_empty(), "{table} has rows");

        let statement = fx
            .client
            .prepare(&sql)
            .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
        let described: Vec<String> = statement
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        assert_eq!(described, simple_columns, "{table} described columns");

        let rows = fx
            .client
            .query(&statement, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), simple.len(), "{table} row count");
        for (row, expected) in rows.iter().zip(&simple) {
            assert_eq!(row.len(), expected.len(), "{table} row width");
            for (i, column) in row.columns().iter().enumerate() {
                if matches!(
                    *column.type_(),
                    postgres::types::Type::TEXT
                        | postgres::types::Type::VARCHAR
                        | postgres::types::Type::NAME
                ) {
                    let value: Option<String> = row.get(i);
                    assert_eq!(value, expected[i], "{table}.{}", column.name());
                }
            }
        }
    }
}

#[test]
fn prepared_catalog_query_pages_with_limit_and_offset() {
    let mut fx = fixture();

    let (_, all) = simple_rows(&mut fx.client, "SELECT * FROM information_schema.tables");
    assert!(all.len() >= 2);
    let rows = fx
        .client
        .query(
            "SELECT * FROM information_schema.tables LIMIT 1 OFFSET 1",
            &[],
        )
        .expect("paged catalog query");
    assert_eq!(rows.len(), 1);
}
