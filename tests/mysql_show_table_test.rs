//! Keys and defaults as MySQL clients read them.

mod common;

use common::TestServer;
use mysql::prelude::Queryable;

const YAML: &str = r#"
database:
  name: "shop"
  auth:
    username: "admin"
    password: "password"

tables:
  books:
    columns:
      isbn: "VARCHAR(20) PRIMARY KEY"
      author_id: "INTEGER NOT NULL REFERENCES AUTHORS(ID)"
      price: "DECIMAL(8,3) DEFAULT 1.5"
      title: "TEXT NOT NULL DEFAULT 'Untitled'"
      orphan: "INTEGER REFERENCES missing(id)"
    data: []
  authors:
    columns:
      id: "INTEGER PRIMARY KEY"
      email: "VARCHAR(50) UNIQUE"
    data: []
"#;

fn start() -> (TestServer, mysql::Conn) {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let conn = server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect");
    (server, conn)
}

#[test]
fn show_create_table_includes_keys_and_defaults() {
    let (_server, mut conn) = start();
    let (_, books): (String, String) = conn
        .query_first("SHOW CREATE TABLE books")
        .unwrap()
        .unwrap();
    for part in [
        "NOT NULL",
        "decimal(8,3)",
        "DEFAULT",
        "PRIMARY KEY (`isbn`)",
        "FOREIGN KEY (`author_id`) REFERENCES `authors` (`id`)",
    ] {
        assert!(books.contains(part), "{part} in {books}");
    }
    assert!(!books.contains("missing"), "{books}");

    let (_, authors): (String, String) = conn
        .query_first("SHOW CREATE TABLE authors")
        .unwrap()
        .unwrap();
    assert!(
        authors.contains("UNIQUE KEY `email` (`email`)"),
        "{authors}"
    );
}

type ColumnRow = (String, String, String, String, Option<String>, String);

#[test]
fn show_columns_and_information_schema_agree() {
    let (_server, mut conn) = start();
    let shown: Vec<ColumnRow> = conn.query("SHOW COLUMNS FROM books").unwrap();
    let shown: Vec<_> = shown
        .into_iter()
        .map(|(name, _, nullable, key, default, _)| (name, nullable, key, default))
        .collect();
    let row = |name: &str, nullable: &str, key: &str, default: Option<&str>| {
        (
            name.to_string(),
            nullable.to_string(),
            key.to_string(),
            default.map(str::to_string),
        )
    };
    assert_eq!(
        shown,
        [
            row("isbn", "NO", "PRI", None),
            row("author_id", "NO", "MUL", None),
            row("price", "YES", "", Some("1.5")),
            row("title", "NO", "", Some("Untitled")),
            row("orphan", "YES", "", None),
        ]
    );
    let listed: Vec<(String, String, String, Option<String>)> = conn
        .query(
            "SELECT COLUMN_NAME, IS_NULLABLE, COLUMN_KEY, COLUMN_DEFAULT \
             FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'books'",
        )
        .unwrap();
    assert_eq!(listed, shown);
}
