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
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
      email: "VARCHAR(100) UNIQUE"
    data:
      - id: 1
        name: "Alice"
        email: "alice@example.com"
  orders:
    columns:
      id: "INTEGER PRIMARY KEY"
      user_id: "INTEGER REFERENCES users(id)"
    data:
      - id: 1
        user_id: 1
  notes:
    columns:
      body: "TEXT"
    data:
      - body: "x"
"#;

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

#[test]
fn table_constraints_list_primary_unique_and_foreign_keys() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let mut rows: Vec<(String, String, String)> = conn
        .query(
            "SELECT TABLE_NAME, CONSTRAINT_NAME, CONSTRAINT_TYPE \
             FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS",
        )
        .expect("table_constraints");
    rows.sort();

    assert_eq!(
        rows,
        vec![
            (
                "orders".to_string(),
                "PRIMARY".to_string(),
                "PRIMARY KEY".to_string()
            ),
            (
                "orders".to_string(),
                "fk_orders_user_id".to_string(),
                "FOREIGN KEY".to_string()
            ),
            (
                "users".to_string(),
                "PRIMARY".to_string(),
                "PRIMARY KEY".to_string()
            ),
            (
                "users".to_string(),
                "email".to_string(),
                "UNIQUE".to_string()
            ),
        ],
        "a table without a primary key (notes) has no PRIMARY constraint"
    );
}

#[test]
fn statistics_list_one_row_per_indexed_column() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let mut rows: Vec<(String, i64, String, i64, String)> = conn
        .query(
            "SELECT TABLE_NAME, NON_UNIQUE, INDEX_NAME, SEQ_IN_INDEX, COLUMN_NAME \
             FROM INFORMATION_SCHEMA.STATISTICS",
        )
        .expect("statistics");
    rows.sort();

    assert_eq!(
        rows,
        vec![
            (
                "orders".to_string(),
                0,
                "PRIMARY".to_string(),
                1,
                "id".to_string()
            ),
            (
                "users".to_string(),
                0,
                "PRIMARY".to_string(),
                1,
                "id".to_string()
            ),
            (
                "users".to_string(),
                0,
                "email".to_string(),
                1,
                "email".to_string()
            ),
        ]
    );
}

#[test]
fn select_star_returns_the_full_statistics_column_set() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<mysql::Row> = conn
        .query("SELECT * FROM INFORMATION_SCHEMA.STATISTICS")
        .expect("statistics");
    assert!(!rows.is_empty());
    assert_eq!(rows[0].len(), 18);
}

#[test]
fn where_clauses_filter_catalog_rows() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let constraints: Vec<(String, String)> = conn
        .query(
            "SELECT CONSTRAINT_NAME, TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'orders' ORDER BY CONSTRAINT_NAME",
        )
        .expect("table_constraints");
    assert_eq!(
        constraints,
        vec![
            ("PRIMARY".to_string(), "shop".to_string()),
            ("fk_orders_user_id".to_string(), "shop".to_string()),
        ]
    );

    let indexes: Vec<String> = conn
        .query(
            "SELECT INDEX_NAME FROM information_schema.statistics \
             WHERE table_name = 'users' AND non_unique = 0 ORDER BY index_name LIMIT 1",
        )
        .expect("statistics");
    assert_eq!(indexes, vec!["PRIMARY".to_string()]);
}

#[test]
fn key_columns_join_to_their_constraints() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let mut keys: Vec<(String, String, String)> = conn
        .query(
            "SELECT k.TABLE_NAME, k.COLUMN_NAME, c.CONSTRAINT_TYPE \
             FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE k \
             JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS c \
               ON c.TABLE_NAME = k.TABLE_NAME AND c.CONSTRAINT_NAME = k.CONSTRAINT_NAME",
        )
        .expect("join");
    keys.sort();
    let key = |t: &str, c: &str, k: &str| (t.to_string(), c.to_string(), k.to_string());
    assert_eq!(
        keys,
        vec![
            key("orders", "id", "PRIMARY KEY"),
            key("orders", "user_id", "FOREIGN KEY"),
            key("users", "email", "UNIQUE"),
            key("users", "id", "PRIMARY KEY"),
        ]
    );
}

#[test]
fn unknown_catalog_column_is_reported_as_unknown_column() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    match conn.query_drop("SELECT DOES_NOT_EXIST FROM INFORMATION_SCHEMA.STATISTICS") {
        Err(mysql::Error::MySqlError(e)) => assert_eq!(e.code, 1054, "{}", e.message),
        other => panic!("expected ER_BAD_FIELD_ERROR, got {other:?}"),
    }
    let ping: Vec<i64> = conn.query("SELECT 9").expect("connection in sync");
    assert_eq!(ping, vec![9]);
}

#[test]
fn unmodeled_catalog_tables_return_no_rows() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<mysql::Row> = conn
        .query("SELECT * FROM INFORMATION_SCHEMA.ROUTINES WHERE ROUTINE_SCHEMA = 'shop'")
        .expect("routines");
    assert!(rows.is_empty());
}

#[test]
fn catalog_name_inside_a_string_literal_queries_user_tables() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<String> = conn
        .query("SELECT body FROM notes WHERE body <> 'information_schema.tables'")
        .expect("user table");
    assert_eq!(rows, vec!["x".to_string()]);
}
