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
    data:
      - id: 1
        name: "Alice"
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
fn table_constraints_list_primary_and_foreign_keys() {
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
        ],
        "a table without a primary key (notes) has no PRIMARY constraint"
    );
}

#[test]
fn statistics_list_one_row_per_primary_key_column() {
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
