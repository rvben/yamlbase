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
  orders:
    columns:
      id: "INTEGER PRIMARY KEY"
      status: "VARCHAR(20)"
    data:
      - id: 1
        status: "a"
      - id: 2
        status: "b"
      - id: 3
        status: "a"
"#;

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

fn one_int(conn: &mut mysql::Conn, sql: &str) -> i64 {
    let rows: Vec<i64> = conn.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), 1, "{sql}");
    rows[0]
}

#[test]
fn set_transaction_statements_are_accepted() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    for sql in [
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET GLOBAL TRANSACTION READ ONLY",
        "set session transaction read only",
    ] {
        conn.query_drop(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(one_int(&mut conn, "SELECT 1"), 1);
}

#[test]
fn malformed_set_transaction_is_a_syntax_error() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    for sql in [
        "SET TRANSACTION GARBAGE",
        "SET TRANSACTION ISOLATION LEVEL",
        "SET SESSION TRANSACTION READ ONLY, ISOLATION LEVEL SOMETIMES",
        "SET TRANSACTION READ ONLY, READ WRITE",
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED, ISOLATION LEVEL SERIALIZABLE",
        "SET TRANSACTION READ ONLY,",
    ] {
        let error = conn
            .query_drop(sql)
            .expect_err(&format!("{sql} must be rejected"));
        assert!(
            matches!(error, mysql::Error::MySqlError(ref server) if server.code == 1064),
            "{sql}: {error}"
        );
    }
    conn.query_drop("SET TRANSACTION READ ONLY, ISOLATION LEVEL SERIALIZABLE")
        .expect("a characteristic list is accepted");
    conn.query_drop("SET TRANSACTION READ /* note */ ONLY")
        .expect("comments between the words are ignored");
    assert_eq!(one_int(&mut conn, "SELECT 1"), 1);
}

#[test]
fn found_rows_reports_the_previous_select() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let _: Vec<i64> = conn.query("SELECT id FROM orders").expect("select");
    assert_eq!(one_int(&mut conn, "SELECT FOUND_ROWS()"), 3);

    let _: Vec<i64> = conn
        .query("SELECT id FROM orders WHERE status = 'b'")
        .expect("select");
    assert_eq!(one_int(&mut conn, "SELECT FOUND_ROWS()"), 1);

    // FOUND_ROWS() is itself a one-row SELECT.
    assert_eq!(one_int(&mut conn, "SELECT FOUND_ROWS()"), 1);
}

#[test]
fn found_rows_is_per_connection() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut first = connect(&server);
    let mut second = connect(&server);

    let _: Vec<i64> = first.query("SELECT id FROM orders").expect("select");
    let _: Vec<i64> = second
        .query("SELECT id FROM orders WHERE status = 'a' AND id > 1")
        .expect("select");
    // Three rows were returned on the first connection, one on the second.
    assert_eq!(one_int(&mut first, "SELECT FOUND_ROWS()"), 3);
    assert_eq!(one_int(&mut second, "SELECT FOUND_ROWS()"), 1);
}

#[test]
fn row_count_is_minus_one_after_a_select() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let _: Vec<i64> = conn.query("SELECT id FROM orders").expect("select");
    assert_eq!(one_int(&mut conn, "SELECT ROW_COUNT()"), -1);
}

#[test]
fn explain_select_describes_a_scan_of_the_first_table() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<mysql::Row> = conn
        .query("EXPLAIN SELECT * FROM orders WHERE status = 'a'")
        .expect("explain");
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        row.get::<String, _>("select_type").as_deref(),
        Some("SIMPLE")
    );
    assert_eq!(row.get::<String, _>("table").as_deref(), Some("orders"));
    assert_eq!(row.get::<String, _>("type").as_deref(), Some("ALL"));
    assert_eq!(row.get::<String, _>("rows").as_deref(), Some("3"));
}

#[test]
fn explain_validates_the_statement() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    match conn
        .query_drop("EXPLAIN SELECT * FROM missing")
        .expect_err("unknown table")
    {
        mysql::Error::MySqlError(e) => assert_eq!(e.code, 1146),
        other => panic!("expected server error, got {other:?}"),
    }
    assert_eq!(one_int(&mut conn, "SELECT 1"), 1);
}

#[test]
fn explain_table_is_describe() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let fields: Vec<String> = conn
        .query_map("EXPLAIN orders", |row: mysql::Row| {
            row.get::<String, _>(0).expect("field")
        })
        .expect("explain table");
    assert_eq!(fields, vec!["id", "status"]);
}
