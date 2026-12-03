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
    data:
      - id: 1
"#;

fn database(conn: &mut mysql::Conn) -> String {
    let rows: Vec<String> = conn.query("SELECT DATABASE()").expect("DATABASE()");
    rows.into_iter().next().expect("one row")
}

#[test]
fn use_switches_the_current_database() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect");
    assert_eq!(database(&mut conn), "shop");

    conn.query_drop("USE information_schema").expect("use");
    assert_eq!(database(&mut conn), "information_schema");

    conn.query_drop("USE `shop`;").expect("use quoted");
    assert_eq!(database(&mut conn), "shop");
}

#[test]
fn use_unknown_database_fails_with_1049_and_keeps_the_current_one() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect");

    match conn.query_drop("USE nonexistent").expect_err("unknown db") {
        mysql::Error::MySqlError(e) => {
            assert_eq!((e.code, e.state.as_str()), (1049, "42000"));
        }
        other => panic!("expected server error, got {other:?}"),
    }
    assert_eq!(database(&mut conn), "shop");
}

#[test]
fn use_is_per_connection() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut first = server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect");
    let mut second = server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect");

    first.query_drop("USE information_schema").expect("use");
    assert_eq!(database(&mut first), "information_schema");
    assert_eq!(database(&mut second), "shop");
}

#[test]
fn switch_database_command_uses_the_same_rules() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect");

    conn.select_db("information_schema").expect("COM_INIT_DB");
    assert_eq!(database(&mut conn), "information_schema");
    assert!(conn.select_db("nonexistent").is_err());
    assert_eq!(database(&mut conn), "information_schema");
}
