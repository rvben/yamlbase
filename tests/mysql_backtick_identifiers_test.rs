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
      note: "VARCHAR(50)"
    data:
      - id: 1
        status: "active"
        note: "John's order"
      - id: 2
        status: "closed"
        note: "plain"
"#;

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

#[test]
fn backtick_quoted_identifiers_select_from_table() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<(i64, String)> = conn
        .query("SELECT `id`, `status` FROM `orders` WHERE `status` = 'active'")
        .expect("backtick query");
    assert_eq!(rows, vec![(1, "active".to_string())]);
}

#[test]
fn backtick_identifiers_mix_with_escaped_string_literals() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let ids: Vec<i64> = conn
        .query("SELECT `id` FROM `orders` WHERE `note` = 'John''s order'")
        .expect("mixed quote query");
    assert_eq!(ids, vec![1]);
}

#[test]
fn backtick_alias_is_used_as_column_name() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let result = conn
        .query_iter("SELECT `id` AS `order id` FROM `orders` ORDER BY `id`")
        .expect("alias query");
    let names: Vec<String> = result
        .columns()
        .as_ref()
        .iter()
        .map(|c| c.name_str().to_string())
        .collect();
    assert_eq!(names, vec!["order id".to_string()]);
}
