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

#[test]
fn allow_anonymous_accepts_any_credentials() {
    let server = TestServer::start_mysql_with_yaml_and_args(YAML, &["--allow-anonymous"]);

    for (user, password) in [("admin", "password"), ("someone", "wrong"), ("", "")] {
        let mut conn = server
            .mysql_client(user, password, Some("shop"))
            .unwrap_or_else(|e| panic!("{user:?}/{password:?} should connect: {e}"));
        let ids: Vec<i64> = conn.query("SELECT id FROM orders").expect("query");
        assert_eq!(ids, vec![1]);
    }
}

#[test]
fn credentials_are_required_without_allow_anonymous() {
    let server = TestServer::start_mysql_with_yaml(YAML);

    assert!(
        server
            .mysql_client("admin", "password", Some("shop"))
            .is_ok()
    );
    assert!(server.mysql_client("admin", "wrong", Some("shop")).is_err());
    assert!(
        server
            .mysql_client("someone", "password", Some("shop"))
            .is_err()
    );
    assert!(server.mysql_client("", "", Some("shop")).is_err());
}
