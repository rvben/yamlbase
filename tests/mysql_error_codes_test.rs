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
        status: "active"
"#;

/// Returns (code, sqlstate) of the server error for `sql`, then checks the
/// connection still answers a valid query.
fn error_of(conn: &mut mysql::Conn, sql: &str) -> (u16, String) {
    let err = conn
        .query_drop(sql)
        .expect_err(&format!("{sql} should fail"));
    let result = match err {
        mysql::Error::MySqlError(e) => (e.code, e.state),
        other => panic!("{sql}: expected a server error, got {other:?}"),
    };
    let ping: Vec<i64> = conn.query("SELECT 1").expect("connection usable");
    assert_eq!(ping, vec![1]);
    result
}

#[test]
fn errors_carry_mysql_codes_and_sqlstates() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect");

    assert_eq!(
        error_of(&mut conn, "SELECT * FROM missing"),
        (1146, "42S02".to_string())
    );
    assert_eq!(
        error_of(&mut conn, "SELECT nope FROM orders"),
        (1054, "42S22".to_string())
    );
    assert_eq!(
        error_of(&mut conn, "SELECT NO_SUCH_FUNCTION(1)"),
        (1235, "42000".to_string())
    );
    assert_eq!(
        error_of(&mut conn, "INSERT INTO orders VALUES (2, 'x')"),
        (1235, "42000".to_string())
    );
    assert_eq!(error_of(&mut conn, "SELEC 1"), (1064, "42000".to_string()));
}
