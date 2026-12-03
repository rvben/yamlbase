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

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

#[test]
fn show_processlist_lists_the_current_connection() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<mysql::Row> = conn.query("SHOW FULL PROCESSLIST").expect("processlist");
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    let columns: Vec<String> = row
        .columns_ref()
        .iter()
        .map(|c| c.name_str().to_string())
        .collect();
    assert_eq!(
        columns,
        [
            "Id", "User", "Host", "db", "Command", "Time", "State", "Info"
        ]
    );
    assert_eq!(row.get::<String, _>("User").as_deref(), Some("admin"));
    assert_eq!(row.get::<String, _>("db").as_deref(), Some("shop"));
}

#[test]
fn show_warnings_and_errors_are_empty_result_sets() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    for sql in ["SHOW WARNINGS", "SHOW ERRORS"] {
        let rows: Vec<mysql::Row> = conn.query(sql).expect(sql);
        assert!(rows.is_empty(), "{sql}");
    }
    let ping: Vec<i64> = conn.query("SELECT 1").expect("in sync");
    assert_eq!(ping, vec![1]);
}

#[test]
fn show_grants_reports_read_only_access_for_the_configured_user() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<mysql::Row> = conn.query("SHOW GRANTS").expect("grants");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].columns_ref()[0].name_str(), "Grants for admin@%");
    assert_eq!(
        rows[0].get::<String, _>(0).as_deref(),
        Some("GRANT SELECT ON `shop`.* TO 'admin'@'%'")
    );
}
