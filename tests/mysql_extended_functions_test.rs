mod common;

use common::TestServer;
use mysql::Conn;
use mysql::prelude::*;

fn connect_mysql(server: &TestServer) -> Result<Conn, mysql::Error> {
    server.mysql_client("admin", "password", Some("test"))
}

#[test]
fn test_mysql_substring_index_function() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  test_data:
    columns:
      id: "INTEGER PRIMARY KEY"
      email: "VARCHAR(100)"
    data:
      - id: 1
        email: "john.doe@example.com"
      - id: 2
        email: "jane.smith@company.org"
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test SUBSTRING_INDEX with positive count
    let result: Vec<String> = conn
        .query_map(
            "SELECT SUBSTRING_INDEX(email, '@', 1) FROM test_data ORDER BY id",
            |val: String| val,
        )
        .expect("Failed to query SUBSTRING_INDEX");

    assert_eq!(result[0], "john.doe");
    assert_eq!(result[1], "jane.smith");

    // Test SUBSTRING_INDEX with negative count
    let result: Vec<String> = conn
        .query_map(
            "SELECT SUBSTRING_INDEX(email, '.', -1) FROM test_data ORDER BY id",
            |val: String| val,
        )
        .expect("Failed to query SUBSTRING_INDEX");

    assert_eq!(result[0], "com");
    assert_eq!(result[1], "org");

    // Test SUBSTRING_INDEX with multiple delimiters
    let result: Vec<String> = conn
        .query_map(
            "SELECT SUBSTRING_INDEX('a.b.c.d', '.', 2) AS result",
            |val: String| val,
        )
        .expect("Failed to query SUBSTRING_INDEX");

    assert_eq!(result[0], "a.b");
}

#[test]
fn test_mysql_inet_functions() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  test_data:
    columns:
      id: "INTEGER PRIMARY KEY"
      ip_address: "VARCHAR(15)"
    data:
      - id: 1
        ip_address: "192.168.1.1"
      - id: 2
        ip_address: "10.0.0.1"
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test INET_ATON
    let result: Vec<i64> = conn
        .query_map(
            "SELECT INET_ATON(ip_address) FROM test_data WHERE id = 1",
            |val: i64| val,
        )
        .expect("Failed to query INET_ATON");

    assert_eq!(result[0], 3232235777); // 192.168.1.1 = (192 << 24) + (168 << 16) + (1 << 8) + 1

    // Test INET_NTOA
    let result: Vec<String> = conn
        .query_map("SELECT INET_NTOA(3232235777) AS ip", |val: String| val)
        .expect("Failed to query INET_NTOA");

    assert_eq!(result[0], "192.168.1.1");

    // Test roundtrip
    let result: Vec<String> = conn
        .query_map(
            "SELECT INET_NTOA(INET_ATON(ip_address)) FROM test_data ORDER BY id",
            |val: String| val,
        )
        .expect("Failed to query roundtrip");

    assert_eq!(result[0], "192.168.1.1");
    assert_eq!(result[1], "10.0.0.1");
}

#[test]
fn test_mysql_system_functions() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  dummy:
    columns:
      id: "INTEGER"
    data:
      - id: 1
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test LAST_INSERT_ID
    let result: Vec<i64> = conn
        .query_map("SELECT LAST_INSERT_ID()", |val: i64| val)
        .expect("Failed to query LAST_INSERT_ID");

    assert_eq!(result[0], 0); // Always 0 for read-only mock

    // Test CONNECTION_ID
    let result: Vec<i64> = conn
        .query_map("SELECT CONNECTION_ID()", |val: i64| val)
        .expect("Failed to query CONNECTION_ID");

    assert!(result[0] >= 0); // Should return a valid connection ID

    // Test DATABASE/SCHEMA
    let result: Vec<String> = conn
        .query_map("SELECT DATABASE()", |val: String| val)
        .expect("Failed to query DATABASE");

    assert!(!result[0].is_empty()); // Should return a database name

    // Test USER functions
    let result: Vec<String> = conn
        .query_map("SELECT USER()", |val: String| val)
        .expect("Failed to query USER");

    assert!(result[0].contains("admin")); // Should contain the username

    // Test UUID - just check it returns a valid UUID format
    let result: Vec<String> = conn
        .query_map("SELECT UUID()", |val: String| val)
        .expect("Failed to query UUID");

    assert_eq!(result[0].len(), 36); // UUID format: 8-4-4-4-12 = 36 chars with hyphens
    assert!(result[0].contains('-')); // Should have hyphens
}

#[test]
fn test_mysql_date_arithmetic_functions() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  events:
    columns:
      id: "INTEGER PRIMARY KEY"
      event_date: "DATE"
      days_offset: "INTEGER"
    data:
      - id: 1
        event_date: "2024-01-15"
        days_offset: 7
      - id: 2
        event_date: "2024-06-30"
        days_offset: -10
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test DATE_ADD with DAY interval
    let result: Vec<String> = conn
        .query_map(
            "SELECT DATE_ADD(event_date, days_offset, 'DAY') FROM events WHERE id = 1",
            |val: String| val,
        )
        .expect("Failed to query DATE_ADD");

    assert_eq!(result[0], "2024-01-22");

    // Test DATE_SUB with DAY interval
    let result: Vec<String> = conn
        .query_map(
            "SELECT DATE_SUB(event_date, 10, 'DAY') FROM events WHERE id = 2",
            |val: String| val,
        )
        .expect("Failed to query DATE_SUB");

    assert_eq!(result[0], "2024-06-20");

    // Test DATEDIFF
    let result: Vec<i64> = conn
        .query_map(
            "SELECT DATEDIFF('day', '2024-01-01', '2024-01-15') AS days_diff",
            |val: i64| val,
        )
        .expect("Failed to query DATEDIFF");

    assert_eq!(result[0], 14); // 14 days difference
}
