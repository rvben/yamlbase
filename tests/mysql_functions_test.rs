mod common;

use common::TestServer;
use mysql::Conn;
use mysql::prelude::*;

fn connect_mysql(server: &TestServer) -> Result<Conn, mysql::Error> {
    server.mysql_client("admin", "password", Some("test"))
}

#[test]
fn test_mysql_ifnull_isnull_functions() {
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
      value: "VARCHAR(50)"
      nullable_value: "VARCHAR(50)"
    data:
      - id: 1
        value: "data1"
        nullable_value: null
      - id: 2
        value: "data2"
        nullable_value: "not_null"
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test IFNULL function
    let result: Vec<String> = conn
        .query_map(
            "SELECT IFNULL(nullable_value, 'default') FROM test_data ORDER BY id",
            |val: String| val,
        )
        .expect("Failed to query IFNULL");

    assert_eq!(result[0], "default");
    assert_eq!(result[1], "not_null");

    // Test ISNULL function
    let result: Vec<i32> = conn
        .query_map(
            "SELECT ISNULL(nullable_value) FROM test_data ORDER BY id",
            |val: i32| val,
        )
        .expect("Failed to query ISNULL");

    assert_eq!(result[0], 1); // null value returns 1
    assert_eq!(result[1], 0); // non-null value returns 0
}

#[test]
fn test_mysql_date_time_functions() {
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

    // Test CURDATE
    let result: Vec<String> = conn
        .query_map("SELECT CURDATE()", |val: String| val)
        .expect("Failed to query CURDATE");

    assert!(!result.is_empty());
    assert!(result[0].len() == 10); // YYYY-MM-DD format
    assert!(result[0].contains('-'));

    // Test CURTIME
    let result: Vec<String> = conn
        .query_map("SELECT CURTIME()", |val: String| val)
        .expect("Failed to query CURTIME");

    assert!(!result.is_empty());
    assert!(result[0].len() == 8); // HH:MM:SS format
    assert!(result[0].contains(':'));

    // Test NOW
    let result: Vec<String> = conn
        .query_map("SELECT NOW()", |val: String| val)
        .expect("Failed to query NOW");

    assert!(!result.is_empty());
    assert!(result[0].len() == 19); // YYYY-MM-DD HH:MM:SS format
    assert!(result[0].contains('-'));
    assert!(result[0].contains(':'));
}

#[test]
fn test_mysql_find_in_set_function() {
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
      tags: "VARCHAR(100)"
    data:
      - id: 1
        tags: "red,green,blue"
      - id: 2
        tags: "apple,orange,banana"
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test FIND_IN_SET - found case
    let result: Vec<i64> = conn
        .query_map(
            "SELECT FIND_IN_SET('green', tags) FROM test_data WHERE id = 1",
            |val: i64| val,
        )
        .expect("Failed to query FIND_IN_SET");

    assert_eq!(result[0], 2); // 'green' is at position 2

    // Test FIND_IN_SET - not found case
    let result: Vec<i64> = conn
        .query_map(
            "SELECT FIND_IN_SET('yellow', tags) FROM test_data WHERE id = 1",
            |val: i64| val,
        )
        .expect("Failed to query FIND_IN_SET");

    assert_eq!(result[0], 0); // 'yellow' not found, returns 0

    // Test FIND_IN_SET - another found case
    let result: Vec<i64> = conn
        .query_map(
            "SELECT FIND_IN_SET('banana', tags) FROM test_data WHERE id = 2",
            |val: i64| val,
        )
        .expect("Failed to query FIND_IN_SET");

    assert_eq!(result[0], 3); // 'banana' is at position 3
}

#[test]
fn test_mysql_coalesce_function() {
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
      val1: "VARCHAR(50)"
      val2: "VARCHAR(50)"
      val3: "VARCHAR(50)"
    data:
      - id: 1
        val1: null
        val2: null
        val3: "third"
      - id: 2
        val1: "first"
        val2: "second"
        val3: "third"
      - id: 3
        val1: null
        val2: "second"
        val3: null
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test COALESCE function
    let result: Vec<String> = conn
        .query_map(
            "SELECT COALESCE(val1, val2, val3, 'default') FROM test_data ORDER BY id",
            |val: String| val,
        )
        .expect("Failed to query COALESCE");

    assert_eq!(result[0], "third"); // First two are null, returns third
    assert_eq!(result[1], "first"); // Returns first non-null
    assert_eq!(result[2], "second"); // First is null, returns second
}
