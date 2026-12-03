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
  docs:
    columns:
      id: "INTEGER PRIMARY KEY"
      body: "TEXT"
    data:
      - id: 1
        body: '{"name": "John", "age": 30, "tags": ["a", "b"]}'
      - id: 2
        body: '{"name": "Jane", "items": [{"product": "pen"}, {"product": "ink"}]}'
  owners:
    columns:
      doc_id: "INTEGER"
      owner: "VARCHAR(20)"
    data:
      - doc_id: 1
        owner: "alice"
  settings:
    columns:
      id: "INTEGER PRIMARY KEY"
      config: "JSON"
    data:
      - id: 1
        config:
          theme: "dark"
          sizes: [1, 2]
"#;

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

fn scalar(conn: &mut mysql::Conn, sql: &str) -> Option<String> {
    let rows: Vec<Option<String>> = conn.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), 1, "{sql}");
    rows.into_iter().next().unwrap()
}

#[test]
fn json_extract_returns_quoted_json_for_strings() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(
            &mut conn,
            "SELECT JSON_EXTRACT('{\"name\": \"John\"}', '$.name')"
        ),
        Some("\"John\"".to_string())
    );
    assert_eq!(
        scalar(&mut conn, "SELECT JSON_EXTRACT('{\"age\": 30}', '$.age')"),
        Some("30".to_string())
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT JSON_EXTRACT('{\"tags\": [\"a\", \"b\"]}', '$.tags[1]')"
        ),
        Some("\"b\"".to_string())
    );
}

#[test]
fn json_unquote_strips_quotes_from_extracted_string() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(
            &mut conn,
            "SELECT JSON_UNQUOTE(JSON_EXTRACT('{\"name\": \"John\"}', '$.name'))"
        ),
        Some("John".to_string())
    );
}

#[test]
fn json_extract_on_table_column() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<(i64, Option<String>)> = conn
        .query("SELECT id, JSON_UNQUOTE(JSON_EXTRACT(body, '$.name')) FROM docs ORDER BY id")
        .expect("column query");
    assert_eq!(
        rows,
        vec![(1, Some("John".to_string())), (2, Some("Jane".to_string()))]
    );

    let nested: Vec<Option<String>> = conn
        .query(
            "SELECT JSON_UNQUOTE(JSON_EXTRACT(body, '$.items[0].product')) FROM docs WHERE id = 2",
        )
        .expect("nested path");
    assert_eq!(nested, vec![Some("pen".to_string())]);
}

#[test]
fn json_extract_in_join() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let rows: Vec<(String, Option<String>)> = conn
        .query(
            "SELECT o.owner, JSON_UNQUOTE(JSON_EXTRACT(d.body, '$.name')) \
             FROM docs d JOIN owners o ON o.doc_id = d.id",
        )
        .expect("join query");
    assert_eq!(rows, vec![("alice".to_string(), Some("John".to_string()))]);
}

#[test]
fn json_object_and_array_use_mysql_text_format() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(&mut conn, "SELECT JSON_OBJECT('a', 1, 'b', 'x')"),
        Some("{\"a\": 1, \"b\": \"x\"}".to_string())
    );
    assert_eq!(
        scalar(&mut conn, "SELECT JSON_ARRAY(1, 'x', 2)"),
        Some("[1, \"x\", 2]".to_string())
    );
}

#[test]
fn json_extract_missing_path_is_null() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(&mut conn, "SELECT JSON_EXTRACT('{\"a\": 1}', '$.missing')"),
        None
    );
}

#[test]
fn json_function_results_nest_as_json() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(
            &mut conn,
            "SELECT JSON_ARRAY(JSON_OBJECT('a', 1), JSON_ARRAY(2))"
        ),
        Some("[{\"a\": 1}, [2]]".to_string())
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT JSON_OBJECT('tags', JSON_EXTRACT(body, '$.tags')) FROM docs WHERE id = 1"
        ),
        Some("{\"tags\": [\"a\", \"b\"]}".to_string())
    );
    // A string argument stays a JSON string, even when it looks like JSON.
    assert_eq!(
        scalar(&mut conn, "SELECT JSON_ARRAY('{\"a\": 1}')"),
        Some("[\"{\\\"a\\\": 1}\"]".to_string())
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT JSON_UNQUOTE(JSON_EXTRACT(JSON_OBJECT('n', 'x'), '$.n'))"
        ),
        Some("x".to_string())
    );
}

#[test]
fn json_columns_use_mysql_text_format() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(&mut conn, "SELECT config FROM settings WHERE id = 1"),
        Some("{\"sizes\": [1, 2], \"theme\": \"dark\"}".to_string())
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT JSON_EXTRACT(config, '$.sizes') FROM settings"
        ),
        Some("[1, 2]".to_string())
    );
}

#[test]
fn json_values_coerce_to_mysql_text_in_string_functions() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(&mut conn, "SELECT LENGTH(JSON_ARRAY(1, 2))"),
        Some("6".to_string())
    );
    assert_eq!(
        scalar(&mut conn, "SELECT CONCAT('x', JSON_ARRAY(1, 2))"),
        Some("x[1, 2]".to_string())
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT CONCAT('x', JSON_EXTRACT(config, '$.sizes')) FROM settings WHERE id = 1"
        ),
        Some("x[1, 2]".to_string())
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT LENGTH(JSON_EXTRACT(config, '$.sizes')) FROM settings WHERE id = 1"
        ),
        Some("6".to_string())
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT CONCAT(o.owner, ':', JSON_EXTRACT(d.body, '$.name')) \
             FROM docs d JOIN owners o ON o.doc_id = d.id"
        ),
        Some("alice:\"John\"".to_string())
    );
}

#[test]
fn json_results_feed_derived_tables() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        scalar(
            &mut conn,
            "SELECT j FROM (SELECT JSON_ARRAY(1, 2) AS j) AS d"
        ),
        Some("[1, 2]".to_string())
    );
}
