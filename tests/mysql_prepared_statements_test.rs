mod common;

use common::{_mysql_connect_and_auth, _read_mysql_packet, TestServer};
use mysql::Value as MyValue;
use mysql::prelude::Queryable;
use std::io::Write;
use std::net::TcpStream;

const YAML: &str = r#"
database:
  name: "shop"
  auth:
    username: "admin"
    password: "password"

tables:
  items:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(50)"
      score: "DOUBLE"
      active: "BOOLEAN"
      born: "DATE"
    data:
      - id: 1
        name: "alpha"
        score: 1.5
        active: true
        born: "2024-03-05"
      - id: 2
        name: "it's"
        score: 2.25
        active: false
        born: "2024-03-06"
      - id: 3
        name: null
        score: 3.0
        active: true
        born: "2024-03-07"
"#;

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

fn server_error_code(err: mysql::Error) -> u16 {
    match err {
        mysql::Error::MySqlError(e) => e.code,
        other => panic!("expected a server error, got {other:?}"),
    }
}

#[test]
fn integer_parameter_filters_rows() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn
        .prep("SELECT id, name FROM items WHERE id = ?")
        .unwrap();
    let rows: Vec<(i64, Option<String>)> = conn.exec(&stmt, (2,)).unwrap();
    assert_eq!(rows, vec![(2, Some("it's".to_string()))]);

    // The same statement runs again with another value and with no match.
    let rows: Vec<(i64, Option<String>)> = conn.exec(&stmt, (1,)).unwrap();
    assert_eq!(rows, vec![(1, Some("alpha".to_string()))]);
    let rows: Vec<(i64, Option<String>)> = conn.exec(&stmt, (99,)).unwrap();
    assert!(rows.is_empty());
}

#[test]
fn string_parameters_are_values_not_sql() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn.prep("SELECT id FROM items WHERE name = ?").unwrap();
    let rows: Vec<i64> = conn.exec(&stmt, ("it's",)).unwrap();
    assert_eq!(rows, vec![2]);

    let injection: Vec<i64> = conn.exec(&stmt, ("x' OR '1'='1",)).unwrap();
    assert!(injection.is_empty(), "injection matched {injection:?}");

    let backslash: Vec<i64> = conn.exec(&stmt, ("a\\' OR 1=1 -- ",)).unwrap();
    assert!(backslash.is_empty(), "backslash matched {backslash:?}");
}

#[test]
fn question_marks_in_literals_and_comments_are_not_parameters() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn
        .prep("SELECT id, '?' FROM items WHERE id = ? /* why? */")
        .unwrap();
    assert_eq!(stmt.num_params(), 1);
    let rows: Vec<(i64, String)> = conn.exec(&stmt, (1,)).unwrap();
    assert_eq!(rows, vec![(1, "?".to_string())]);
}

#[test]
fn several_parameters_bind_in_order() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn
        .prep("SELECT id FROM items WHERE id >= ? AND score < ? ORDER BY id")
        .unwrap();
    let rows: Vec<i64> = conn.exec(&stmt, (2, 3.0)).unwrap();
    assert_eq!(rows, vec![2]);
    let rows: Vec<i64> = conn.exec(&stmt, (1, 10.0)).unwrap();
    assert_eq!(rows, vec![1, 2, 3]);
}

#[test]
fn null_parameter_binds_as_null() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn.prep("SELECT COALESCE(?, 'fallback')").unwrap();
    let rows: Vec<String> = conn.exec(&stmt, (Option::<String>::None,)).unwrap();
    assert_eq!(rows, vec!["fallback".to_string()]);
    let rows: Vec<String> = conn.exec(&stmt, ("given",)).unwrap();
    assert_eq!(rows, vec!["given".to_string()]);
}

#[test]
fn result_values_use_binary_encodings() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn
        .prep("SELECT id, name, score, active, born FROM items ORDER BY id")
        .unwrap();
    let rows: Vec<mysql::Row> = conn.exec(&stmt, ()).unwrap();
    assert_eq!(rows.len(), 3);

    let first = &rows[0];
    assert_eq!(first.get::<i64, _>(0), Some(1));
    assert_eq!(first.get::<String, _>(1), Some("alpha".to_string()));
    assert_eq!(first.get::<f64, _>(2), Some(1.5));
    assert_eq!(first.get::<bool, _>(3), Some(true));
    assert_eq!(
        first.as_ref(4),
        Some(&MyValue::Date(2024, 3, 5, 0, 0, 0, 0))
    );

    assert_eq!(rows[1].get::<bool, _>(3), Some(false));
    assert_eq!(rows[2].as_ref(1), Some(&MyValue::NULL));
    assert_eq!(rows[2].get::<f64, _>(2), Some(3.0));
}

#[test]
fn temporal_parameters_bind_as_their_values() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn.prep("SELECT ?, ?").unwrap();
    let rows: Vec<(String, String)> = conn
        .exec(
            &stmt,
            (
                MyValue::Date(2024, 3, 6, 0, 0, 0, 0),
                MyValue::Date(2024, 3, 6, 7, 8, 9, 10),
            ),
        )
        .unwrap();
    assert_eq!(
        rows,
        vec![(
            "2024-03-06 00:00:00".to_string(),
            "2024-03-06 07:08:09.000010".to_string()
        )]
    );
}

#[test]
fn statement_without_parameters_and_computed_columns() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn.prep("SELECT 1 + 1, 'x'").unwrap();
    assert_eq!(stmt.num_params(), 0);
    let rows: Vec<(i64, String)> = conn.exec(&stmt, ()).unwrap();
    assert_eq!(rows, vec![(2, "x".to_string())]);
}

#[test]
fn connection_stays_in_sync_across_prepared_and_text_queries() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn.prep("SELECT id FROM items WHERE id = ?").unwrap();
    for round in 0..5 {
        let id = (round % 3) + 1;
        let rows: Vec<i64> = conn.exec(&stmt, (id,)).unwrap();
        assert_eq!(rows, vec![id]);
        let text: Vec<i64> = conn.query("SELECT COUNT(*) FROM items").unwrap();
        assert_eq!(text, vec![3]);
    }
    conn.close(stmt).unwrap();
    let text: Vec<i64> = conn.query("SELECT COUNT(*) FROM items").unwrap();
    assert_eq!(text, vec![3]);
}

#[test]
fn execute_errors_use_mysql_codes_and_keep_the_connection_usable() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn.prep("SELECT id FROM missing WHERE id = ?").unwrap();
    let err = conn.exec::<i64, _, _>(&stmt, (1,)).unwrap_err();
    assert_eq!(server_error_code(err), 1146);

    let rows: Vec<i64> = conn.query("SELECT id FROM items WHERE id = 1").unwrap();
    assert_eq!(rows, vec![1]);
}

#[test]
fn syntax_error_is_reported_at_prepare() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let err = conn.prep("SELEC id FROM items WHERE id = ?").unwrap_err();
    assert_eq!(server_error_code(err), 1064);

    let rows: Vec<i64> = conn.query("SELECT id FROM items WHERE id = 1").unwrap();
    assert_eq!(rows, vec![1]);
}

#[test]
fn closed_statement_is_unknown() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn.prep("SELECT id FROM items WHERE id = ?").unwrap();
    let kept = stmt.clone();
    conn.close(stmt).unwrap();

    let err = conn.exec::<i64, _, _>(&kept, (1,)).unwrap_err();
    assert_eq!(server_error_code(err), 1243);
    let rows: Vec<i64> = conn.query("SELECT id FROM items WHERE id = 2").unwrap();
    assert_eq!(rows, vec![2]);
}

#[test]
fn statements_are_per_connection() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut first = connect(&server);
    let mut second = connect(&server);

    let stmt = first.prep("SELECT id FROM items WHERE id = ?").unwrap();
    let err = second.exec::<i64, _, _>(&stmt, (1,)).unwrap_err();
    assert_eq!(server_error_code(err), 1243);
    let rows: Vec<i64> = first.exec(&stmt, (1,)).unwrap();
    assert_eq!(rows, vec![1]);
}

#[test]
fn information_schema_queries_bind_parameters() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let stmt = conn
        .prep(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION LIMIT 2",
        )
        .unwrap();
    let columns: Vec<String> = conn.exec(&stmt, ("shop", "items")).unwrap();
    assert_eq!(columns, vec!["id".to_string(), "name".to_string()]);
    let none: Vec<String> = conn.exec(&stmt, ("other", "items")).unwrap();
    assert!(none.is_empty());

    let unmodeled = conn
        .prep("SELECT * FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?")
        .unwrap();
    let rows: Vec<mysql::Row> = conn.exec(&unmodeled, ("shop",)).unwrap();
    assert!(rows.is_empty());
}

#[test]
fn bound_values_are_not_rewritten_as_sql() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    // MySQL syntax rewrites apply to the statement, never to a bound value.
    let row: (String, String) = conn
        .exec_first("SELECT ?, ?", ("IFNULL(a,b)", "LIMIT 2,3"))
        .unwrap()
        .unwrap();
    assert_eq!(row, ("IFNULL(a,b)".to_string(), "LIMIT 2,3".to_string()));

    // The INFORMATION_SCHEMA rewrite leaves bound quotes and backslashes intact.
    let stmt = conn
        .prep(
            "SELECT ?, TABLE_NAME FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = 'shop' AND TABLE_NAME = 'items'",
        )
        .unwrap();
    for value in ["it's", r"a\b"] {
        let row: (String, String) = conn.exec_first(&stmt, (value,)).unwrap().unwrap();
        assert_eq!(row, (value.to_string(), "items".to_string()));
    }
}

#[test]
fn time_and_json_columns_use_their_binary_types() {
    let yaml = r#"
database:
  name: "shop"
  auth:
    username: "admin"
    password: "password"

tables:
  events:
    columns:
      id: "INTEGER PRIMARY KEY"
      at: "TIME"
      data: "JSON"
    data:
      - id: 1
        at: "10:20:30"
        data:
          tags: [1, 2]
"#;
    let server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect(&server);

    let stmt = conn
        .prep("SELECT at, data FROM events WHERE id = ?")
        .unwrap();
    let mut result = conn.exec_iter(&stmt, (1,)).unwrap();
    let types: Vec<_> = result
        .columns()
        .as_ref()
        .iter()
        .map(|c| c.column_type())
        .collect();
    assert_eq!(
        types,
        vec![
            mysql::consts::ColumnType::MYSQL_TYPE_TIME,
            mysql::consts::ColumnType::MYSQL_TYPE_JSON
        ]
    );
    let row = result.next().unwrap().unwrap();
    assert_eq!(row[0], MyValue::Time(false, 0, 10, 20, 30, 0));
    assert_eq!(row[1], MyValue::Bytes(br#"{"tags": [1, 2]}"#.to_vec()));
}

/// Writes one client packet with sequence id 0, starting a new command.
fn send_command(stream: &mut TcpStream, payload: &[u8]) {
    let mut packet = (payload.len() as u32).to_le_bytes()[..3].to_vec();
    packet.push(0);
    packet.extend_from_slice(payload);
    stream.write_all(&packet).unwrap();
}

/// Prepares `sql` over a raw connection and reads the PREPARE_OK response
/// (one parameter definition and its EOF); returns the statement id.
fn raw_prepare_one_param(stream: &mut TcpStream, sql: &str) -> [u8; 4] {
    send_command(stream, &[&[0x16], sql.as_bytes()].concat());
    let ok = _read_mysql_packet(stream);
    assert_eq!(ok[0], 0x00);
    assert_eq!(u16::from_le_bytes([ok[7], ok[8]]), 1, "one parameter");
    _read_mysql_packet(stream); // parameter definition
    _read_mysql_packet(stream); // EOF
    ok[1..5].try_into().unwrap()
}

/// Executes a one-parameter statement; `bound_type` is the type sent with the
/// parameter (None to reuse the previous one). Returns the single binary row.
fn raw_execute(
    stream: &mut TcpStream,
    id: [u8; 4],
    bound_type: Option<u8>,
    value: &[u8],
) -> Vec<u8> {
    let mut payload = vec![0x17];
    payload.extend_from_slice(&id);
    payload.push(0); // flags
    payload.extend_from_slice(&1u32.to_le_bytes()); // iteration count
    payload.push(0); // null bitmap
    match bound_type {
        Some(t) => payload.extend_from_slice(&[1, t, 0]),
        None => payload.push(0),
    }
    payload.extend_from_slice(value);
    send_command(stream, &payload);
    assert_eq!(_read_mysql_packet(stream), vec![1], "one result column");
    _read_mysql_packet(stream); // column definition
    _read_mysql_packet(stream); // EOF
    let row = _read_mysql_packet(stream);
    assert_eq!(_read_mysql_packet(stream)[0], 0xfe, "EOF after one row");
    row
}

#[test]
fn long_data_is_buffered_without_a_response() {
    const VAR_STRING: u8 = 0xfd;
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut stream = _mysql_connect_and_auth(&server, "admin", "password");
    let id = raw_prepare_one_param(&mut stream, "SELECT ?");

    // Two chunks for parameter 0. A response to either would be read below
    // in place of the execute's result set.
    for chunk in [b"it's ".as_slice(), b"long"] {
        send_command(&mut stream, &[&[0x18], &id[..], &[0, 0], chunk].concat());
    }
    let row = raw_execute(&mut stream, id, Some(VAR_STRING), &[]);
    assert!(row.ends_with(b"\x09it's long"), "{row:?}");

    // The chunks belonged to that execute; the next one carries its value inline.
    let row = raw_execute(&mut stream, id, Some(VAR_STRING), b"\x01x");
    assert!(row.ends_with(b"\x01x"), "{row:?}");
}

#[test]
fn reset_keeps_the_bound_parameter_types() {
    const VAR_STRING: u8 = 0xfd;
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut stream = _mysql_connect_and_auth(&server, "admin", "password");
    let id = raw_prepare_one_param(&mut stream, "SELECT ?");

    let row = raw_execute(&mut stream, id, Some(VAR_STRING), b"\x01a");
    assert!(row.ends_with(b"\x01a"), "{row:?}");

    send_command(&mut stream, &[&[0x1a], &id[..]].concat());
    assert_eq!(_read_mysql_packet(&mut stream)[0], 0x00, "reset answers OK");

    // The client does not resend the types after a reset.
    let row = raw_execute(&mut stream, id, None, b"\x01b");
    assert!(row.ends_with(b"\x01b"), "{row:?}");
}
