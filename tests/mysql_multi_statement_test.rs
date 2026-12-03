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
      note: "VARCHAR(50)"
    data:
      - id: 1
        note: "a;b"
      - id: 2
        note: "plain"
"#;

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

#[test]
fn multi_statement_returns_every_result_set_in_order() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let mut result = conn
        .query_iter("SELECT 1 AS a; SELECT id FROM orders ORDER BY id; SELECT 3 AS c")
        .expect("multi query");

    let mut sets: Vec<Vec<String>> = Vec::new();
    while let Some(set) = result.iter() {
        sets.push(
            set.map(|row| {
                let row = row.expect("row");
                row.get::<String, _>(0).expect("value")
            })
            .collect(),
        );
    }
    drop(result);

    assert_eq!(
        sets,
        vec![
            vec!["1".to_string()],
            vec!["1".to_string(), "2".to_string()],
            vec!["3".to_string()],
        ]
    );

    // The connection stays in sync after the batch.
    let ping: Vec<i64> = conn.query("SELECT 7").expect("next query");
    assert_eq!(ping, vec![7]);
}

#[test]
fn semicolon_inside_string_literal_does_not_split() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let ids: Vec<i64> = conn
        .query("SELECT id FROM orders WHERE note = 'a;b'")
        .expect("query");
    assert_eq!(ids, vec![1]);
}

#[test]
fn trailing_semicolon_is_a_single_statement() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let ids: Vec<i64> = conn
        .query("SELECT id FROM orders ORDER BY id;")
        .expect("query");
    assert_eq!(ids, vec![1, 2]);
}

#[test]
fn failing_statement_stops_the_batch_and_keeps_the_connection_usable() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let mut result = conn
        .query_iter("SELECT 1; SELECT * FROM missing; SELECT 3")
        .expect("first result set is fine");
    let mut sets_seen = 0;
    let mut failure = None;
    while let Some(set) = result.iter() {
        sets_seen += 1;
        for row in set {
            if let Err(e) = row {
                failure = Some(e);
            }
        }
        if failure.is_some() {
            break;
        }
    }
    drop(result);
    assert_eq!(sets_seen, 2, "the third statement must not run");
    match failure.expect("second statement fails") {
        mysql::Error::MySqlError(e) => assert_eq!(e.code, 1146),
        other => panic!("expected server error, got {other:?}"),
    }

    let ping: Vec<i64> = conn.query("SELECT 9").expect("connection in sync");
    assert_eq!(ping, vec![9]);
}

#[test]
fn set_and_select_in_one_batch() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    let mut result = conn
        .query_iter("SET autocommit = 1; SELECT id FROM orders WHERE id = 2")
        .expect("batch");
    let mut sets = 0;
    let mut last: Vec<String> = Vec::new();
    while let Some(set) = result.iter() {
        sets += 1;
        last = set
            .map(|r| r.expect("row").get::<String, _>(0).expect("value"))
            .collect();
    }
    assert_eq!(sets, 2);
    assert_eq!(last, vec!["2".to_string()]);
}

#[test]
fn trailing_comment_is_not_an_extra_statement() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    // A read timeout turns a client stuck waiting for a phantom result set into a failure.
    let opts = mysql::OptsBuilder::new()
        .ip_or_hostname(Some("127.0.0.1"))
        .tcp_port(server.port)
        .user(Some("admin"))
        .pass(Some("password"))
        .db_name(Some("shop"))
        .read_timeout(Some(std::time::Duration::from_secs(5)));
    let mut conn = mysql::Conn::new(opts).expect("connect");

    for query in [
        "SELECT 1; /* end */",
        "SELECT 1; -- end\n",
        "SELECT 1; # end",
    ] {
        let mut result = conn.query_iter(query).expect("query");
        let mut sets: Vec<Vec<i64>> = Vec::new();
        while let Some(set) = result.iter() {
            sets.push(
                set.map(|r| r.expect("row").get::<i64, _>(0).expect("value"))
                    .collect(),
            );
        }
        drop(result);
        assert_eq!(sets, vec![vec![1]], "{query}");
    }

    let ping: Vec<i64> = conn.query("SELECT 9").expect("connection in sync");
    assert_eq!(ping, vec![9]);
}
