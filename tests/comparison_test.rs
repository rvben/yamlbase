//! How values of different types, and missing ones, compare.

mod common;

use common::TestServer;
use postgres::{Client, NoTls, SimpleQueryMessage};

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
      owner: "INTEGER"
      price: "DECIMAL(8,2)"
      sold: "DATE"
      seen: "TIMESTAMP"
      opens: "TIME"
      tag: "UUID"
      active: "BOOLEAN"
    data:
      - id: 1
        owner: 1
        price: 9.99
        sold: "2024-01-01"
        seen: "2024-01-01 10:00:00"
        opens: "08:30:00"
        tag: "550e8400-e29b-41d4-a716-446655440000"
        active: true
      - id: 2
        owner: 2
        price: 19.99
        sold: "2024-02-01"
        seen: "2024-02-01 10:00:00"
        opens: "09:30:00"
        tag: "650e8400-e29b-41d4-a716-446655440000"
        active: false
      - id: 3
"#;

fn start() -> (TestServer, Client) {
    let server = TestServer::start_postgres_with_yaml(YAML);
    let config = format!(
        "host=127.0.0.1 port={} user=admin password=password dbname=shop",
        server.port
    );
    let client = Client::connect(&config, NoTls).expect("connect");
    (server, client)
}

fn ids(client: &mut Client, condition: &str) -> Vec<String> {
    client
        .simple_query(&format!(
            "SELECT id FROM items WHERE {condition} ORDER BY id"
        ))
        .unwrap_or_else(|e| panic!("{condition}: {e}"))
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => row.get(0).map(String::from),
            _ => None,
        })
        .collect()
}

#[test]
fn a_quoted_literal_takes_the_type_of_the_column() {
    let (_server, mut client) = start();
    for condition in [
        "id = '1'",
        "'1' = id",
        "id = 1.0",
        "owner = '1'",
        "'1' = owner",
        "owner IN ('1', '7')",
        "owner = 1.0",
        "price = '9.99'",
        "price = 9.990",
        "sold = '2024-01-01'",
        "seen = '2024-01-01 10:00:00'",
        "opens = '08:30:00'",
        "tag = '550E8400-E29B-41D4-A716-446655440000'",
        "active = 'true'",
        "sold < '2024-01-15'",
        "owner != '2'",
        "CASE owner WHEN '1' THEN 1 ELSE 0 END = 1",
    ] {
        assert_eq!(ids(&mut client, condition), ["1"], "{condition}");
    }
}

#[test]
fn a_comparison_with_null_selects_nothing() {
    let (_server, mut client) = start();
    for (condition, expected) in [
        ("price < 100", &["1", "2"][..]),
        ("price <> 9.99", &["2"]),
        ("owner != 7", &["1", "2"]),
        ("owner = NULL", &[]),
        ("owner <> NULL", &[]),
        ("sold <= '2030-01-01'", &["1", "2"]),
        ("price IS NULL", &["3"]),
        ("price < 100 OR owner IS NULL", &["1", "2", "3"]),
    ] {
        assert_eq!(ids(&mut client, condition), expected, "{condition}");
    }
}

fn lines(client: &mut Client, sql: &str) -> Vec<String> {
    client
        .simple_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("NULL"))
                    .collect::<Vec<_>>()
                    .join("|"),
            ),
            _ => None,
        })
        .collect()
}

#[test]
fn a_missing_value_in_a_cte_is_neither_true_nor_false() {
    let (_server, mut client) = start();
    for (condition, expected) in [
        ("owner > 1 AND id > 0", ["1|b", "2|a", "3|b"]),
        ("owner > 1 OR id = 3", ["1|b", "2|a", "3|a"]),
        ("id = 3 OR owner > 1", ["1|b", "2|a", "3|a"]),
    ] {
        let sql = format!(
            "WITH c AS (SELECT * FROM items) \
             SELECT id, CASE WHEN {condition} THEN 'a' ELSE 'b' END FROM c"
        );
        assert_eq!(lines(&mut client, &sql), expected, "{condition}");
    }
    assert_eq!(
        lines(
            &mut client,
            "WITH c AS (SELECT * FROM items), d AS (SELECT * FROM items) \
             SELECT c.id, d.id FROM c JOIN d ON d.owner < c.id AND d.id <> c.owner"
        ),
        ["2|1"]
    );
}

#[test]
fn joins_compare_keys_of_different_types() {
    let server = TestServer::start_postgres_with_yaml(
        r#"
database:
  name: "shop"
  auth:
    username: "admin"
    password: "password"

tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      created: "DATE"
    data:
      - id: 1
        created: "2024-01-01"
      - id: 2
      - id: 3
        created: "2024-03-01"
  orders:
    columns:
      id: "INTEGER PRIMARY KEY"
      ref: "VARCHAR(10)"
      day: "TIMESTAMP"
    data:
      - id: 10
        ref: "1"
        day: "2024-01-01 00:00:00"
      - id: 11
      - id: 12
        ref: "3"
        day: "2024-03-01 09:00:00"
"#,
    );
    let config = format!(
        "host=127.0.0.1 port={} user=admin password=password dbname=shop",
        server.port
    );
    let mut client = Client::connect(&config, NoTls).expect("connect");
    for (condition, expected) in [
        ("o.day = u.created", &["1|10"][..]),
        ("o.ref = u.id", &["1|10", "3|12"]),
    ] {
        for from in [
            format!("users u JOIN orders o ON {condition}"),
            format!("users u, orders o WHERE {condition}"),
            format!("users u LEFT JOIN orders o ON {condition} WHERE o.id IS NOT NULL"),
        ] {
            assert_eq!(
                lines(&mut client, &format!("SELECT u.id, o.id FROM {from}")),
                expected,
                "{from}"
            );
        }
    }
}
