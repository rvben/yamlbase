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
      customer_id: "INTEGER"
    data:
      - id: 1
        status: "a"
        customer_id: 10
      - id: 2
        status: "b"
        customer_id: 20
      - id: 3
        status: "c"
        customer_id: 10
      - id: 4
        status: "a"
        customer_id: 20
  customers:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(20)"
    data:
      - id: 10
        name: "ann"
      - id: 20
        name: "bob"
"#;

fn connect(server: &TestServer) -> mysql::Conn {
    server
        .mysql_client("admin", "password", Some("shop"))
        .expect("connect")
}

fn first_column(conn: &mut mysql::Conn, sql: &str) -> Vec<String> {
    let rows: Vec<mysql::Row> = conn.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.into_iter()
        .map(|row| {
            let value: mysql::Value = row.get(0).expect("column 0");
            match value {
                mysql::Value::Bytes(bytes) => String::from_utf8(bytes).expect("utf-8"),
                mysql::Value::Int(i) => i.to_string(),
                other => panic!("{sql}: unexpected value {other:?}"),
            }
        })
        .collect()
}

/// Each query is written twice, in MySQL's `LIMIT offset, count` form and in
/// the `LIMIT count OFFSET offset` form, and both must skip the same rows.
fn assert_page(conn: &mut mysql::Conn, base: &str, offset: u32, count: u32, expected: &[&str]) {
    for sql in [
        format!("{base} LIMIT {offset}, {count}"),
        format!("{base} LIMIT {count} OFFSET {offset}"),
    ] {
        assert_eq!(first_column(conn, &sql), expected, "{sql}");
    }
}

#[test]
fn offset_skips_rows_on_every_execution_path() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    // Single table.
    assert_page(
        &mut conn,
        "SELECT id FROM orders ORDER BY id",
        1,
        2,
        &["2", "3"],
    );
    // DISTINCT before paging.
    assert_page(
        &mut conn,
        "SELECT DISTINCT status FROM orders ORDER BY status",
        1,
        5,
        &["b", "c"],
    );
    // UNION.
    assert_page(
        &mut conn,
        "SELECT id FROM orders UNION ALL SELECT id FROM customers ORDER BY id",
        3,
        2,
        &["4", "10"],
    );
    // JOIN.
    assert_page(
        &mut conn,
        "SELECT o.id FROM orders o JOIN customers c ON o.customer_id = c.id ORDER BY o.id",
        2,
        1,
        &["3"],
    );
    // GROUP BY.
    assert_page(
        &mut conn,
        "SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY status",
        1,
        1,
        &["b"],
    );
    // CTE.
    assert_page(
        &mut conn,
        "WITH o AS (SELECT id FROM orders) SELECT id FROM o ORDER BY id",
        2,
        5,
        &["3", "4"],
    );
    // CTE with GROUP BY.
    assert_page(
        &mut conn,
        "WITH o AS (SELECT status FROM orders) \
         SELECT status, COUNT(*) FROM o GROUP BY status ORDER BY status",
        2,
        1,
        &["c"],
    );
}

#[test]
fn offset_past_the_last_row_returns_no_rows() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_page(&mut conn, "SELECT id FROM orders ORDER BY id", 4, 10, &[]);
    assert_page(&mut conn, "SELECT COUNT(*) FROM orders", 1, 1, &[]);
    assert_page(&mut conn, "SELECT 1", 1, 1, &[]);
}

#[test]
fn limit_without_offset_is_unchanged() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    assert_eq!(
        first_column(&mut conn, "SELECT id FROM orders ORDER BY id LIMIT 2"),
        ["1", "2"]
    );
    assert_eq!(
        first_column(&mut conn, "SELECT id FROM orders ORDER BY id LIMIT 0"),
        Vec::<String>::new()
    );
    assert_eq!(
        first_column(
            &mut conn,
            "SELECT id FROM orders ORDER BY id LIMIT 1 OFFSET 0"
        ),
        ["1"]
    );
}

/// Over the simple query protocol, catalog tables are answered by the catalog
/// router rather than the executor, and must page the same way.
#[test]
fn postgres_catalog_and_table_queries_skip_offset_rows() {
    use std::io::Write;

    let mut yaml_file = tempfile::NamedTempFile::new().expect("temp file");
    yaml_file.write_all(YAML.as_bytes()).expect("write yaml");
    let server = TestServer::start_postgres(yaml_file.path().to_str().expect("utf-8 path"));
    let mut client = postgres::Client::connect(
        &format!(
            "host=127.0.0.1 port={} user=admin password=password dbname=shop",
            server.port
        ),
        postgres::NoTls,
    )
    .expect("connect");

    let simple = |client: &mut postgres::Client, sql: &str| -> Vec<String> {
        client
            .simple_query(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .into_iter()
            .filter_map(|message| match message {
                postgres::SimpleQueryMessage::Row(row) => {
                    Some(row.get(0).unwrap_or("").to_string())
                }
                _ => None,
            })
            .collect()
    };

    assert_eq!(
        simple(
            &mut client,
            "SELECT id FROM orders ORDER BY id LIMIT 2 OFFSET 1"
        ),
        ["2", "3"]
    );
    assert_eq!(
        simple(&mut client, "SELECT id FROM orders ORDER BY id OFFSET 3"),
        ["4"]
    );
    assert_eq!(
        simple(
            &mut client,
            "SELECT id FROM orders ORDER BY id LIMIT ALL OFFSET 2"
        ),
        ["3", "4"]
    );

    for table in ["information_schema.tables", "pg_catalog.pg_tables"] {
        let all = simple(&mut client, &format!("SELECT * FROM {table}"));
        assert!(all.len() >= 2, "{table} has at least the two YAML tables");
        assert_eq!(
            simple(
                &mut client,
                &format!("SELECT * FROM {table} LIMIT 1 OFFSET 1")
            ),
            all[1..2],
            "{table}"
        );
    }
}

#[test]
fn invalid_offset_is_rejected() {
    let server = TestServer::start_mysql_with_yaml(YAML);
    let mut conn = connect(&server);

    for sql in [
        "SELECT id FROM orders LIMIT 1 OFFSET -1",
        "SELECT id FROM orders LIMIT 1 OFFSET id",
    ] {
        conn.query_drop(sql)
            .expect_err(&format!("{sql} must be rejected"));
    }
    assert_eq!(first_column(&mut conn, "SELECT 1"), ["1"]);
}
