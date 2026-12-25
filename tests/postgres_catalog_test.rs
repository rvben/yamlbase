//! The schema as PostgreSQL clients read it from the catalog tables.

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
  books:
    columns:
      isbn: "VARCHAR(20) PRIMARY KEY"
      author_id: "INTEGER NOT NULL REFERENCES AUTHORS(ID)"
      price: "DECIMAL(8,2)"
      title: "TEXT DEFAULT 'Untitled'"
    data:
      - isbn: "x"
        author_id: 1
  authors:
    columns:
      id: "INTEGER PRIMARY KEY"
      email: "VARCHAR(50) UNIQUE"
      active: "BOOLEAN NOT NULL DEFAULT true"
      copies: "INTEGER DEFAULT 5"
    data:
      - id: 1
      - id: 2
        active: false
  loans:
    columns:
      book: "VARCHAR(20) PRIMARY KEY"
      reader: "INTEGER PRIMARY KEY"
    data: []
"#;

fn connect(server: &TestServer) -> Client {
    let config = format!(
        "host=127.0.0.1 port={} user=admin password=password dbname=shop",
        server.port
    );
    Client::connect(&config, NoTls).expect("connect")
}

fn start() -> (TestServer, Client) {
    let server = TestServer::start_postgres_with_yaml(YAML);
    let client = connect(&server);
    (server, client)
}

/// The rows as the server sends them in text format, with `|` between values
/// and `NULL` for a missing one.
fn rows(client: &mut Client, sql: &str) -> Vec<String> {
    let messages = client
        .simple_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => {
                let values: Vec<&str> = (0..row.len())
                    .map(|i| row.get(i).unwrap_or("NULL"))
                    .collect();
                Some(values.join("|"))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn constraints_name_the_tables_and_columns_they_link() {
    let (_server, mut client) = start();
    // The target of the foreign key comes later in the file and is written in
    // another case.
    assert_eq!(
        rows(
            &mut client,
            "SELECT con.conname, con.contype, t.relname, f.relname, con.conkey, con.confkey \
             FROM pg_catalog.pg_constraint con \
             JOIN pg_catalog.pg_class t ON t.oid = con.conrelid \
             LEFT JOIN pg_catalog.pg_class f ON f.oid = con.confrelid \
             ORDER BY con.conname"
        ),
        [
            "authors_email_key|u|authors|NULL|{2}|NULL",
            "authors_pkey|p|authors|NULL|{1}|NULL",
            "books_author_id_fkey|f|books|authors|{2}|{1}",
            "books_pkey|p|books|NULL|{1}|NULL",
            "loans_pkey|p|loans|NULL|{1,2}|NULL",
        ]
    );
    assert_eq!(
        rows(
            &mut client,
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint ORDER BY conname"
        ),
        [
            "UNIQUE (email)",
            "PRIMARY KEY (id)",
            "FOREIGN KEY (author_id) REFERENCES authors(id)",
            "PRIMARY KEY (isbn)",
            "PRIMARY KEY (book, reader)",
        ]
    );
}

#[test]
fn information_schema_describes_keys_and_columns() {
    let (_server, mut client) = start();
    assert_eq!(
        rows(
            &mut client,
            "SELECT column_name, is_nullable, column_default FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name IN ('books', 'authors') \
             ORDER BY table_name, ordinal_position"
        ),
        [
            "id|NO|NULL",
            "email|YES|NULL",
            "active|NO|true",
            "copies|YES|5",
            "isbn|NO|NULL",
            "author_id|NO|NULL",
            "price|YES|NULL",
            "title|YES|'Untitled'::text",
        ]
    );
    // How most tools look up foreign keys.
    assert_eq!(
        rows(
            &mut client,
            "SELECT kcu.table_name, kcu.column_name, ccu.table_name, ccu.column_name \
             FROM information_schema.table_constraints tc \
             JOIN information_schema.key_column_usage kcu \
               ON tc.constraint_name = kcu.constraint_name \
             JOIN information_schema.constraint_column_usage ccu \
               ON ccu.constraint_name = tc.constraint_name \
             WHERE tc.constraint_type = 'FOREIGN KEY'"
        ),
        ["books|author_id|authors|id"]
    );
}

/// The queries psql sends for `\d books`.
#[test]
fn psql_can_describe_a_table() {
    let (_server, mut client) = start();
    let oid = rows(
        &mut client,
        "SELECT c.oid, n.nspname, c.relname FROM pg_catalog.pg_class c \
         LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relname OPERATOR(pg_catalog.~) '^(books)$' COLLATE pg_catalog.default \
           AND pg_catalog.pg_table_is_visible(c.oid) ORDER BY 2, 3",
    );
    let [found] = oid.as_slice() else {
        panic!("{oid:?}")
    };
    let oid = found.split('|').next().unwrap();

    // psql only asks for foreign keys if the table has triggers.
    assert_eq!(
        rows(
            &mut client,
            "SELECT relname, relhastriggers FROM pg_catalog.pg_class \
             WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace ORDER BY relname"
        ),
        ["authors|t", "books|t", "loans|f"]
    );
    assert_eq!(
        rows(
            &mut client,
            &format!(
                "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), \
                 (SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) \
                  FROM pg_catalog.pg_attrdef d \
                  WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND a.atthasdef), \
                 a.attnotnull FROM pg_catalog.pg_attribute a \
                 WHERE a.attrelid = '{oid}' AND a.attnum > 0 AND NOT a.attisdropped \
                 ORDER BY a.attnum"
            )
        ),
        [
            "isbn|character varying(20)|NULL|t",
            "author_id|integer|NULL|t",
            "price|numeric(8,2)|NULL|f",
            "title|text|'Untitled'::text|f",
        ]
    );
    assert_eq!(
        rows(
            &mut client,
            "SELECT conname, conrelid::pg_catalog.regclass AS ontable \
             FROM pg_catalog.pg_constraint c \
             WHERE confrelid IN (SELECT pg_catalog.pg_partition_ancestors('authors') \
                                 UNION ALL VALUES ('authors'::pg_catalog.regclass)) \
               AND contype = 'f' AND conparentid = 0 ORDER BY conname"
        )
        .len(),
        1
    );
}

#[test]
fn catalog_queries_follow_the_whole_statement() {
    let (_server, mut client) = start();
    for (sql, expected) in [
        (
            "SELECT relname FROM pg_class WHERE relkind = 'r' AND relname LIKE '%oo%'",
            &["books"][..],
        ),
        (
            "SELECT relname FROM pg_class WHERE relnamespace = 2200 ORDER BY oid DESC LIMIT 2",
            &["loans", "authors"],
        ),
        (
            "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'",
            &["3"],
        ),
        (
            "SELECT DISTINCT table_schema FROM information_schema.columns \
             WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
            &["public"],
        ),
        (
            "SELECT attname FROM pg_attribute WHERE attrelid = 'loans'::regclass ORDER BY attnum",
            &["book", "reader"],
        ),
        (
            "SELECT 'pg_class' FROM pg_class WHERE relname = 'missing'",
            &[],
        ),
    ] {
        assert_eq!(rows(&mut client, sql), expected, "{sql}");
        // Prepared statements give the same number of rows.
        let prepared = client
            .query(sql, &[])
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(prepared.len(), expected.len(), "{sql}");
    }

    let row = client
        .query_one(
            "SELECT relname::text FROM pg_class WHERE relname = $1::text",
            &[&"books"],
        )
        .expect("a parameter in a cast");
    assert_eq!(row.get::<_, String>(0), "books");
}

#[test]
fn an_unsupported_catalog_query_is_an_error_and_the_connection_survives() {
    let (_server, mut client) = start();
    for sql in [
        "SELECT relkind, count(*) FROM pg_class GROUP BY relkind",
        "SELECT relname FROM pg_class WHERE unknown_function(oid)",
        "SELECT * FROM pg_catalog.no_such_table",
    ] {
        client.simple_query(sql).expect_err(sql);
        client.query(sql, &[]).expect_err(sql);
        assert_eq!(rows(&mut client, "SELECT id FROM authors"), ["1", "2"]);
        let prepared = client.query("SELECT id FROM authors", &[]).expect(sql);
        assert_eq!(prepared.len(), 2, "{sql}");
    }
}

#[test]
fn defaults_fill_the_columns_a_row_leaves_out() {
    let (_server, mut client) = start();
    // PostgreSQL writes booleans as `t` and `f`, and as words after a cast.
    assert_eq!(
        rows(
            &mut client,
            "SELECT id, active, copies, email FROM authors ORDER BY id"
        ),
        ["1|t|5|NULL", "2|f|5|NULL"]
    );
    assert_eq!(rows(&mut client, "SELECT title FROM books"), ["Untitled"]);
    assert_eq!(
        rows(
            &mut client,
            "SELECT CAST(active AS TEXT) FROM authors WHERE id = 1"
        ),
        ["true"]
    );
    let active: bool = client
        .query_one("SELECT active FROM authors WHERE id = 1", &[])
        .unwrap()
        .get(0);
    assert!(active);
}

#[test]
fn aggregates_are_part_of_an_expression() {
    let (_server, mut client) = start();
    for (sql, expected) in [
        ("SELECT count(*) + 1 FROM pg_class WHERE relkind = 'r'", "4"),
        (
            "SELECT max(relname), min(relname) FROM pg_class WHERE relkind = 'r'",
            "loans|authors",
        ),
        (
            "SELECT coalesce(max(attnum), 0) FROM pg_attribute WHERE attrelid = 'books'::regclass",
            "4",
        ),
        (
            "SELECT coalesce(max(attnum), 0) FROM pg_attribute WHERE attrelid = 0",
            "0",
        ),
    ] {
        assert_eq!(rows(&mut client, sql), [expected], "{sql}");
    }
    for sql in [
        "SELECT sum(attnum) FROM pg_attribute",
        "SELECT string_agg(relname, ',') FROM pg_class",
        "SELECT count(DISTINCT relkind) FROM pg_class",
        "SELECT relname, count(*) FROM pg_class",
    ] {
        client.simple_query(sql).expect_err(sql);
    }
}

#[test]
fn an_empty_catalog_table_still_has_its_columns() {
    let (_server, mut client) = start();
    let sql = "SELECT * FROM pg_catalog.pg_trigger";
    let statement = client.prepare(sql).expect(sql);
    let names: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
    assert!(names.contains(&"tgrelid"), "{names:?}");
    assert!(client.query(&statement, &[]).expect(sql).is_empty());
}

/// Without the conditions this would build 810 million rows.
#[test]
fn a_comma_join_is_narrowed_by_its_conditions() {
    let mut yaml = String::from(
        "database:\n  name: \"shop\"\n  auth:\n    username: \"admin\"\n    password: \"password\"\ntables:\n",
    );
    for table in 0..30 {
        yaml += &format!("  t{table}:\n    columns:\n");
        for column in 0..10 {
            yaml += &format!("      c{column}: \"INTEGER\"\n");
        }
        yaml += "    data: []\n";
    }
    let server = TestServer::start_postgres_with_yaml(&yaml);
    let mut client = connect(&server);
    assert_eq!(
        rows(
            &mut client,
            "SELECT count(*) FROM pg_attribute a, pg_attribute b, pg_attribute c, pg_class t \
             WHERE a.attrelid = t.oid AND b.attrelid = a.attrelid AND b.attnum = a.attnum \
               AND c.attrelid = b.attrelid AND c.attnum = b.attnum AND t.relkind = 'r'"
        ),
        ["300"]
    );
}

#[test]
fn a_limit_can_be_a_parameter() {
    let (_server, mut client) = start();
    let sql =
        "SELECT relname FROM pg_class WHERE relkind = 'r' ORDER BY relname LIMIT $1 OFFSET $2";
    let found = client.query(sql, &[&1i64, &1i64]).expect(sql);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].get::<_, String>(0), "books");
}

#[test]
fn a_number_out_of_range_is_an_error() {
    let (_server, mut client) = start();
    for sql in [
        "SELECT -(-9223372036854775807 - 1) FROM pg_class",
        "SELECT 9223372036854775807 + 1 FROM pg_class",
        "SELECT conkey[-9223372036854775807 - 1] FROM pg_constraint",
        "SELECT format_type(1043, -2147483648) FROM pg_class",
    ] {
        // Some of these have an answer in PostgreSQL; none may end the session.
        let _ = client.simple_query(sql);
        assert_eq!(
            rows(&mut client, "SELECT id FROM authors WHERE id = 1"),
            ["1"],
            "{sql}"
        );
    }
    client
        .simple_query("SELECT relname FROM pg_class WHERE 9223372036854775807 + oid > 0")
        .expect_err("a sum out of range");
}
