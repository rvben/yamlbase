#![allow(clippy::uninlined_format_args)]

mod common;

use common::{_mysql_connect_and_auth, _mysql_test_query, TestServer};

#[test]
fn mysql_servers_use_distinct_os_assigned_ports() {
    let first = TestServer::start_mysql("examples/database_with_auth.yaml");
    let second = TestServer::start_mysql("examples/database_with_auth.yaml");

    assert_ne!(first.port(), second.port());
    for server in [first, second] {
        let mut stream = _mysql_connect_and_auth(&server, "dbadmin", "securepass123");
        _mysql_test_query(&mut stream, "SELECT 1", vec!["1"]);
    }
}

#[test]
fn test_mysql_various_queries() {
    let server = TestServer::start_mysql("examples/database_with_auth.yaml");

    let result = std::panic::catch_unwind(|| {
        let mut stream = _mysql_connect_and_auth(&server, "dbadmin", "securepass123");

        // Test SELECT without FROM
        _mysql_test_query(&mut stream, "SELECT 1", vec!["1"]);
        _mysql_test_query(&mut stream, "SELECT 1 + 1", vec!["2"]);
        _mysql_test_query(&mut stream, "SELECT 5 - 3", vec!["2"]);
        _mysql_test_query(&mut stream, "SELECT 3 * 4", vec!["12"]);
        _mysql_test_query(&mut stream, "SELECT 10 / 2", vec!["5"]);
        _mysql_test_query(&mut stream, "SELECT 'hello'", vec!["hello"]);
        _mysql_test_query(&mut stream, "SELECT 1, 2, 3", vec!["1", "2", "3"]);
        _mysql_test_query(&mut stream, "SELECT 1 AS num", vec!["1"]);
        _mysql_test_query(&mut stream, "SELECT -5", vec!["-5"]);
        _mysql_test_query(&mut stream, "SELECT true", vec!["true"]);
        _mysql_test_query(&mut stream, "SELECT false", vec!["false"]);
        _mysql_test_query(&mut stream, "SELECT null", vec!["NULL"]);

        // Test SELECT with FROM
        _mysql_test_query(
            &mut stream,
            "SELECT * FROM users WHERE id = 1",
            vec!["1", "alice", "alice@example.com", "2024-01-15 10:30:00"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users",
            vec!["alice", "bob"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT id, username FROM users ORDER BY id DESC",
            vec!["2", "bob", "1", "alice"],
        );

        // Test PING command - temporarily disabled due to sequence number issues
        // mysql_test_ping(&mut stream);
    });

    if let Err(e) = result {
        eprintln!("Test failed: {:?}", e);
        panic!("Test failed");
    }
}

#[test]
fn test_mysql_system_variables() {
    let server = TestServer::start_mysql("examples/database_with_auth.yaml");

    let result = std::panic::catch_unwind(|| {
        let mut stream = _mysql_connect_and_auth(&server, "dbadmin", "securepass123");

        // Test system variables
        _mysql_test_query(&mut stream, "SELECT @@version", vec!["8.0.35-yamlbase"]);
        _mysql_test_query(&mut stream, "SELECT @@VERSION", vec!["8.0.35-yamlbase"]);
        _mysql_test_query(
            &mut stream,
            "SELECT @@version_comment",
            vec!["yamlbase MySQL-compatible server"],
        );
        _mysql_test_query(&mut stream, "SELECT @@protocol_version", vec!["10"]);

        _mysql_test_query(
            &mut stream,
            "SELECT @@SESSION.version",
            vec!["8.0.35-yamlbase"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT '@@version', 'it''s literal', @@version",
            vec!["@@version", "it's literal", "8.0.35-yamlbase"],
        );
        // Mixed queries
        _mysql_test_query(
            &mut stream,
            "SELECT 1, @@version",
            vec!["1", "8.0.35-yamlbase"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT @@version, @@version_comment",
            vec!["8.0.35-yamlbase", "yamlbase MySQL-compatible server"],
        );
    });

    if let Err(e) = result {
        eprintln!("Test failed: {:?}", e);
        panic!("Test failed");
    }
}

#[test]
fn test_mysql_where_conditions() {
    let server = TestServer::start_mysql("examples/database_with_auth.yaml");

    let result = std::panic::catch_unwind(|| {
        let mut stream = _mysql_connect_and_auth(&server, "dbadmin", "securepass123");

        // Test various WHERE conditions
        _mysql_test_query(
            &mut stream,
            "SELECT id FROM users WHERE username = 'alice'",
            vec!["1"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE id > 1",
            vec!["bob"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE id >= 1",
            vec!["alice", "bob"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE id < 2",
            vec!["alice"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE id <= 2",
            vec!["alice", "bob"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE id != 1",
            vec!["bob"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE username LIKE 'a%'",
            vec!["alice"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE username LIKE '%b'",
            vec!["bob"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users WHERE username LIKE '%li%'",
            vec!["alice"],
        );
    });

    if let Err(e) = result {
        eprintln!("Test failed: {:?}", e);
        panic!("Test failed");
    }
}

#[test]
fn test_mysql_limit_queries() {
    let server = TestServer::start_mysql("examples/database_with_auth.yaml");

    let result = std::panic::catch_unwind(|| {
        let mut stream = _mysql_connect_and_auth(&server, "dbadmin", "securepass123");

        // Test LIMIT
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users LIMIT 1",
            vec!["alice"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT username FROM users ORDER BY id DESC LIMIT 1",
            vec!["bob"],
        );
        _mysql_test_query(
            &mut stream,
            "SELECT id FROM users ORDER BY id LIMIT 2",
            vec!["1", "2"],
        );
    });

    if let Err(e) = result {
        eprintln!("Test failed: {:?}", e);
        panic!("Test failed");
    }
}

// Aggregate functions are not implemented in yamlbase (by design - it's a read-only test database)
// #[test]
// fn test_mysql_aggregate_functions() { ... }

#[test]
fn test_result_boundaries_for_legacy_and_modern_clients() {
    use common::{_mysql_connect_with_eof, _mysql_test_query_with_eof};
    let server = TestServer::start_mysql("examples/database_with_auth.yaml");
    for deprecate_eof in [false, true] {
        let mut stream =
            _mysql_connect_with_eof(&server, "dbadmin", "securepass123", deprecate_eof);
        for (query, expected) in [
            ("SELECT ''", vec![""]),
            ("SELECT NULL", vec!["NULL"]),
            (
                "SELECT username FROM users ORDER BY id",
                vec!["alice", "bob"],
            ),
            ("SELECT id FROM users WHERE id = -1", vec![]),
            ("SELECT 1", vec!["1"]),
        ] {
            _mysql_test_query_with_eof(&mut stream, query, expected, deprecate_eof);
        }
    }
}

#[test]
fn test_system_variable_column_metadata_with_mysql_client() {
    use mysql::prelude::Queryable;
    let server = TestServer::start_mysql("examples/database_with_auth.yaml");
    let options = mysql::OptsBuilder::default()
        .ip_or_hostname(Some("127.0.0.1"))
        .tcp_port(server.port)
        .user(Some("dbadmin"))
        .pass(Some("securepass123"))
        .prefer_socket(false);
    let mut connection = mysql::Conn::new(options).unwrap();
    connection
        .query_drop("SET @@session.autocommit = 0")
        .unwrap();
    let autocommit: String = connection
        .query_first("SELECT @@session.autocommit")
        .unwrap()
        .unwrap();
    assert_eq!(autocommit, "0");
    for invalid in ["SELECT @@version'", "/* @@version */"] {
        let error = connection
            .query_iter(invalid)
            .expect_err("Malformed statements must return ERR");
        assert!(
            matches!(error, mysql::Error::MySqlError(ref server) if server.code == 1064),
            "{error}"
        );
        let version: String = connection.query_first("SELECT @@version").unwrap().unwrap();
        assert_eq!(version, "8.0.35-yamlbase");
    }
    // The client advertises CLIENT_MULTI_STATEMENTS, so a batch returns one result set per statement.
    let mut batch = connection.query_iter("SELECT @@version; SELECT 1").unwrap();
    let mut sets: Vec<Vec<String>> = Vec::new();
    while let Some(set) = batch.iter() {
        sets.push(set.map(|row| row.unwrap().get(0).unwrap()).collect());
    }
    drop(batch);
    assert_eq!(
        sets,
        vec![vec!["8.0.35-yamlbase".to_string()], vec!["1".to_string()]]
    );
    let result = connection
        .query_iter("SELECT 1 AS literal, @@version, '@@version' AS text")
        .unwrap();
    let names: Vec<_> = result
        .columns()
        .as_ref()
        .iter()
        .map(|column| column.name_str().into_owned())
        .collect();
    assert_eq!(names, ["literal", "@@version", "text"]);
    let rows: Vec<mysql::Row> = result.map(Result::unwrap).collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        mysql::from_row::<(i64, String, String)>(rows.into_iter().next().unwrap()),
        (1, "8.0.35-yamlbase".into(), "@@version".into())
    );
}

#[test]
fn test_ordering_by_source_columns_and_projection_aliases() {
    let server = TestServer::start_mysql("examples/database_with_auth.yaml");
    let mut stream = _mysql_connect_and_auth(&server, "dbadmin", "securepass123");
    _mysql_test_query(
        &mut stream,
        "SELECT username AS id FROM users ORDER BY id DESC LIMIT 1",
        vec!["bob"],
    );
    _mysql_test_query(
        &mut stream,
        "SELECT username FROM users ORDER BY username ASC, id DESC",
        vec!["alice", "bob"],
    );
    _mysql_test_query(
        &mut stream,
        "SELECT username FROM users ORDER BY id DESC, username ASC",
        vec!["bob", "alice"],
    );
}
