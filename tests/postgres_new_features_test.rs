mod common;

use common::TestServer;
use std::io::Write;
use std::process::{Command, Stdio};

fn execute_query(server: &mut TestServer, query: &str) -> String {
    let port = server.port;
    let mut client = Command::new("psql")
        .args([
            "-h",
            "127.0.0.1",
            "-p",
            &port.to_string(),
            "-U",
            "yamlbase",
            "-d",
            "test_db",
            "-t", // Tuples only (no headers)
            "-A", // Unaligned output (no column padding)
            "--no-psqlrc",
            "--set=ON_ERROR_STOP=1",
        ])
        .env("PGPASSWORD", "password")
        .env("PGCLIENTENCODING", "UTF8")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("Failed to execute psql");
    // Feed UTF-8 bytes directly so psql receives the same SQL on Windows.
    let write_result = writeln!(client.stdin.take().expect("Missing psql stdin"), "{query};");
    let output = client.wait_with_output().expect("Could not wait for psql");

    if !output.status.success() {
        panic!(
            "psql query failed: {}\nquery: {query}\n{}",
            String::from_utf8_lossy(&output.stderr),
            server.diagnostics()
        );
    }

    write_result.expect("Could not write SQL to psql");
    String::from_utf8(output.stdout)
        .expect("Invalid UTF-8 in psql output")
        .trim()
        .to_string()
}

#[test]
fn test_postgres_string_functions() {
    let yaml = r#"
database:
  name: "test_db"
  auth:
    username: "yamlbase"
    password: "password"

tables:
  test_data:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "TEXT"
      description: "TEXT"
    data:
      - id: 1
        name: "Alice Johnson"
        description: "Senior Developer"
      - id: 2
        name: "Bob Smith"
        description: "Project Manager"
      - id: 3
        name: "Charlie Brown"
        description: "UX Designer"
"#;

    let mut server = TestServer::start_postgres_with_yaml(yaml);

    // Test string functions
    let result = execute_query(&mut server, "SELECT LEFT('Hello World', 5)");
    assert_eq!(result, "Hello");

    let result = execute_query(&mut server, "SELECT RIGHT('Hello World', 5)");
    assert_eq!(result, "World");

    let result = execute_query(&mut server, "SELECT POSITION('World', 'Hello World')");
    assert_eq!(result, "7");

    let result = execute_query(&mut server, "SELECT '🎉🎊🎈'");
    assert_eq!(result, "🎉🎊🎈");

    let result = execute_query(&mut server, "SELECT POSITION('🎊', '🎉🎊🎈')");
    assert_eq!(result, "2"); // Character position

    // Test LTRIM - psql trims trailing whitespace, so test with concatenation
    let result = execute_query(&mut server, "SELECT CONCAT(LTRIM('  hello  '), 'X')");
    assert_eq!(result, "hello  X");

    // Test RTRIM
    let result = execute_query(&mut server, "SELECT CONCAT('X', RTRIM('  hello  '))");
    assert_eq!(result, "X  hello");

    let result = execute_query(&mut server, "SELECT CONCAT('Hello', ' ', 'World')");
    assert_eq!(result, "Hello World");
}

#[test]
fn test_postgres_math_functions() {
    let yaml = r#"
database:
  name: "test_db"
  auth:
    username: "yamlbase"
    password: "password"

tables:
  numbers:
    columns:
      id: "INTEGER PRIMARY KEY"
      value: "DOUBLE"
    data:
      - id: 1
        value: 3.14159
      - id: 2
        value: -2.5
      - id: 3
        value: 10.7
"#;

    let mut server = TestServer::start_postgres_with_yaml(yaml);

    // Test math functions
    let result = execute_query(&mut server, "SELECT ROUND(3.14159)");
    assert_eq!(result, "3");

    let result = execute_query(&mut server, "SELECT ROUND(3.14159, 2)");
    assert_eq!(result, "3.14");

    let result = execute_query(&mut server, "SELECT CEIL(3.1)");
    assert_eq!(result, "4");

    let result = execute_query(&mut server, "SELECT FLOOR(3.9)");
    assert_eq!(result, "3");

    let result = execute_query(&mut server, "SELECT ABS(-5)");
    assert_eq!(result, "5");

    let result = execute_query(&mut server, "SELECT ABS(-3.14)");
    assert_eq!(result, "3.14");

    let result = execute_query(&mut server, "SELECT MOD(10, 3)");
    assert_eq!(result, "1");

    let result = execute_query(
        &mut server,
        "SELECT ROUND(value, 1) FROM numbers WHERE id = 1",
    );
    assert_eq!(result, "3.1");
}

#[test]
fn test_postgres_cast_function() {
    let yaml = r#"
database:
  name: "test_db"
  auth:
    username: "yamlbase"
    password: "password"

tables:
  test_data:
    columns:
      id: "INTEGER PRIMARY KEY"
    data:
      - id: 1
"#;

    let mut server = TestServer::start_postgres_with_yaml(yaml);

    // Test CAST function
    let result = execute_query(&mut server, "SELECT CAST('123' AS INTEGER)");
    assert_eq!(result, "123");

    let result = execute_query(&mut server, "SELECT CAST(45.67 AS INTEGER)");
    assert_eq!(result, "45");

    let result = execute_query(&mut server, "SELECT CAST('3.14' AS FLOAT)");
    assert_eq!(result, "3.14");

    let result = execute_query(&mut server, "SELECT CAST(42 AS TEXT)");
    assert_eq!(result, "42");

    let result = execute_query(&mut server, "SELECT CAST('2025-01-15' AS DATE)");
    assert_eq!(result, "2025-01-15");

    for (input, expected) in [
        ("1", ["t", "true"]),
        ("'true'", ["t", "true"]),
        ("0", ["f", "false"]),
    ] {
        let query = format!("SELECT CAST({input} AS BOOLEAN)");
        let actual = execute_query(&mut server, &query);
        assert!(
            expected.contains(&actual.as_str()),
            "expected a boolean in {expected:?} for {input}, got {actual:?}"
        );
    }
}

#[test]
fn test_postgres_right_join() {
    let yaml = r#"
database:
  name: "test_db"
  auth:
    username: "yamlbase"
    password: "password"

tables:
  employees:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "TEXT"
      dept_id: "INTEGER"
    data:
      - id: 1
        name: "Alice"
        dept_id: 1
      - id: 2
        name: "Bob"
        dept_id: 2
      - id: 3
        name: "Charlie"
        dept_id: null

  departments:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "TEXT"
    data:
      - id: 1
        name: "Engineering"
      - id: 2
        name: "Sales"
      - id: 3
        name: "Marketing"
"#;

    let mut server = TestServer::start_postgres_with_yaml(yaml);

    // Test RIGHT JOIN - just verify we can execute it without error
    let result = execute_query(
        &mut server,
        "SELECT d.name FROM employees e RIGHT JOIN departments d ON e.dept_id = d.id WHERE e.name IS NULL",
    );
    assert_eq!(result, "Marketing"); // Only Marketing has no employees
}

#[test]
fn test_postgres_date_functions() {
    let yaml = r#"
database:
  name: "test_db"
  auth:
    username: "yamlbase"
    password: "password"

tables:
  events:
    columns:
      id: "INTEGER PRIMARY KEY"
      event_date: "DATE"
    data:
      - id: 1
        event_date: "2025-01-15"
      - id: 2
        event_date: "2025-12-25"
"#;

    let mut server = TestServer::start_postgres_with_yaml(yaml);

    // Test date functions
    let result = execute_query(&mut server, "SELECT CURRENT_DATE");
    let today = chrono::Local::now().naive_local().date();
    assert_eq!(result, today.to_string());

    let result = execute_query(&mut server, "SELECT CURRENT_TIMESTAMP");
    // Parse timestamp and check it's recent
    let current_timestamp = chrono::NaiveDateTime::parse_from_str(&result, "%Y-%m-%d %H:%M:%S")
        .expect("Failed to parse timestamp");
    let now = chrono::Local::now().naive_local();
    // Check that timestamp is within 1 minute of now
    assert!((current_timestamp.and_utc().timestamp() - now.and_utc().timestamp()).abs() < 60);

    // Test DATE_FORMAT with column values
    let result = execute_query(&mut server, "SELECT event_date FROM events WHERE id = 1");
    assert_eq!(result, "2025-01-15");

    // Test DATE_FORMAT with literal date
    let result = execute_query(&mut server, "SELECT DATE_FORMAT('2025-01-15', '%d/%m/%Y')");
    assert_eq!(result, "15/01/2025");
}

/// A socket bound to 127.0.0.1 on the server's port would receive the test's
/// loopback connections instead of yamlbase, so binding one must fail.
#[test]
fn test_server_port_cannot_be_shadowed_on_loopback() {
    let server = TestServer::start_postgres_with_yaml(
        r#"
database:
  name: "test_db"
tables:
  t:
    columns:
      id: "INTEGER PRIMARY KEY"
    data:
      - id: 1
"#,
    );
    let shadow = std::net::TcpListener::bind(("127.0.0.1", server.port));
    assert!(
        shadow.is_err(),
        "another socket bound 127.0.0.1:{} beside the test server",
        server.port
    );
}
