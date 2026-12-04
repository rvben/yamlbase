mod common;

use common::TestServer;
use mysql::Conn;
use mysql::prelude::*;

fn connect_mysql(server: &TestServer) -> Result<Conn, mysql::Error> {
    server.mysql_client("admin", "password", Some("test"))
}

#[test]
fn test_mysql_information_schema_tables() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
      email: "VARCHAR(200)"
    data:
      - id: 1
        name: "Alice"
        email: "alice@example.com"
      - id: 2
        name: "Bob"
        email: "bob@example.com"
  
  orders:
    columns:
      id: "INTEGER PRIMARY KEY"
      user_id: "INTEGER REFERENCES users(id)"
      product: "VARCHAR(100)"
      quantity: "INTEGER"
    data:
      - id: 1
        user_id: 1
        product: "Widget"
        quantity: 5
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test INFORMATION_SCHEMA.TABLES - should return only the projected columns
    let query_result = conn.query_map(
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE()",
        |row| {
            use mysql::from_row;
            let full_row = from_row::<mysql::Row>(row);
            // Now returns only the projected columns
            let schema: String = full_row.get(0).unwrap();
            let name: String = full_row.get(1).unwrap();
            let table_type: String = full_row.get(2).unwrap();
            (schema, name, table_type)
        }
    ).expect("Failed to query INFORMATION_SCHEMA.TABLES");
    let tables: Vec<(String, String, String)> = query_result;

    assert_eq!(tables.len(), 2, "Should have 2 tables");
    assert!(tables.iter().any(|(_, name, _)| name == "users"));
    assert!(tables.iter().any(|(_, name, _)| name == "orders"));

    for (schema, _, table_type) in &tables {
        assert_eq!(schema, "test");
        assert_eq!(table_type, "BASE TABLE");
    }
}

#[test]
fn test_mysql_information_schema_columns() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  products:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100) NOT NULL"
      price: "DECIMAL(10,2)"
      created_at: "TIMESTAMP"
    data:
      - id: 1
        name: "Laptop"
        price: 999.99
        created_at: "2024-01-01 12:00:00"
  decoy:
    columns:
      id: "INTEGER PRIMARY KEY"
    data:
      - id: 1
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test INFORMATION_SCHEMA.COLUMNS - should return only the projected columns
    let query_result = conn.query_map(
        "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLUMN_KEY FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'products' ORDER BY ORDINAL_POSITION",
        |row| {
            use mysql::from_row;
            let full_row = from_row::<mysql::Row>(row);
            // Now returns only the projected columns
            let table_name: String = full_row.get(0).unwrap();
            let column_name: String = full_row.get(1).unwrap();
            let data_type: String = full_row.get(2).unwrap();
            let is_nullable: String = full_row.get(3).unwrap();
            let column_key: String = full_row.get(4).unwrap();
            (table_name, column_name, data_type, is_nullable, column_key)
        }
    ).expect("Failed to query INFORMATION_SCHEMA.COLUMNS");
    let columns: Vec<(String, String, String, String, String)> = query_result;

    assert_eq!(columns.len(), 4, "Should have 4 columns");

    // Check column details
    assert_eq!(
        columns[0],
        (
            "products".to_string(),
            "id".to_string(),
            "int".to_string(),
            "NO".to_string(),
            "PRI".to_string()
        )
    );
    assert_eq!(columns[1].1, "name");
    assert_eq!(columns[1].2, "varchar");
    assert_eq!(columns[1].3, "NO");

    assert_eq!(columns[2].1, "price");
    assert_eq!(columns[2].2, "decimal");

    assert_eq!(columns[3].1, "created_at");
    assert_eq!(columns[3].2, "timestamp");
}

#[test]
fn test_mysql_information_schema_foreign_keys() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  departments:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
    data:
      - id: 1
        name: "Engineering"
  
  employees:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
      dept_id: "INTEGER REFERENCES departments(id)"
    data:
      - id: 1
        name: "Alice"
        dept_id: 1
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test INFORMATION_SCHEMA.KEY_COLUMN_USAGE for foreign keys - should return only projected columns
    let query_result = conn.query_map(
        "SELECT TABLE_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = 'test' AND REFERENCED_TABLE_NAME IS NOT NULL",
        |row| {
            use mysql::from_row;
            let full_row = from_row::<mysql::Row>(row);
            // Now returns only the projected columns
            let table_name: String = full_row.get(0).unwrap();
            let column_name: String = full_row.get(1).unwrap();
            let ref_table: String = full_row.get(2).unwrap();
            let ref_column: String = full_row.get(3).unwrap();
            (table_name, column_name, ref_table, ref_column)
        }
    ).expect("Failed to query foreign keys");
    let foreign_keys: Vec<(String, String, String, String)> = query_result;

    assert_eq!(foreign_keys.len(), 1, "Should have 1 foreign key");
    // Note: The referenced table/column names may be uppercase due to how they're parsed
    assert_eq!(foreign_keys[0].0, "employees");
    assert_eq!(foreign_keys[0].1, "dept_id");
    assert_eq!(foreign_keys[0].2.to_lowercase(), "departments");
    assert_eq!(foreign_keys[0].3.to_lowercase(), "id");
}

#[test]
fn test_mysql_information_schema_schemata() {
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

    // Test INFORMATION_SCHEMA.SCHEMATA - should return only the projected columns
    let query_result = conn.query_map(
        "SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'test'",
        |row| {
            use mysql::from_row;
            let full_row = from_row::<mysql::Row>(row);
            // Now returns only the projected columns
            let schema_name: String = full_row.get(0).unwrap();
            let charset: String = full_row.get(1).unwrap();
            (schema_name, charset)
        }
    ).expect("Failed to query INFORMATION_SCHEMA.SCHEMATA");
    let schemata: Vec<(String, String)> = query_result;

    assert!(!schemata.is_empty(), "Should list the database as a schema");
    assert_eq!(schemata.len(), 1);
    assert_eq!(schemata[0].0, "test");
    assert_eq!(schemata[0].1, "utf8mb4");
}

#[test]
fn test_mysql_information_schema_column_projection() {
    let yaml = r#"
database:
  name: "test"
  auth:
    username: "admin"
    password: "password"

tables:
  test_table:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
    data:
      - id: 1
        name: "Test"
  decoy:
    columns:
      id: "INTEGER PRIMARY KEY"
    data:
      - id: 1
"#;

    let _server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&_server).expect("Failed to connect");

    // Test that SELECT returns only the requested columns, not all 22 columns
    let query_result: Vec<mysql::Row> = conn.query(
        "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'test_table' ORDER BY ORDINAL_POSITION"
    ).expect("Failed to query INFORMATION_SCHEMA.COLUMNS");

    // Should have exactly 2 columns returned (not 22)
    assert!(!query_result.is_empty(), "Should have at least one row");
    let first_row = &query_result[0];

    // The row should have exactly 2 columns
    assert_eq!(
        first_row.len(),
        2,
        "Row should have exactly 2 columns, not all 22"
    );

    // Only the filtered table's columns, in ordinal order
    let rows: Vec<(String, String)> = query_result.into_iter().map(mysql::from_row).collect();
    assert_eq!(
        rows,
        vec![
            ("test_table".to_string(), "id".to_string()),
            ("test_table".to_string(), "name".to_string()),
        ]
    );

    // Test wildcard still returns all columns
    let wildcard_result: Vec<mysql::Row> = conn
        .query("SELECT * FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'test_table' LIMIT 1")
        .expect("Failed to query INFORMATION_SCHEMA.COLUMNS with wildcard");

    assert_eq!(wildcard_result.len(), 1, "LIMIT 1 returns one row");
    let wildcard_row = &wildcard_result[0];

    // Wildcard should return all 22 columns
    assert_eq!(
        wildcard_row.len(),
        22,
        "Wildcard should return all 22 columns"
    );
}

#[test]
fn test_mysql_information_schema_keeps_string_literals() {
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

    let server = TestServer::start_mysql_with_yaml(yaml);
    let mut conn = connect_mysql(&server).expect("Failed to connect");

    // Literals survive the catalog rewrite, and a spaced qualifier still names the catalog.
    let rows: Vec<(String, String, String)> = conn
        .query(
            r"SELECT 'it''s', 'a\\b', TABLE_NAME FROM information_schema . TABLES WHERE TABLE_SCHEMA = 'test'",
        )
        .expect("catalog query with literals");
    assert_eq!(
        rows,
        vec![("it's".to_string(), r"a\b".to_string(), "dummy".to_string())]
    );
}
