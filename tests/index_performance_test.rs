#![allow(clippy::uninlined_format_args)]

use yamlbase::Database;
use yamlbase::database::{Column, Storage, Table, Value};
use yamlbase::yaml::schema::SqlType;

#[tokio::test]
async fn test_primary_key_lookup_matches_full_scan() {
    // Create a database with many rows
    let mut db = Database::new("test_db".to_string());

    let columns = vec![
        Column {
            name: "id".to_string(),
            sql_type: SqlType::Integer,
            primary_key: true,
            nullable: false,
            unique: true,
            default: None,
            references: None,
        },
        Column {
            name: "data".to_string(),
            sql_type: SqlType::Text,
            primary_key: false,
            nullable: false,
            unique: false,
            default: None,
            references: None,
        },
    ];

    let mut table = Table::new("test_table".to_string(), columns);

    // Insert many rows
    const NUM_ROWS: i64 = 10000;
    for i in 1..=NUM_ROWS {
        let row = vec![
            Value::Integer(i),
            Value::Text(format!("Data for row {}", i)),
        ];
        table.insert_row(row).unwrap();
    }

    db.add_table(table).unwrap();

    // Create storage and executor
    use std::sync::Arc;
    use yamlbase::sql::{QueryExecutor, parse_sql};

    let storage = Arc::new(Storage::new(db));
    storage.rebuild_indexes().await;
    let expected = vec![
        Value::Integer(5000),
        Value::Text("Data for row 5000".into()),
    ];
    assert_eq!(
        storage
            .find_by_primary_key("test_table", &Value::Integer(5000))
            .await,
        Some(expected.clone())
    );
    assert_eq!(
        storage
            .find_by_primary_key("test_table", &Value::Integer(0))
            .await,
        None
    );

    let executor = QueryExecutor::new(storage).await.unwrap();
    for query in [
        "SELECT * FROM test_table WHERE id = 5000",
        "SELECT * FROM test_table WHERE data = 'Data for row 5000'",
    ] {
        let statements = parse_sql(query).unwrap();
        let result = executor.execute(&statements[0]).await.unwrap();
        assert_eq!(result.rows.as_slice(), std::slice::from_ref(&expected));
    }
}

#[tokio::test]
async fn test_index_with_different_types() {
    let mut db = Database::new("test_db".to_string());

    // Test with string primary key
    let columns = vec![
        Column {
            name: "username".to_string(),
            sql_type: SqlType::Varchar(50),
            primary_key: true,
            nullable: false,
            unique: true,
            default: None,
            references: None,
        },
        Column {
            name: "email".to_string(),
            sql_type: SqlType::Text,
            primary_key: false,
            nullable: false,
            unique: false,
            default: None,
            references: None,
        },
    ];

    let mut table = Table::new("users".to_string(), columns);

    // Insert test data
    for i in 1..=100 {
        let row = vec![
            Value::Text(format!("user{}", i)),
            Value::Text(format!("user{}@example.com", i)),
        ];
        table.insert_row(row).unwrap();
    }

    db.add_table(table).unwrap();

    use std::sync::Arc;
    use yamlbase::sql::{QueryExecutor, parse_sql};

    let storage = Arc::new(Storage::new(db));
    let executor = QueryExecutor::new(storage.clone()).await.unwrap();

    // Wait for indexes
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Test string primary key lookup
    let query = "SELECT * FROM users WHERE username = 'user50'";
    let statements = parse_sql(query).unwrap();

    let result = executor.execute(&statements[0]).await.unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0], Value::Text("user50".to_string()));
}
