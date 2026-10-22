use chrono::NaiveDate;
use std::sync::Arc;
use yamlbase::database::{Column, Database, Storage, Table, Value};
use yamlbase::sql::{QueryExecutor, parse_sql};
use yamlbase::yaml::schema::SqlType;

fn date(year: i32, month: u32, day: u32) -> Value {
    Value::Date(NaiveDate::from_ymd_opt(year, month, day).unwrap())
}

async fn executor() -> QueryExecutor {
    let columns = [
        ("id", SqlType::Integer),
        ("event_date", SqlType::Date),
        ("months", SqlType::Integer),
    ]
    .into_iter()
    .map(|(name, sql_type)| Column {
        name: name.into(),
        sql_type,
        primary_key: false,
        nullable: true,
        unique: false,
        default: None,
        references: None,
    })
    .collect();
    let mut table = Table::new("dates".into(), columns);
    for row in [
        vec![Value::Integer(1), date(2024, 1, 31), Value::Integer(1)],
        vec![Value::Integer(2), date(2025, 3, 31), Value::Integer(-1)],
        vec![Value::Integer(3), Value::Null, Value::Integer(1)],
    ] {
        table.insert_row(row).unwrap();
    }
    let mut db = Database::new("date_rows".into());
    db.add_table(table).unwrap();
    QueryExecutor::new(Arc::new(Storage::new(db)))
        .await
        .unwrap()
}

#[tokio::test]
async fn date_functions_evaluate_row_arguments_in_tables_and_ctes() {
    let executor = executor().await;
    for source in [
        "SELECT id, event_date, months FROM dates",
        "SELECT * FROM dates",
    ] {
        let query = parse_sql(&format!(
            "WITH d AS ({source}) SELECT ADD_MONTHS(event_date, months), LAST_DAY(ADD_MONTHS(event_date, months)) FROM d ORDER BY id"
        )).unwrap();
        let result = executor.execute(&query[0]).await.unwrap();
        assert_eq!(
            result.rows,
            vec![
                vec![date(2024, 2, 29), date(2024, 2, 29)],
                vec![date(2025, 2, 28), date(2025, 2, 28)],
                vec![Value::Null, Value::Null],
            ]
        );
    }
    let query = parse_sql(
        "SELECT ADD_MONTHS(event_date, months), LAST_DAY(event_date) FROM dates ORDER BY id",
    )
    .unwrap();
    let result = executor.execute(&query[0]).await.unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![date(2024, 2, 29), date(2024, 1, 31)],
            vec![date(2025, 2, 28), date(2025, 3, 31)],
            vec![Value::Null, Value::Null],
        ]
    );
}

#[tokio::test]
async fn invalid_month_counts_return_errors_instead_of_panicking_or_becoming_null() {
    let executor = executor().await;
    for query in [
        "SELECT ADD_MONTHS(DATE '2024-01-31', 9223372036854775807)",
        "SELECT ADD_MONTHS(DATE '2024-01-31', (-9223372036854775807 - 1))",
        "WITH d AS (SELECT event_date FROM dates) SELECT ADD_MONTHS(event_date, 9223372036854775807) FROM d",
    ] {
        let query = parse_sql(query).unwrap();
        let error = executor.execute(&query[0]).await.unwrap_err().to_string();
        assert!(error.contains("out of range"), "{error}");
    }
}

#[tokio::test]
async fn constant_date_functions_preserve_nulls_and_leap_years() {
    let executor = executor().await;
    let query = parse_sql("SELECT ADD_MONTHS(NULL, 1), ADD_MONTHS(DATE '2024-01-01', NULL), LAST_DAY(NULL), LAST_DAY(DATE '2024-02-10')").unwrap();
    let result = executor.execute(&query[0]).await.unwrap();
    assert_eq!(
        result.rows,
        vec![vec![
            Value::Null,
            Value::Null,
            Value::Null,
            date(2024, 2, 29)
        ]]
    );
}

#[tokio::test]
async fn qualified_and_quoted_constant_date_functions_use_their_own_operation() {
    let executor = executor().await;
    for name in ["pg_catalog.ADD_MONTHS", "\"add_months\""] {
        let query = parse_sql(&format!("SELECT {name}(DATE '2024-01-31', 1)")).unwrap();
        let result = executor.execute(&query[0]).await.unwrap();
        assert_eq!(result.rows, vec![vec![date(2024, 2, 29)]]);
    }
}
