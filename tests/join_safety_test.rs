use std::sync::Arc;
use yamlbase::database::{Column, Database, Storage, Table, Value};
use yamlbase::sql::{QueryExecutor, parse_sql};
use yamlbase::yaml::schema::SqlType;

async fn executor(left: Vec<Value>, right: Vec<Value>, sql_type: SqlType) -> QueryExecutor {
    let mut db = Database::new("join_safety".into());
    for (name, values) in [("left_table", left), ("right_table", right)] {
        let mut table = Table::new(
            name.into(),
            vec![Column {
                name: "id".into(),
                sql_type: sql_type.clone(),
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            }],
        );
        for value in values {
            table.insert_row(vec![value]).unwrap();
        }
        db.add_table(table).unwrap();
    }
    QueryExecutor::new(Arc::new(Storage::new(db)))
        .await
        .unwrap()
}

#[tokio::test]
async fn equality_join_preserves_duplicates_and_excludes_nulls_in_both_orders() {
    let values = vec![Value::Integer(1), Value::Integer(1), Value::Null];
    let executor = executor(values.clone(), values, SqlType::Integer).await;
    for condition in ["l.id = r.id", "r.id = l.id"] {
        let query = parse_sql(&format!(
            "SELECT l.id FROM left_table l JOIN right_table r ON {condition}"
        ))
        .unwrap();
        let result = executor.execute(&query[0]).await.unwrap();
        assert_eq!(result.rows, vec![vec![Value::Integer(1)]; 4]);
    }
}

#[tokio::test]
async fn floating_point_equality_preserves_signed_zero() {
    let executor = executor(
        vec![Value::Double(0.0)],
        vec![Value::Double(-0.0)],
        SqlType::Double,
    )
    .await;
    let query =
        parse_sql("SELECT l.id FROM left_table l JOIN right_table r ON l.id = r.id").unwrap();
    let result = executor.execute(&query[0]).await.unwrap();
    assert_eq!(result.rows.len(), 1);
}

#[tokio::test]
async fn equality_join_rejects_actual_output_above_the_row_limit() {
    let executor = executor(
        vec![Value::Integer(1); 1001],
        vec![Value::Integer(1); 1000],
        SqlType::Integer,
    )
    .await;
    let query =
        parse_sql("SELECT l.id FROM left_table l JOIN right_table r ON l.id = r.id").unwrap();
    let error = executor.execute(&query[0]).await.unwrap_err().to_string();
    assert!(error.contains("maximum of 1000000 rows"), "{error}");
}

#[tokio::test]
async fn cross_join_still_rejects_cartesian_products_above_the_row_limit() {
    let executor = executor(
        vec![Value::Integer(1); 1001],
        vec![Value::Integer(1); 1000],
        SqlType::Integer,
    )
    .await;
    let query = parse_sql("SELECT l.id FROM left_table l CROSS JOIN right_table r").unwrap();
    let error = executor.execute(&query[0]).await.unwrap_err().to_string();
    assert!(error.contains("maximum of 1000000 rows"), "{error}");
}

#[tokio::test]
async fn selective_equality_join_allows_large_inputs_with_bounded_output() {
    let values: Vec<_> = (0..2000).map(Value::Integer).collect();
    let executor = executor(values.clone(), values, SqlType::Integer).await;
    let query =
        parse_sql("SELECT l.id FROM left_table l JOIN right_table r ON l.id = r.id").unwrap();
    let result = executor.execute(&query[0]).await.unwrap();
    assert_eq!(
        result.rows,
        (0..2000)
            .map(|id| vec![Value::Integer(id)])
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn null_comparisons_remain_unknown_under_not_and_logical_operators() {
    let executor = executor(vec![Value::Null], vec![Value::Integer(1)], SqlType::Integer).await;
    for condition in [
        "NOT (l.id = r.id)",
        "NOT (l.id = r.id OR false)",
        "NOT (l.id = r.id AND true)",
        "NOT (CASE WHEN true THEN NULL ELSE false END)",
    ] {
        let query = parse_sql(&format!(
            "SELECT r.id FROM left_table l JOIN right_table r ON {condition}"
        ))
        .unwrap();
        let result = executor.execute(&query[0]).await.unwrap();
        assert!(result.rows.is_empty(), "{condition}");
    }
}

#[tokio::test]
async fn cte_cross_join_rejects_cartesian_products_above_the_row_limit() {
    let executor = executor(
        vec![Value::Integer(1); 1001],
        vec![Value::Integer(1); 1000],
        SqlType::Integer,
    )
    .await;
    let query = parse_sql("WITH l AS (SELECT * FROM left_table), r AS (SELECT * FROM right_table) SELECT * FROM l CROSS JOIN r").unwrap();
    let error = executor.execute(&query[0]).await.unwrap_err().to_string();
    assert!(error.contains("maximum of 1000000 rows"), "{error}");
}
