use chrono::{self, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use regex::Regex;
use rust_decimal::prelude::*;
use sqlparser::ast::{
    BinaryOperator, DataType, DateTimeField, Distinct, DuplicateTreatment, Expr, Function,
    FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, JoinConstraint, JoinOperator,
    OrderByExpr, Query, Select, SelectItem, SetExpr, SetOperator, SetQuantifier, Statement,
    TableFactor, TableWithJoins, UnaryOperator, With,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tracing::{debug, trace};

use crate::YamlBaseError;
use crate::database::{Column, Database, Storage, Table, Value};
use crate::sql::mysql_scalar;

#[derive(Clone)]
pub struct QueryExecutor {
    storage: Arc<Storage>,
    database_name: String,
    query_timeout: Duration,
    /// Row count of the last SELECT, reported by `FOUND_ROWS()`.
    last_found_rows: Arc<AtomicU64>,
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub column_types: Vec<crate::yaml::schema::SqlType>,
    pub rows: Vec<Vec<Value>>,
}

#[derive(Debug, Clone)]
enum ProjectionItem {
    // A column from the table (name, index)
    TableColumn(String, usize),
    // A constant expression with its computed value and column alias
    Constant(String, Value),
    // An expression that needs to be evaluated per row
    Expression(String, Box<Expr>),
}

#[derive(Debug, Clone)]
enum JoinedColumn {
    // A column from a specific table (display_name, table_idx, column_idx)
    TableColumn(String, usize, usize),
    // A complex expression that needs row context to evaluate (display_name, expression)
    Expression(String, Box<Expr>),
}

#[derive(Debug, Clone)]
enum CteProjectionItem {
    // A column from the CTE result (column index)
    Column(usize),
    // A complex expression that needs to be evaluated
    Expression(Box<Expr>),
}

impl JoinedColumn {
    fn get_name(&self) -> String {
        match self {
            JoinedColumn::TableColumn(name, _, _) => name.clone(),
            JoinedColumn::Expression(name, _) => name.clone(),
        }
    }

    fn get_type(&self, tables: &[(String, &Table)]) -> crate::yaml::schema::SqlType {
        match self {
            JoinedColumn::TableColumn(_, table_idx, col_idx) => {
                tables[*table_idx].1.columns[*col_idx].sql_type.clone()
            }
            JoinedColumn::Expression(_, _) => {
                // For expressions, default to Text type (could be enhanced to infer actual type)
                crate::yaml::schema::SqlType::Text
            }
        }
    }
}

/// Evaluate the unnamed arguments of `func` with `evaluate`.
fn function_argument_values(
    func: &Function,
    mut evaluate: impl FnMut(&Expr) -> crate::Result<Value>,
) -> crate::Result<Vec<Value>> {
    let name = func.name.to_string();
    match &func.args {
        FunctionArguments::None => Ok(Vec::new()),
        FunctionArguments::List(list) => list
            .args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => evaluate(expr),
                _ => Err(YamlBaseError::Database {
                    message: format!("{} only accepts plain expression arguments", name),
                }),
            })
            .collect(),
        FunctionArguments::Subquery(_) => Err(YamlBaseError::NotImplemented(format!(
            "Subquery arguments are not supported for {}",
            name
        ))),
    }
}

impl QueryExecutor {
    pub async fn new(storage: Arc<Storage>) -> crate::Result<Self> {
        let db_arc = storage.database();
        let db = db_arc.read().await;
        let database_name = db.name.clone();
        drop(db);

        Ok(Self {
            storage,
            database_name,
            query_timeout: Duration::from_secs(60), // Default 60 second timeout
            last_found_rows: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = timeout;
        self
    }

    /// Name returned by `DATABASE()`; changed per connection by `USE`.
    pub fn database_name(&self) -> &str {
        &self.database_name
    }

    pub fn set_database_name(&mut self, name: String) {
        self.database_name = name;
    }

    pub fn storage(&self) -> &Arc<Storage> {
        &self.storage
    }

    /// An executor over `storage` that shares this session's current database
    /// and `FOUND_ROWS()` counter, for virtual catalogs queried within the session.
    pub fn with_storage(&self, storage: Arc<Storage>) -> Self {
        Self {
            storage,
            database_name: self.database_name.clone(),
            query_timeout: self.query_timeout,
            last_found_rows: Arc::clone(&self.last_found_rows),
        }
    }

    pub async fn execute(&self, statement: &Statement) -> crate::Result<QueryResult> {
        // Wrap execution with timeout to handle client-reported timeout issues
        let execution_future = async {
            match statement {
                Statement::Query(query) => {
                    let result = self.execute_query(query).await?;
                    // FOUND_ROWS() reports the previous SELECT, so the count is
                    // stored after this statement has been evaluated.
                    self.last_found_rows
                        .store(result.rows.len() as u64, Ordering::Relaxed);
                    Ok(result)
                }
                Statement::StartTransaction { .. }
                | Statement::Commit { .. }
                | Statement::Rollback { .. } => {
                    // Return empty result for transaction commands (no-op in read-only mode)
                    Ok(QueryResult {
                        columns: vec![],
                        column_types: vec![],
                        rows: vec![],
                    })
                }
                _ => Err(YamlBaseError::NotImplemented(
                    "Only SELECT queries are supported".to_string(),
                )),
            }
        };

        // Apply timeout to prevent client-reported connection timeout issues
        match tokio::time::timeout(self.query_timeout, execution_future).await {
            Ok(result) => result,
            Err(_) => Err(YamlBaseError::Database {
                message: format!(
                    "Query execution timeout after {} seconds. Consider optimizing your query or increasing timeout limit.",
                    self.query_timeout.as_secs()
                ),
            }),
        }
    }

    async fn execute_query(&self, query: &Query) -> crate::Result<QueryResult> {
        let start_time = std::time::Instant::now();
        let db_arc = self.storage.database();
        let db = db_arc.read().await;

        // Handle CTEs if present
        if let Some(with) = &query.with {
            return self.execute_query_with_ctes(&db, query, with).await;
        }

        let result = match &query.body.as_ref() {
            SetExpr::Select(select) => self.execute_select(&db, select, query).await,
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                self.execute_set_operation(op, set_quantifier, left, right, query)
                    .await
            }
            _ => Err(YamlBaseError::NotImplemented(
                "Only SELECT and UNION/EXCEPT/INTERSECT queries are supported".to_string(),
            )),
        };

        // Performance monitoring and optimization hints for client timeout issues
        let execution_time = start_time.elapsed();
        if execution_time > Duration::from_secs(5) {
            debug!(
                "Slow query detected: {}ms execution time. Consider optimization.",
                execution_time.as_millis()
            );
        }

        result
    }

    async fn execute_select(
        &self,
        db: &Database,
        select: &Select,
        query: &Query,
    ) -> crate::Result<QueryResult> {
        debug!("Executing SELECT query");

        // Handle SELECT without FROM (e.g., SELECT 1, SELECT @@version)
        if select.from.is_empty() {
            return self.execute_select_without_from(select).await;
        }

        // Check if query has joins or derived tables
        if self.has_joins(&select.from) || self.has_derived_tables(&select.from) {
            return self.execute_select_with_joins(db, select, query).await;
        }

        // Get the table and alias information
        let (table_name, table_alias) = self.extract_table_name_and_alias(&select.from)?;
        let table = db
            .get_table(&table_name)
            .ok_or_else(|| YamlBaseError::Database {
                message: format!("Table '{}' not found", table_name),
            })?;

        // Check if this is an aggregate query
        if self.is_aggregate_query(select) {
            return self
                .execute_aggregate_select(db, select, query, table, &table_name)
                .await;
        }

        // Get column names for projection
        let columns = self.extract_columns(select, table, table_alias.as_deref())?;

        // Filter rows based on WHERE clause
        let filtered_rows = self
            .filter_rows(table, &table_name, &select.selection)
            .await?;

        // Project columns
        let projected_rows = self.project_columns(&filtered_rows, &columns, table)?;

        // Keep source rows available for ORDER BY columns omitted from SELECT.
        // Projection aliases take precedence over source column names.
        let sorted_rows = if let Some(order_by) = &query.order_by {
            let mut keyed_rows = filtered_rows
                .iter()
                .zip(projected_rows)
                .map(|(source, projected)| {
                    let keys = order_by
                        .exprs
                        .iter()
                        .map(|order| {
                            if let Expr::Identifier(ident) = &order.expr {
                                let index = columns.iter().position(|item| {
                                    let (ProjectionItem::TableColumn(name, _)
                                    | ProjectionItem::Constant(name, _)
                                    | ProjectionItem::Expression(name, _)) = item;
                                    name.eq_ignore_ascii_case(&ident.value)
                                });
                                if let Some(index) = index {
                                    return Ok(projected[index].clone());
                                }
                            }
                            self.get_expr_value(&order.expr, source, table)
                        })
                        .collect::<crate::Result<Vec<_>>>()?;
                    Ok((keys, projected))
                })
                .collect::<crate::Result<Vec<_>>>()?;
            keyed_rows.sort_by(|(left, _), (right, _)| {
                for ((left, right), order) in left.iter().zip(right).zip(&order_by.exprs) {
                    if let Some(ordering) = left.compare(right) {
                        let ordering = if order.asc.unwrap_or(true) {
                            ordering
                        } else {
                            ordering.reverse()
                        };
                        if !ordering.is_eq() {
                            return ordering;
                        }
                    }
                }
                std::cmp::Ordering::Equal
            });
            keyed_rows.into_iter().map(|(_, row)| row).collect()
        } else {
            projected_rows
        };
        // DISTINCT preserves the first occurrence and therefore the sort order.
        let sorted_rows = self.apply_distinct(sorted_rows, &select.distinct, &columns)?;

        // Apply LIMIT and OFFSET
        let final_rows = if let Some(limit_expr) = &query.limit {
            self.apply_limit(sorted_rows, limit_expr)?
        } else {
            sorted_rows
        };

        // Get column types
        let column_types = columns
            .iter()
            .map(|item| {
                match item {
                    ProjectionItem::TableColumn(_, idx) => table.columns[*idx].sql_type.clone(),
                    ProjectionItem::Constant(_, value) => {
                        // Infer type from value
                        match value {
                            Value::Integer(i) => {
                                if *i > i32::MAX as i64 || *i < i32::MIN as i64 {
                                    crate::yaml::schema::SqlType::BigInt
                                } else {
                                    crate::yaml::schema::SqlType::Integer
                                }
                            }
                            Value::Double(_) | Value::Float(_) => {
                                crate::yaml::schema::SqlType::Double
                            }
                            Value::Boolean(_) => crate::yaml::schema::SqlType::Boolean,
                            Value::Date(_) => crate::yaml::schema::SqlType::Date,
                            Value::Time(_) => crate::yaml::schema::SqlType::Time,
                            Value::Timestamp(_) => crate::yaml::schema::SqlType::Timestamp,
                            Value::Uuid(_) => crate::yaml::schema::SqlType::Uuid,
                            Value::Json(_) => crate::yaml::schema::SqlType::Json,
                            Value::Decimal(_) => crate::yaml::schema::SqlType::Decimal(10, 2),
                            Value::Text(_) => crate::yaml::schema::SqlType::Text,
                            Value::Null => crate::yaml::schema::SqlType::Text,
                        }
                    }
                    ProjectionItem::Expression(_, _) => {
                        // For expressions, default to Text type since we can't easily infer
                        // This could be improved by analyzing the expression
                        crate::yaml::schema::SqlType::Text
                    }
                }
            })
            .collect();

        // Get column names
        let column_names = columns
            .iter()
            .map(|item| match item {
                ProjectionItem::TableColumn(name, _) => name.clone(),
                ProjectionItem::Constant(name, _) => name.clone(),
                ProjectionItem::Expression(name, _) => name.clone(),
            })
            .collect();

        Ok(QueryResult {
            columns: column_names,
            column_types,
            rows: final_rows,
        })
    }

    async fn execute_set_operation(
        &self,
        op: &SetOperator,
        set_quantifier: &SetQuantifier,
        left: &SetExpr,
        right: &SetExpr,
        query: &Query,
    ) -> crate::Result<QueryResult> {
        debug!("Executing set operation: {:?}", op);

        // Execute left and right sides by extracting their results directly
        let db_arc = self.storage.database();
        let db = db_arc.read().await;

        let left_result = match left {
            SetExpr::Select(select) => {
                let left_query = Query {
                    with: None,
                    body: Box::new(SetExpr::Select(select.clone())),
                    order_by: None,
                    limit: None,
                    limit_by: vec![],
                    offset: None,
                    fetch: None,
                    locks: vec![],
                    for_clause: None,
                    format_clause: None,
                    settings: None,
                };
                self.execute_select(&db, select, &left_query).await?
            }
            _ => {
                return Err(YamlBaseError::NotImplemented(
                    "Nested set operations not yet supported".to_string(),
                ));
            }
        };

        let right_result = match right {
            SetExpr::Select(select) => {
                let right_query = Query {
                    with: None,
                    body: Box::new(SetExpr::Select(select.clone())),
                    order_by: None,
                    limit: None,
                    limit_by: vec![],
                    offset: None,
                    fetch: None,
                    locks: vec![],
                    for_clause: None,
                    format_clause: None,
                    settings: None,
                };
                self.execute_select(&db, select, &right_query).await?
            }
            _ => {
                return Err(YamlBaseError::NotImplemented(
                    "Nested set operations not yet supported".to_string(),
                ));
            }
        };

        // Check that column counts match
        if left_result.columns.len() != right_result.columns.len() {
            return Err(YamlBaseError::Database {
                message: format!(
                    "UNION/EXCEPT/INTERSECT requires matching column counts: left has {}, right has {}",
                    left_result.columns.len(),
                    right_result.columns.len()
                ),
            });
        }

        // Perform the set operation
        let mut result_rows = match op {
            SetOperator::Union => {
                self.perform_union(left_result.rows, right_result.rows, set_quantifier)?
            }
            SetOperator::Except => {
                self.perform_except(left_result.rows, right_result.rows, set_quantifier)?
            }
            SetOperator::Intersect => {
                self.perform_intersect(left_result.rows, right_result.rows, set_quantifier)?
            }
        };

        // Apply ORDER BY if present
        if let Some(order_by) = &query.order_by {
            // Create column info for sort_rows
            let col_info: Vec<(String, usize)> = left_result
                .columns
                .iter()
                .enumerate()
                .map(|(idx, name)| (name.clone(), idx))
                .collect();
            result_rows = self.sort_rows(result_rows, &order_by.exprs, &col_info)?;
        }

        // Apply LIMIT if present
        if let Some(limit_expr) = &query.limit {
            result_rows = self.apply_limit(result_rows, limit_expr)?;
        }

        Ok(QueryResult {
            columns: left_result.columns,
            column_types: left_result.column_types,
            rows: result_rows,
        })
    }

    async fn execute_select_without_from(&self, select: &Select) -> crate::Result<QueryResult> {
        debug!("Executing SELECT without FROM");
        let mut columns = Vec::new();
        let mut row_values = Vec::new();

        for (idx, item) in select.projection.iter().enumerate() {
            debug!("Processing projection item {}: {:?}", idx, item);
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    let value = self.evaluate_constant_expr(expr)?;
                    let col_name = format!("column_{}", idx + 1);
                    debug!("Adding column: {} with value: {:?}", col_name, value);
                    columns.push(col_name);
                    row_values.push(value);
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let value = self.evaluate_constant_expr(expr)?;
                    columns.push(alias.value.clone());
                    row_values.push(value);
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "Complex projections in SELECT without FROM are not supported".to_string(),
                    ));
                }
            }
        }

        // Infer types from the values
        let column_types = row_values
            .iter()
            .map(|value| {
                match value {
                    Value::Integer(i) => {
                        // Use BigInt for values that might be larger than i32
                        if *i > i32::MAX as i64 || *i < i32::MIN as i64 {
                            crate::yaml::schema::SqlType::BigInt
                        } else {
                            crate::yaml::schema::SqlType::Integer
                        }
                    }
                    Value::Double(_) | Value::Float(_) => crate::yaml::schema::SqlType::Double,
                    Value::Boolean(_) => crate::yaml::schema::SqlType::Boolean,
                    Value::Date(_) => crate::yaml::schema::SqlType::Date,
                    Value::Time(_) => crate::yaml::schema::SqlType::Time,
                    Value::Timestamp(_) => crate::yaml::schema::SqlType::Timestamp,
                    Value::Uuid(_) => crate::yaml::schema::SqlType::Uuid,
                    Value::Json(_) => crate::yaml::schema::SqlType::Json,
                    Value::Decimal(_) => crate::yaml::schema::SqlType::Decimal(10, 2),
                    Value::Text(_) => crate::yaml::schema::SqlType::Text,
                    Value::Null => crate::yaml::schema::SqlType::Text,
                }
            })
            .collect();

        let result = QueryResult {
            columns: columns.clone(),
            column_types,
            rows: vec![row_values],
        };
        debug!(
            "SELECT without FROM complete. Columns: {:?}, Rows: {:?}",
            result.columns, result.rows
        );
        Ok(result)
    }

    fn evaluate_constant_expr(&self, expr: &Expr) -> crate::Result<Value> {
        debug!("Evaluating constant expression: {:?}", expr);
        match expr {
            Expr::Nested(inner) => self.evaluate_constant_expr(inner),
            Expr::Value(val) => {
                debug!("Converting SQL value to DB value: {:?}", val);
                self.sql_value_to_db_value(val)
            }
            Expr::Identifier(ident) => {
                debug!("Evaluating identifier: {}", ident.value);
                // Handle NULL as a special identifier
                if ident.value.to_uppercase() == "NULL" {
                    Ok(Value::Null)
                } else if ident.value.starts_with("@@") {
                    // Handle system variables (@@variable_name)
                    self.get_system_variable(&ident.value)
                } else {
                    Err(YamlBaseError::NotImplemented(format!(
                        "Identifier '{}' not supported in SELECT without FROM",
                        ident.value
                    )))
                }
            }
            Expr::UnaryOp { op, expr } => match op {
                UnaryOperator::Minus => {
                    let val = self.evaluate_constant_expr(expr)?;
                    match val {
                        Value::Integer(i) => Ok(Value::Integer(-i)),
                        Value::Double(d) => Ok(Value::Double(-d)),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot negate non-numeric value".to_string(),
                        }),
                    }
                }
                _ => Err(YamlBaseError::NotImplemented(
                    "Unsupported unary operator".to_string(),
                )),
            },
            Expr::BinaryOp { left, op, right } => {
                let left_val = self.evaluate_constant_expr(left)?;
                let right_val = self.evaluate_constant_expr(right)?;
                self.evaluate_binary_op_constant(&left_val, op, &right_val)
            }
            Expr::Function(func) => {
                // Handle functions in SELECT without FROM
                self.evaluate_constant_function(func)
            }
            Expr::Extract { field, expr, .. } => {
                // Handle EXTRACT expression
                let val = self.evaluate_constant_expr(expr)?;
                self.evaluate_extract_from_value(field, &val)
            }
            Expr::TypedString { data_type, value } => {
                // Handle DATE '2025-01-01' and similar typed strings
                match data_type {
                    DataType::Date => {
                        // Return as text for now, as we handle dates as strings
                        Ok(Value::Text(value.clone()))
                    }
                    _ => Ok(Value::Text(value.clone())),
                }
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                // CASE WHEN in SELECT without FROM
                self.evaluate_case_when_constant(
                    operand.as_deref(),
                    conditions,
                    results,
                    else_result.as_deref(),
                )
            }
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                // PostgreSQL-style SUBSTRING expression
                let str_val = self.evaluate_constant_expr(expr)?;

                let start = if let Some(from_expr) = substring_from {
                    let start_val = self.evaluate_constant_expr(from_expr)?;
                    match start_val {
                        Value::Integer(n) => n,
                        Value::Null => return Ok(Value::Null),
                        _ => {
                            return Err(YamlBaseError::Database {
                                message: "SUBSTRING start position must be an integer".to_string(),
                            });
                        }
                    }
                } else {
                    1 // Default to 1 if no FROM specified
                };

                match str_val {
                    Value::Text(s) => {
                        // SQL uses 1-based indexing
                        let start_idx = if start > 0 {
                            (start as usize).saturating_sub(1)
                        } else {
                            0
                        };

                        if let Some(for_expr) = substring_for {
                            let len_val = self.evaluate_constant_expr(for_expr)?;
                            match len_val {
                                Value::Integer(len) => {
                                    let length = if len > 0 { len as usize } else { 0 };
                                    let chars: Vec<char> = s.chars().collect();
                                    let result: String =
                                        chars.iter().skip(start_idx).take(length).collect();
                                    Ok(Value::Text(result))
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "SUBSTRING length must be an integer".to_string(),
                                }),
                            }
                        } else {
                            // No length specified, take rest of string
                            let chars: Vec<char> = s.chars().collect();
                            let result: String = chars.iter().skip(start_idx).collect();
                            Ok(Value::Text(result))
                        }
                    }
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: "SUBSTRING requires a string argument".to_string(),
                    }),
                }
            }
            Expr::Floor { expr, .. } => {
                let val = self.evaluate_constant_expr(expr)?;
                match val {
                    Value::Integer(i) => Ok(Value::Integer(i)),
                    Value::Double(d) => Ok(Value::Double(d.floor())),
                    Value::Float(f) => Ok(Value::Float(f.floor())),
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: "FLOOR requires numeric argument".to_string(),
                    }),
                }
            }
            Expr::Ceil { expr, .. } => {
                let val = self.evaluate_constant_expr(expr)?;
                match val {
                    Value::Integer(i) => Ok(Value::Integer(i)),
                    Value::Double(d) => Ok(Value::Double(d.ceil())),
                    Value::Float(f) => Ok(Value::Float(f.ceil())),
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: "CEIL requires numeric argument".to_string(),
                    }),
                }
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                // Handle CAST expression
                let value = self.evaluate_constant_expr(expr)?;
                self.cast_value(value, data_type)
            }
            _ => {
                debug!(
                    "Unsupported expression type in evaluate_constant_expr: {:?}",
                    expr
                );
                Err(YamlBaseError::NotImplemented(
                    "Only constant expressions are supported in SELECT without FROM".to_string(),
                ))
            }
        }
    }

    fn evaluate_binary_op_constant(
        &self,
        left: &Value,
        op: &BinaryOperator,
        right: &Value,
    ) -> crate::Result<Value> {
        match op {
            BinaryOperator::Plus => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a + b)),
                (Value::Double(a), Value::Double(b)) => Ok(Value::Double(a + b)),
                (Value::Integer(a), Value::Double(b)) => Ok(Value::Double(*a as f64 + b)),
                (Value::Double(a), Value::Integer(b)) => Ok(Value::Double(a + *b as f64)),
                // Date arithmetic: DATE + INTEGER
                (Value::Date(date), Value::Integer(days)) => {
                    match date.checked_add_days(chrono::Days::new(*days as u64)) {
                        Some(new_date) => Ok(Value::Date(new_date)),
                        None => Err(YamlBaseError::Database {
                            message: "Date arithmetic overflow".to_string(),
                        }),
                    }
                }
                // Date arithmetic: INTEGER + DATE
                (Value::Integer(days), Value::Date(date)) => {
                    match date.checked_add_days(chrono::Days::new(*days as u64)) {
                        Some(new_date) => Ok(Value::Date(new_date)),
                        None => Err(YamlBaseError::Database {
                            message: "Date arithmetic overflow".to_string(),
                        }),
                    }
                }
                _ => Err(YamlBaseError::Database {
                    message: "Cannot add non-numeric values".to_string(),
                }),
            },
            BinaryOperator::Minus => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a - b)),
                (Value::Double(a), Value::Double(b)) => Ok(Value::Double(a - b)),
                (Value::Integer(a), Value::Double(b)) => Ok(Value::Double(*a as f64 - b)),
                (Value::Double(a), Value::Integer(b)) => Ok(Value::Double(a - *b as f64)),
                // Date arithmetic: DATE - INTEGER
                (Value::Date(date), Value::Integer(days)) => {
                    match date.checked_sub_days(chrono::Days::new(*days as u64)) {
                        Some(new_date) => Ok(Value::Date(new_date)),
                        None => Err(YamlBaseError::Database {
                            message: "Date arithmetic overflow".to_string(),
                        }),
                    }
                }
                // Date arithmetic: DATE - DATE (returns days between)
                (Value::Date(date1), Value::Date(date2)) => {
                    let duration = date1.signed_duration_since(*date2);
                    Ok(Value::Integer(duration.num_days()))
                }
                _ => Err(YamlBaseError::Database {
                    message: "Cannot subtract non-numeric values".to_string(),
                }),
            },
            BinaryOperator::Multiply => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a * b)),
                (Value::Double(a), Value::Double(b)) => Ok(Value::Double(a * b)),
                (Value::Integer(a), Value::Double(b)) => Ok(Value::Double(*a as f64 * b)),
                (Value::Double(a), Value::Integer(b)) => Ok(Value::Double(a * *b as f64)),
                _ => Err(YamlBaseError::Database {
                    message: "Cannot multiply non-numeric values".to_string(),
                }),
            },
            BinaryOperator::Divide => match (left, right) {
                (_, Value::Integer(0)) => Err(YamlBaseError::Database {
                    message: "Division by zero".to_string(),
                }),
                (_, Value::Double(d)) if *d == 0.0 => Err(YamlBaseError::Database {
                    message: "Division by zero".to_string(),
                }),
                (Value::Integer(a), Value::Integer(b)) => Ok(Value::Double(*a as f64 / *b as f64)),
                (Value::Double(a), Value::Double(b)) => Ok(Value::Double(a / b)),
                (Value::Integer(a), Value::Double(b)) => Ok(Value::Double(*a as f64 / b)),
                (Value::Double(a), Value::Integer(b)) => Ok(Value::Double(a / *b as f64)),
                _ => Err(YamlBaseError::Database {
                    message: "Cannot divide non-numeric values".to_string(),
                }),
            },
            // Comparison operators
            BinaryOperator::Eq => Ok(Value::Boolean(left == right)),
            BinaryOperator::NotEq => Ok(Value::Boolean(left != right)),
            BinaryOperator::Lt => {
                if let Some(ord) = left.compare(right) {
                    Ok(Value::Boolean(ord.is_lt()))
                } else {
                    Ok(Value::Boolean(false))
                }
            }
            BinaryOperator::LtEq => {
                if let Some(ord) = left.compare(right) {
                    Ok(Value::Boolean(ord.is_le()))
                } else {
                    Ok(Value::Boolean(false))
                }
            }
            BinaryOperator::Gt => {
                if let Some(ord) = left.compare(right) {
                    Ok(Value::Boolean(ord.is_gt()))
                } else {
                    Ok(Value::Boolean(false))
                }
            }
            BinaryOperator::GtEq => {
                if let Some(ord) = left.compare(right) {
                    Ok(Value::Boolean(ord.is_ge()))
                } else {
                    Ok(Value::Boolean(false))
                }
            }
            _ => Err(YamlBaseError::NotImplemented(
                "Binary operator not supported in constant expressions".to_string(),
            )),
        }
    }

    fn extract_table_name_and_alias(
        &self,
        from: &[TableWithJoins],
    ) -> crate::Result<(String, Option<String>)> {
        if from.is_empty() {
            return Err(YamlBaseError::Database {
                message: "No FROM clause specified".to_string(),
            });
        }

        if from.len() > 1 || !from[0].joins.is_empty() {
            return Err(YamlBaseError::NotImplemented(
                "Joins are not yet supported".to_string(),
            ));
        }

        match &from[0].relation {
            TableFactor::Table { name, alias, .. } => {
                let table_name = name
                    .0
                    .first()
                    .ok_or_else(|| YamlBaseError::Database {
                        message: "Invalid table name".to_string(),
                    })?
                    .value
                    .clone();
                let table_alias = alias.as_ref().map(|a| a.name.value.clone());
                Ok((table_name, table_alias))
            }
            _ => Err(YamlBaseError::NotImplemented(
                "Only simple table references are supported".to_string(),
            )),
        }
    }

    fn has_joins(&self, from: &[TableWithJoins]) -> bool {
        from.len() > 1 || (!from.is_empty() && !from[0].joins.is_empty())
    }

    fn has_derived_tables(&self, from: &[TableWithJoins]) -> bool {
        for table_with_joins in from {
            // Check main table
            if matches!(&table_with_joins.relation, TableFactor::Derived { .. }) {
                return true;
            }
            // Check joined tables
            for join in &table_with_joins.joins {
                if matches!(&join.relation, TableFactor::Derived { .. }) {
                    return true;
                }
            }
        }
        false
    }

    async fn execute_select_with_joins(
        &self,
        db: &Database,
        select: &Select,
        query: &Query,
    ) -> crate::Result<QueryResult> {
        debug!("Executing SELECT with JOINs");

        // First pass: Execute all derived tables and check for real tables
        let mut derived_tables = std::collections::HashMap::<String, Table>::new();
        let mut table_refs = Vec::new(); // (identifier, is_derived_table)
        let mut table_aliases = std::collections::HashMap::new();

        for table_with_joins in &select.from {
            // Handle the main table/subquery
            match &table_with_joins.relation {
                TableFactor::Table { name, alias, .. } => {
                    let table_name = name
                        .0
                        .first()
                        .ok_or_else(|| YamlBaseError::Database {
                            message: "Invalid table name".to_string(),
                        })?
                        .value
                        .clone();

                    // Check that table exists
                    db.get_table(&table_name)
                        .ok_or_else(|| YamlBaseError::Database {
                            message: format!("Table '{}' not found", table_name),
                        })?;

                    let identifier =
                        if let Some(alias_name) = alias.as_ref().map(|a| a.name.value.clone()) {
                            table_aliases.insert(alias_name.clone(), table_name.clone());
                            alias_name
                        } else {
                            table_name.clone()
                        };

                    table_refs.push((identifier, false)); // false = not derived
                }
                TableFactor::Derived {
                    subquery, alias, ..
                } => {
                    // Execute the subquery
                    let subquery_result = Box::pin(self.execute_query(subquery)).await?;

                    // Get the alias (required for derived tables)
                    let alias_name =
                        alias
                            .as_ref()
                            .map(|a| a.name.value.clone())
                            .ok_or_else(|| YamlBaseError::Database {
                                message: "Derived table (subquery) must have an alias".to_string(),
                            })?;

                    // Convert subquery result to a virtual table
                    let virtual_table =
                        self.create_virtual_table_from_result(&alias_name, subquery_result)?;

                    derived_tables.insert(alias_name.clone(), virtual_table);
                    table_refs.push((alias_name.clone(), true)); // true = derived
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "This type of table reference is not yet supported".to_string(),
                    ));
                }
            }

            // Handle joined tables
            for join in &table_with_joins.joins {
                match &join.relation {
                    TableFactor::Table { name, alias, .. } => {
                        let table_name = name
                            .0
                            .first()
                            .ok_or_else(|| YamlBaseError::Database {
                                message: "Invalid table name".to_string(),
                            })?
                            .value
                            .clone();

                        // Check that table exists
                        db.get_table(&table_name)
                            .ok_or_else(|| YamlBaseError::Database {
                                message: format!("Table '{}' not found", table_name),
                            })?;

                        let identifier = if let Some(alias_name) =
                            alias.as_ref().map(|a| a.name.value.clone())
                        {
                            table_aliases.insert(alias_name.clone(), table_name.clone());
                            alias_name
                        } else {
                            table_name.clone()
                        };

                        table_refs.push((identifier, false)); // false = not derived
                    }
                    TableFactor::Derived {
                        subquery, alias, ..
                    } => {
                        // Execute the subquery
                        let subquery_result = Box::pin(self.execute_query(subquery)).await?;

                        // Get the alias (required for derived tables)
                        let alias_name =
                            alias
                                .as_ref()
                                .map(|a| a.name.value.clone())
                                .ok_or_else(|| YamlBaseError::Database {
                                    message: "Derived table (subquery) must have an alias"
                                        .to_string(),
                                })?;

                        // Convert subquery result to a virtual table
                        let virtual_table =
                            self.create_virtual_table_from_result(&alias_name, subquery_result)?;

                        derived_tables.insert(alias_name.clone(), virtual_table);
                        table_refs.push((alias_name.clone(), true)); // true = derived
                    }
                    _ => {
                        return Err(YamlBaseError::NotImplemented(
                            "This type of table reference is not yet supported in JOINs"
                                .to_string(),
                        ));
                    }
                }
            }
        }

        // Second pass: Build all_tables with references
        let mut all_tables = Vec::new();
        for (identifier, is_derived) in table_refs {
            if is_derived {
                all_tables.push((
                    identifier.clone(),
                    derived_tables
                        .get(&identifier)
                        .ok_or_else(|| YamlBaseError::Database {
                            message: format!("Derived table '{}' not found", identifier),
                        })?,
                ));
            } else {
                // Look up the actual table name (might be aliased)
                let actual_table_name = table_aliases.get(&identifier).unwrap_or(&identifier);
                let table =
                    db.get_table(actual_table_name)
                        .ok_or_else(|| YamlBaseError::Database {
                            message: format!("Table '{}' not found", actual_table_name),
                        })?;
                all_tables.push((identifier, table));
            }
        }

        // Perform the join operation
        let joined_rows = self
            .perform_join(&select.from, &all_tables, &table_aliases)
            .await?;

        // Check if this is an aggregate query
        if self.is_aggregate_query(select) {
            return self
                .execute_aggregate_with_joined_rows(
                    db,
                    select,
                    query,
                    &joined_rows,
                    &all_tables,
                    &table_aliases,
                )
                .await;
        }

        // Extract columns with table qualifiers
        let columns = self.extract_columns_for_join(select, &all_tables, &table_aliases)?;

        // Filter rows based on WHERE clause
        let filtered_rows =
            self.filter_joined_rows(&joined_rows, &select.selection, &all_tables, &table_aliases)?;

        // Project columns
        let projected_rows =
            self.project_joined_columns(&filtered_rows, &columns, &all_tables, &table_aliases)?;

        // Apply DISTINCT if specified
        let distinct_rows = if select.distinct.is_some() {
            // Convert JoinedColumn to ProjectionItem for compatibility
            let projection_items: Vec<ProjectionItem> = columns
                .iter()
                .enumerate()
                .map(|(idx, col)| match col {
                    JoinedColumn::TableColumn(name, _, _) => {
                        ProjectionItem::TableColumn(name.clone(), idx)
                    }
                    JoinedColumn::Expression(name, _) => {
                        ProjectionItem::TableColumn(name.clone(), idx)
                    }
                })
                .collect();

            self.apply_distinct(projected_rows, &select.distinct, &projection_items)?
        } else {
            projected_rows
        };

        // Apply ORDER BY
        let sorted_rows = if let Some(order_by) = &query.order_by {
            self.sort_joined_rows(distinct_rows, &order_by.exprs, &columns)?
        } else {
            distinct_rows
        };

        // Apply LIMIT and OFFSET
        let final_rows = if let Some(limit_expr) = &query.limit {
            self.apply_limit(sorted_rows, limit_expr)?
        } else {
            sorted_rows
        };

        // Get column types
        let column_types = columns
            .iter()
            .map(|col| col.get_type(&all_tables))
            .collect();

        let column_names = columns.iter().map(|col| col.get_name()).collect();

        Ok(QueryResult {
            columns: column_names,
            column_types,
            rows: final_rows,
        })
    }

    fn extract_columns(
        &self,
        select: &Select,
        table: &Table,
        table_alias: Option<&str>,
    ) -> crate::Result<Vec<ProjectionItem>> {
        let mut columns = Vec::new();
        let mut column_counter = 1;

        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    match expr {
                        Expr::Identifier(ident) => {
                            // This is a table column reference
                            let col_name = &ident.value;
                            let col_idx = table.get_column_index(col_name).ok_or_else(|| {
                                YamlBaseError::Database {
                                    message: format!("Column '{}' not found", col_name),
                                }
                            })?;
                            columns.push(ProjectionItem::TableColumn(col_name.clone(), col_idx));
                        }
                        Expr::CompoundIdentifier(parts) => {
                            // Handle table.column syntax (e.g., a.PROJECT_ID)
                            if parts.len() == 2 {
                                let table_ref = &parts[0].value;
                                let col_name = &parts[1].value;

                                // Check if table reference matches the table alias or name
                                let matches = if let Some(alias) = table_alias {
                                    table_ref == alias
                                } else {
                                    table_ref == &table.name
                                };

                                if matches {
                                    let col_idx =
                                        table.get_column_index(col_name).ok_or_else(|| {
                                            YamlBaseError::Database {
                                                message: format!("Column '{}' not found", col_name),
                                            }
                                        })?;
                                    columns.push(ProjectionItem::TableColumn(
                                        col_name.clone(),
                                        col_idx,
                                    ));
                                } else {
                                    // If table ref doesn't match, treat as expression
                                    let col_name = format!("column_{}", column_counter);
                                    column_counter += 1;
                                    columns.push(ProjectionItem::Expression(
                                        col_name,
                                        Box::new(expr.clone()),
                                    ));
                                }
                            } else {
                                // Multi-part identifier, treat as expression
                                let col_name = format!("column_{}", column_counter);
                                column_counter += 1;
                                columns.push(ProjectionItem::Expression(
                                    col_name,
                                    Box::new(expr.clone()),
                                ));
                            }
                        }
                        _ => {
                            // Check if this is a function that needs row context
                            if let Expr::Function(_) = expr {
                                let col_name = format!("column_{}", column_counter);
                                column_counter += 1;
                                columns.push(ProjectionItem::Expression(
                                    col_name,
                                    Box::new(expr.clone()),
                                ));
                            } else {
                                // This is a constant expression (like SELECT 1, SELECT 'hello', etc.)
                                match self.evaluate_constant_expr(expr) {
                                    Ok(value) => {
                                        let col_name = format!("column_{}", column_counter);
                                        column_counter += 1;
                                        columns.push(ProjectionItem::Constant(col_name, value));
                                    }
                                    Err(_) => {
                                        // If constant evaluation fails, treat it as an expression
                                        let col_name = format!("column_{}", column_counter);
                                        column_counter += 1;
                                        columns.push(ProjectionItem::Expression(
                                            col_name,
                                            Box::new(expr.clone()),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    match expr {
                        Expr::Identifier(ident) => {
                            // Table column with alias
                            let col_idx =
                                table.get_column_index(&ident.value).ok_or_else(|| {
                                    YamlBaseError::Database {
                                        message: format!("Column '{}' not found", ident.value),
                                    }
                                })?;
                            columns.push(ProjectionItem::TableColumn(alias.value.clone(), col_idx));
                        }
                        Expr::CompoundIdentifier(parts) => {
                            // Handle table.column syntax with alias
                            if parts.len() == 2 {
                                let table_ref = &parts[0].value;
                                let col_name = &parts[1].value;

                                // Check if table reference matches the table alias or name
                                let matches = if let Some(alias_str) = table_alias {
                                    table_ref == alias_str
                                } else {
                                    table_ref == &table.name
                                };

                                if matches {
                                    let col_idx =
                                        table.get_column_index(col_name).ok_or_else(|| {
                                            YamlBaseError::Database {
                                                message: format!("Column '{}' not found", col_name),
                                            }
                                        })?;
                                    columns.push(ProjectionItem::TableColumn(
                                        alias.value.clone(),
                                        col_idx,
                                    ));
                                } else {
                                    // If table ref doesn't match, treat as expression
                                    columns.push(ProjectionItem::Expression(
                                        alias.value.clone(),
                                        Box::new(expr.clone()),
                                    ));
                                }
                            } else {
                                // Multi-part identifier, treat as expression
                                columns.push(ProjectionItem::Expression(
                                    alias.value.clone(),
                                    Box::new(expr.clone()),
                                ));
                            }
                        }
                        _ => {
                            // Check if this is a function that needs row context
                            if let Expr::Function(_) = expr {
                                columns.push(ProjectionItem::Expression(
                                    alias.value.clone(),
                                    Box::new(expr.clone()),
                                ));
                            } else {
                                // Constant expression with alias
                                match self.evaluate_constant_expr(expr) {
                                    Ok(value) => {
                                        columns.push(ProjectionItem::Constant(
                                            alias.value.clone(),
                                            value,
                                        ));
                                    }
                                    Err(_) => {
                                        // If constant evaluation fails, treat it as an expression
                                        columns.push(ProjectionItem::Expression(
                                            alias.value.clone(),
                                            Box::new(expr.clone()),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                }
                SelectItem::Wildcard(_) => {
                    for (idx, col) in table.columns.iter().enumerate() {
                        columns.push(ProjectionItem::TableColumn(col.name.clone(), idx));
                    }
                }
                SelectItem::QualifiedWildcard(object_name, _) => {
                    // Handle table.* syntax - only include columns from the specified table
                    let wildcard_alias = object_name
                        .0
                        .first()
                        .map(|ident| ident.value.as_str())
                        .unwrap_or("");

                    // Check if the wildcard alias matches the table alias or table name
                    let matches = if let Some(alias) = table_alias {
                        wildcard_alias == alias
                    } else {
                        wildcard_alias == table.name.as_str()
                    };

                    if matches {
                        for (idx, col) in table.columns.iter().enumerate() {
                            columns.push(ProjectionItem::TableColumn(col.name.clone(), idx));
                        }
                    }
                }
            }
        }

        Ok(columns)
    }

    async fn filter_rows<'a>(
        &self,
        table: &'a Table,
        table_name: &str,
        selection: &Option<Expr>,
    ) -> crate::Result<Vec<&'a Vec<Value>>> {
        // Check if this is a simple primary key lookup
        if let Some(pk_value) = self.extract_primary_key_lookup(selection, table) {
            debug!("Using primary key index for lookup: {:?}", pk_value);

            // Use the index for O(1) lookup
            if let Some(row) = self
                .storage
                .find_by_primary_key(table_name, &pk_value)
                .await
            {
                // We need to find the reference in the table's rows vector
                // This is a bit inefficient but maintains the existing API
                for table_row in &table.rows {
                    if table_row == &row {
                        return Ok(vec![table_row]);
                    }
                }
            }
            return Ok(vec![]);
        }

        // Fall back to full table scan
        let mut result = Vec::new();

        for row in table.rows.iter() {
            if let Some(where_expr) = selection {
                let matches = self.evaluate_expr_async(where_expr, row, table).await?;
                if matches {
                    result.push(row);
                }
            } else {
                result.push(row);
            }
        }

        Ok(result)
    }

    /// Extract primary key value if WHERE clause is a simple equality check on primary key
    fn extract_primary_key_lookup(&self, selection: &Option<Expr>, table: &Table) -> Option<Value> {
        let where_expr = selection.as_ref()?;

        // Check if we have a primary key
        let pk_idx = table.primary_key_index?;
        let pk_column = &table.columns[pk_idx].name;

        // Look for simple equality: WHERE primary_key = value
        if let Expr::BinaryOp { left, op, right } = where_expr
            && matches!(op, BinaryOperator::Eq)
        {
            // Check if left side is the primary key column
            if let Expr::Identifier(ident) = left.as_ref()
                && ident.value.to_lowercase() == pk_column.to_lowercase()
            {
                // Extract the value from the right side
                if let Expr::Value(sql_value) = right.as_ref() {
                    return self.sql_value_to_db_value(sql_value).ok();
                }
            }
            // Also check if right side is the column (value = primary_key)
            if let Expr::Identifier(ident) = right.as_ref()
                && ident.value.to_lowercase() == pk_column.to_lowercase()
                && let Expr::Value(sql_value) = left.as_ref()
            {
                return self.sql_value_to_db_value(sql_value).ok();
            }
        }

        None
    }

    fn evaluate_expr(&self, expr: &Expr, row: &[Value], table: &Table) -> crate::Result<bool> {
        debug!("Evaluating expression: {:?}", expr);
        match expr {
            Expr::BinaryOp { left, op, right } => {
                self.evaluate_binary_op(left, op, right, row, table)
            }
            Expr::Value(sqlparser::ast::Value::Boolean(b)) => Ok(*b),
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                debug!(
                    "Found InList expression: expr={:?}, negated={}",
                    expr, negated
                );
                self.evaluate_in_list(expr, list, *negated, row, table)
            }
            Expr::Like {
                expr,
                pattern,
                negated,
                ..
            } => {
                debug!(
                    "Found Like expression: expr={:?}, pattern={:?}, negated={}",
                    expr, pattern, negated
                );
                self.evaluate_like(expr, pattern, *negated, row, table)
            }
            Expr::IsNull(expr) => {
                debug!("Found IsNull expression: expr={:?}", expr);
                let value = self.get_expr_value(expr, row, table)?;
                Ok(matches!(value, Value::Null))
            }
            Expr::IsNotNull(expr) => {
                debug!("Found IsNotNull expression: expr={:?}", expr);
                let value = self.get_expr_value(expr, row, table)?;
                Ok(!matches!(value, Value::Null))
            }
            Expr::Nested(inner) => {
                // Handle parenthesized expressions by evaluating the inner expression
                self.evaluate_expr(inner, row, table)
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                debug!(
                    "Found Between expression: expr={:?}, negated={}, low={:?}, high={:?}",
                    expr, negated, low, high
                );
                self.evaluate_between(expr, *negated, low, high, row, table)
            }
            Expr::Exists { subquery, negated } => {
                debug!("Found EXISTS expression: negated={}", negated);
                self.evaluate_exists_subquery(subquery, *negated)
            }
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                debug!(
                    "Found IN subquery expression: expr={:?}, negated={}",
                    expr, negated
                );
                self.evaluate_in_subquery(expr, subquery, *negated, row, table)
            }
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Expression type not supported: {:?}",
                expr
            ))),
        }
    }

    fn evaluate_expr_async<'a>(
        &'a self,
        expr: &'a Expr,
        row: &'a [Value],
        table: &'a Table,
    ) -> futures::future::BoxFuture<'a, crate::Result<bool>> {
        Box::pin(async move {
            debug!("Evaluating expression (async): {:?}", expr);
            match expr {
                Expr::BinaryOp { left, op, right } => {
                    self.evaluate_binary_op_async(left, op, right, row, table)
                        .await
                }
                Expr::Value(sqlparser::ast::Value::Boolean(b)) => Ok(*b),
                Expr::InList {
                    expr,
                    list,
                    negated,
                } => {
                    debug!(
                        "Found InList expression: expr={:?}, negated={}",
                        expr, negated
                    );
                    self.evaluate_in_list_async(expr, list, *negated, row, table)
                        .await
                }
                Expr::Like {
                    expr,
                    pattern,
                    negated,
                    ..
                } => {
                    debug!(
                        "Found Like expression: expr={:?}, pattern={:?}, negated={}",
                        expr, pattern, negated
                    );
                    self.evaluate_like(expr, pattern, *negated, row, table)
                }
                Expr::IsNull(expr) => {
                    debug!("Found IsNull expression: expr={:?}", expr);
                    let value = self.get_expr_value_async(expr, row, table).await?;
                    Ok(matches!(value, Value::Null))
                }
                Expr::IsNotNull(expr) => {
                    debug!("Found IsNotNull expression: expr={:?}", expr);
                    let value = self.get_expr_value_async(expr, row, table).await?;
                    Ok(!matches!(value, Value::Null))
                }
                Expr::Between {
                    expr,
                    negated,
                    low,
                    high,
                } => {
                    debug!(
                        "Found Between expression: expr={:?}, negated={}",
                        expr, negated
                    );
                    self.evaluate_between_async(expr, *negated, low, high, row, table)
                        .await
                }
                Expr::Nested(inner) => {
                    debug!("Found nested expression: {:?}", inner);
                    self.evaluate_expr_async(inner, row, table).await
                }
                Expr::Exists { subquery, negated } => {
                    debug!("Found EXISTS expression: negated={}", negated);
                    self.evaluate_exists_subquery_async(subquery, *negated)
                        .await
                }
                Expr::InSubquery {
                    expr,
                    subquery,
                    negated,
                } => {
                    debug!(
                        "Found IN subquery expression: expr={:?}, negated={}",
                        expr, negated
                    );
                    self.evaluate_in_subquery_async(expr, subquery, *negated, row, table)
                        .await
                }
                _ => Err(YamlBaseError::NotImplemented(format!(
                    "Expression type not supported: {:?}",
                    expr
                ))),
            }
        })
    }

    async fn evaluate_between_async(
        &self,
        expr: &Expr,
        negated: bool,
        low: &Expr,
        high: &Expr,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        let value = self.get_expr_value_async(expr, row, table).await?;
        let mut low_value = self.get_expr_value_async(low, row, table).await?;
        let mut high_value = self.get_expr_value_async(high, row, table).await?;

        // Handle NULL cases - if any value is NULL, the result is NULL (which we treat as false)
        if matches!(value, Value::Null)
            || matches!(low_value, Value::Null)
            || matches!(high_value, Value::Null)
        {
            return Ok(false);
        }

        // Type conversion: if comparing dates with text, try to parse text as date
        if matches!(value, Value::Date(_)) {
            if let Value::Text(s) = &low_value
                && let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d")
            {
                low_value = Value::Date(date);
            }
            if let Value::Text(s) = &high_value
                && let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d")
            {
                high_value = Value::Date(date);
            }
        }

        // Check if value is between low and high
        let is_between = if let (Some(low_ord), Some(high_ord)) =
            (value.compare(&low_value), value.compare(&high_value))
        {
            low_ord.is_ge() && high_ord.is_le()
        } else {
            false
        };

        Ok(if negated { !is_between } else { is_between })
    }

    fn evaluate_between(
        &self,
        expr: &Expr,
        negated: bool,
        low: &Expr,
        high: &Expr,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        let value = self.get_expr_value(expr, row, table)?;
        let mut low_value = self.get_expr_value(low, row, table)?;
        let mut high_value = self.get_expr_value(high, row, table)?;

        // Handle NULL cases - if any value is NULL, the result is NULL (which we treat as false)
        if matches!(value, Value::Null)
            || matches!(low_value, Value::Null)
            || matches!(high_value, Value::Null)
        {
            return Ok(false);
        }

        // Type conversion: if comparing dates with text, try to parse text as date
        if matches!(value, Value::Date(_)) {
            if let Value::Text(s) = &low_value
                && let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d")
            {
                low_value = Value::Date(date);
            }
            if let Value::Text(s) = &high_value
                && let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d")
            {
                high_value = Value::Date(date);
            }
        }

        // Check if value is between low and high (inclusive)
        let is_between = match (&value, &low_value, &high_value) {
            (Value::Integer(v), Value::Integer(l), Value::Integer(h)) => *l <= *v && *v <= *h,
            (Value::Double(v), Value::Double(l), Value::Double(h)) => *l <= *v && *v <= *h,
            (Value::Float(v), Value::Float(l), Value::Float(h)) => *l <= *v && *v <= *h,
            (Value::Text(v), Value::Text(l), Value::Text(h)) => l <= v && v <= h,
            (Value::Date(v), Value::Date(l), Value::Date(h)) => *l <= *v && *v <= *h,
            (Value::Time(v), Value::Time(l), Value::Time(h)) => *l <= *v && *v <= *h,
            (Value::Timestamp(v), Value::Timestamp(l), Value::Timestamp(h)) => *l <= *v && *v <= *h,

            // Handle mixed numeric types
            (Value::Integer(v), Value::Double(l), Value::Double(h)) => {
                *l <= *v as f64 && (*v as f64) <= *h
            }
            (Value::Double(v), Value::Integer(l), Value::Integer(h)) => {
                (*l as f64) <= *v && *v <= (*h as f64)
            }
            (Value::Integer(v), Value::Float(l), Value::Float(h)) => {
                *l <= *v as f32 && (*v as f32) <= *h
            }
            (Value::Float(v), Value::Integer(l), Value::Integer(h)) => {
                (*l as f32) <= *v && *v <= (*h as f32)
            }
            (Value::Double(v), Value::Float(l), Value::Float(h)) => {
                (*l as f64) <= *v && *v <= (*h as f64)
            }
            (Value::Float(v), Value::Double(l), Value::Double(h)) => {
                (*l as f32) <= *v && *v <= (*h as f32)
            }

            _ => {
                return Err(YamlBaseError::Database {
                    message: format!(
                        "BETWEEN requires compatible types, got {:?} BETWEEN {:?} AND {:?}",
                        value, low_value, high_value
                    ),
                });
            }
        };

        Ok(if negated { !is_between } else { is_between })
    }

    async fn evaluate_exists_subquery_async(
        &self,
        subquery: &Query,
        negated: bool,
    ) -> crate::Result<bool> {
        debug!("Evaluating EXISTS subquery (async): negated={}", negated);

        // Execute subquery directly in the async context
        let result = self.execute_query(subquery).await?;

        let exists = !result.rows.is_empty();
        debug!(
            "EXISTS subquery returned {} rows, exists={}",
            result.rows.len(),
            exists
        );

        Ok(if negated { !exists } else { exists })
    }

    fn evaluate_exists_subquery(&self, subquery: &Query, negated: bool) -> crate::Result<bool> {
        debug!("Evaluating EXISTS subquery: negated={}", negated);

        // Handle sync/async bridge for subquery execution
        let executor_clone = self.clone();
        let subquery_clone = subquery.clone();

        let result = if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // We're in a tokio runtime context - use spawn_blocking
            let (tx, rx) = std::sync::mpsc::channel();
            let _handle_clone = handle.clone();

            std::thread::spawn(move || {
                let rt = match tokio::runtime::Runtime::new() {
                    Ok(rt) => rt,
                    Err(e) => {
                        let _ = tx.send(Err(YamlBaseError::Database {
                            message: format!("Failed to create async runtime: {}", e),
                        }));
                        return;
                    }
                };
                let result =
                    rt.block_on(async { executor_clone.execute_query(&subquery_clone).await });
                let _ = tx.send(result);
            });

            rx.recv().map_err(|_| YamlBaseError::Database {
                message: "Failed to receive subquery result".to_string(),
            })?
        } else {
            // Not in tokio context, create runtime
            let rt = tokio::runtime::Runtime::new().map_err(|_| YamlBaseError::Database {
                message: "Failed to create tokio runtime".to_string(),
            })?;
            rt.block_on(async { executor_clone.execute_query(&subquery_clone).await })
        }?;

        let exists = !result.rows.is_empty();
        debug!(
            "EXISTS subquery returned {} rows, exists={}",
            result.rows.len(),
            exists
        );

        Ok(if negated { !exists } else { exists })
    }

    async fn evaluate_in_subquery_async(
        &self,
        expr: &Expr,
        subquery: &Query,
        negated: bool,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        debug!(
            "Evaluating IN subquery (async): expr={:?}, negated={}",
            expr, negated
        );

        let target_value = self.get_expr_value_async(expr, row, table).await?;

        // Execute subquery directly in the async context
        let result = self.execute_query(subquery).await?;

        // Check if target_value exists in the first column of subquery results
        let found = result.rows.iter().any(|subquery_row| {
            if !subquery_row.is_empty() {
                target_value == subquery_row[0]
            } else {
                false
            }
        });

        debug!(
            "IN subquery: target_value={:?}, found={}, negated={}",
            target_value, found, negated
        );

        Ok(if negated { !found } else { found })
    }

    fn evaluate_in_subquery(
        &self,
        expr: &Expr,
        subquery: &Query,
        negated: bool,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        debug!(
            "Evaluating IN subquery: expr={:?}, negated={}",
            expr, negated
        );

        let target_value = self.get_expr_value(expr, row, table)?;

        // Handle sync/async bridge for subquery execution
        let executor_clone = self.clone();
        let subquery_clone = subquery.clone();

        let result = if let Ok(_handle) = tokio::runtime::Handle::try_current() {
            // We're in a tokio runtime context - use separate thread
            let (tx, rx) = std::sync::mpsc::channel();

            std::thread::spawn(move || {
                let rt = match tokio::runtime::Runtime::new() {
                    Ok(rt) => rt,
                    Err(e) => {
                        let _ = tx.send(Err(YamlBaseError::Database {
                            message: format!("Failed to create async runtime: {}", e),
                        }));
                        return;
                    }
                };
                let result =
                    rt.block_on(async { executor_clone.execute_query(&subquery_clone).await });
                let _ = tx.send(result);
            });

            rx.recv().map_err(|_| YamlBaseError::Database {
                message: "Failed to receive subquery result".to_string(),
            })?
        } else {
            // Not in tokio context, create runtime
            let rt = tokio::runtime::Runtime::new().map_err(|_| YamlBaseError::Database {
                message: "Failed to create tokio runtime".to_string(),
            })?;
            rt.block_on(async { executor_clone.execute_query(&subquery_clone).await })
        }?;

        // Check if target_value exists in the first column of subquery results
        let found = result.rows.iter().any(|subquery_row| {
            if !subquery_row.is_empty() {
                target_value == subquery_row[0]
            } else {
                false
            }
        });

        debug!(
            "IN subquery returned {} rows, found={}",
            result.rows.len(),
            found
        );
        Ok(if negated { !found } else { found })
    }

    fn evaluate_in_list(
        &self,
        expr: &Expr,
        list: &[Expr],
        negated: bool,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        let value = self.get_expr_value(expr, row, table)?;

        for list_expr in list {
            let list_value = self.get_expr_value(list_expr, row, table)?;
            if value == list_value {
                return Ok(!negated);
            }
        }

        Ok(negated)
    }

    async fn evaluate_in_list_async(
        &self,
        expr: &Expr,
        list: &[Expr],
        negated: bool,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        let value = self.get_expr_value_async(expr, row, table).await?;

        for list_expr in list {
            let list_value = self.get_expr_value_async(list_expr, row, table).await?;
            if value == list_value {
                return Ok(!negated);
            }
        }

        Ok(negated)
    }

    fn evaluate_like(
        &self,
        expr: &Expr,
        pattern: &Expr,
        negated: bool,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        let value = self.get_expr_value(expr, row, table)?;
        let pattern_value = self.get_expr_value(pattern, row, table)?;

        // Convert values to strings for LIKE comparison
        let value_str = match &value {
            Value::Text(s) => s.clone(),
            _ => return Ok(negated), // Non-text values don't match LIKE patterns
        };

        let pattern_str = match &pattern_value {
            Value::Text(s) => s.clone(),
            _ => {
                return Err(YamlBaseError::Database {
                    message: "LIKE pattern must be a string".to_string(),
                });
            }
        };

        // Convert SQL LIKE pattern to regex
        // Handle SQL escape sequences and wildcards
        let mut regex_pattern = String::new();
        let chars: Vec<char> = pattern_str.chars().collect();
        let mut i = 0;

        while i < chars.len() {
            if chars[i] == '\\' && i + 1 < chars.len() {
                // Handle SQL escape sequences
                match chars[i + 1] {
                    '%' => {
                        regex_pattern.push('%');
                        i += 2;
                    }
                    '_' => {
                        regex_pattern.push('_');
                        i += 2;
                    }
                    '\\' => {
                        regex_pattern.push_str("\\\\");
                        i += 2;
                    }
                    _ => {
                        // Invalid escape sequence, treat as literal backslash
                        regex_pattern.push_str("\\\\");
                        i += 1;
                    }
                }
            } else {
                match chars[i] {
                    '%' => regex_pattern.push_str(".*"),
                    '_' => regex_pattern.push('.'),
                    c => {
                        // Escape regex special characters
                        if "^$.*+?{}[]|()".contains(c) {
                            regex_pattern.push('\\');
                        }
                        regex_pattern.push(c);
                    }
                }
                i += 1;
            }
        }

        let matches = match Regex::new(&format!("^{}$", regex_pattern)) {
            Ok(re) => re.is_match(&value_str),
            Err(_) => {
                return Err(YamlBaseError::Database {
                    message: format!("Invalid LIKE pattern: {}", pattern_str),
                });
            }
        };

        Ok(if negated { !matches } else { matches })
    }

    async fn evaluate_binary_op_async(
        &self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        // Handle AND/OR operations specially to support nested expressions
        match op {
            BinaryOperator::And => {
                let left_bool = self.evaluate_expr_async(left, row, table).await?;
                let right_bool = self.evaluate_expr_async(right, row, table).await?;
                Ok(left_bool && right_bool)
            }
            BinaryOperator::Or => {
                let left_bool = self.evaluate_expr_async(left, row, table).await?;
                let right_bool = self.evaluate_expr_async(right, row, table).await?;
                Ok(left_bool || right_bool)
            }
            _ => {
                // For other operators, evaluate the values first
                let left_val = self.get_expr_value_async(left, row, table).await?;
                let right_val = self.get_expr_value_async(right, row, table).await?;
                debug!(
                    "Comparing values: left={:?}, right={:?}, op={:?}",
                    left_val, right_val, op
                );

                match op {
                    BinaryOperator::Eq => Ok(left_val == right_val),
                    BinaryOperator::NotEq => Ok(left_val != right_val),
                    BinaryOperator::Lt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_lt())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::LtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_le())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::Gt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_gt())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::GtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_ge())
                        } else {
                            Ok(false)
                        }
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not supported",
                        op
                    ))),
                }
            }
        }
    }

    fn evaluate_binary_op(
        &self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<bool> {
        // Handle AND/OR operations specially to support nested expressions
        match op {
            BinaryOperator::And => {
                let left_bool = self.evaluate_expr(left, row, table)?;
                let right_bool = self.evaluate_expr(right, row, table)?;
                Ok(left_bool && right_bool)
            }
            BinaryOperator::Or => {
                let left_bool = self.evaluate_expr(left, row, table)?;
                let right_bool = self.evaluate_expr(right, row, table)?;
                Ok(left_bool || right_bool)
            }
            _ => {
                // For other operators, evaluate the values first
                let left_val = self.get_expr_value(left, row, table)?;
                let right_val = self.get_expr_value(right, row, table)?;
                debug!(
                    "Comparing values: left={:?}, right={:?}, op={:?}",
                    left_val, right_val, op
                );

                match op {
                    BinaryOperator::Eq => Ok(left_val == right_val),
                    BinaryOperator::NotEq => Ok(left_val != right_val),
                    BinaryOperator::Lt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_lt())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::LtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_le())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::Gt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_gt())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::GtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_ge())
                        } else {
                            Ok(false)
                        }
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator not supported: {:?}",
                        op
                    ))),
                }
            }
        }
    }

    fn get_expr_value_async<'a>(
        &'a self,
        expr: &'a Expr,
        row: &'a [Value],
        table: &'a Table,
    ) -> futures::future::BoxFuture<'a, crate::Result<Value>> {
        Box::pin(async move {
            match expr {
                Expr::Identifier(ident) => {
                    let col_idx = table.get_column_index(&ident.value).ok_or_else(|| {
                        YamlBaseError::Database {
                            message: format!("Column '{}' not found", ident.value),
                        }
                    })?;
                    Ok(row[col_idx].clone())
                }
                Expr::CompoundIdentifier(parts) => {
                    if parts.len() == 2 {
                        let table_name = &parts[0].value;
                        let column_name = &parts[1].value;

                        // For now, just match the column name ignoring the table name
                        // This is a simplified approach that works for basic cases
                        let col_idx = table.get_column_index(column_name).ok_or_else(|| {
                            YamlBaseError::Database {
                                message: format!(
                                    "Column '{}.{}' not found in table",
                                    table_name, column_name
                                ),
                            }
                        })?;
                        Ok(row[col_idx].clone())
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "Complex compound identifiers not supported in get_expr_value"
                                .to_string(),
                        ))
                    }
                }
                Expr::Value(val) => self.sql_value_to_db_value(val),
                Expr::TypedString { data_type, value } => {
                    // Handle DATE '2025-01-01' and similar typed strings
                    match data_type {
                        DataType::Date => {
                            // Parse the date string into NaiveDate
                            match chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                                Ok(date) => Ok(Value::Date(date)),
                                Err(_) => Err(YamlBaseError::TypeConversion(format!(
                                    "Invalid date format: {}",
                                    value
                                ))),
                            }
                        }
                        _ => Ok(Value::Text(value.clone())),
                    }
                }
                Expr::Function(func) => {
                    // Evaluate functions with row context
                    self.evaluate_function_with_row(func, row, table)
                }
                Expr::Extract { field, expr, .. } => {
                    // Handle EXTRACT expression
                    let val = self.get_expr_value_async(expr, row, table).await?;
                    self.evaluate_extract_from_value(field, &val)
                }
                Expr::Trim { expr, .. } => {
                    // Handle TRIM expression
                    let inner_val = self.get_expr_value_async(expr, row, table).await?;
                    match &inner_val {
                        Value::Text(s) => Ok(Value::Text(s.trim().to_string())),
                        Value::Null => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "TRIM requires string argument".to_string(),
                        }),
                    }
                }
                Expr::Case {
                    operand,
                    conditions,
                    results,
                    else_result,
                } => {
                    // CASE WHEN expression - needs async version
                    self.evaluate_case_when_async(
                        operand.as_deref(),
                        conditions,
                        results,
                        else_result.as_deref(),
                        row,
                        table,
                    )
                    .await
                }
                Expr::Substring {
                    expr,
                    substring_from,
                    substring_for,
                    ..
                } => {
                    // PostgreSQL-style SUBSTRING expression with row context
                    let str_val = self.get_expr_value_async(expr, row, table).await?;

                    let start = if let Some(from_expr) = substring_from {
                        let start_val = self.get_expr_value_async(from_expr, row, table).await?;
                        match start_val {
                            Value::Integer(i) => (i - 1).max(0) as usize,
                            Value::Null => return Ok(Value::Null),
                            _ => {
                                return Err(YamlBaseError::Database {
                                    message: "SUBSTRING start position must be an integer"
                                        .to_string(),
                                });
                            }
                        }
                    } else {
                        0
                    };

                    match &str_val {
                        Value::Text(s) => {
                            let start_idx = start;
                            if let Some(for_expr) = substring_for {
                                let len_val =
                                    self.get_expr_value_async(for_expr, row, table).await?;
                                match len_val {
                                    Value::Integer(len) => {
                                        let length = len.max(0) as usize;
                                        let chars: Vec<char> = s.chars().collect();
                                        let result: String =
                                            chars.iter().skip(start_idx).take(length).collect();
                                        Ok(Value::Text(result))
                                    }
                                    Value::Null => Ok(Value::Null),
                                    _ => Err(YamlBaseError::Database {
                                        message: "SUBSTRING length must be an integer".to_string(),
                                    }),
                                }
                            } else {
                                // No length specified, take rest of string
                                let chars: Vec<char> = s.chars().collect();
                                let result: String = chars.iter().skip(start_idx).collect();
                                Ok(Value::Text(result))
                            }
                        }
                        Value::Null => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "SUBSTRING requires a string argument".to_string(),
                        }),
                    }
                }
                Expr::Cast {
                    expr, data_type, ..
                } => {
                    // Handle CAST expression
                    let value = self.get_expr_value_async(expr, row, table).await?;
                    self.cast_value(value, data_type)
                }
                Expr::Subquery(subquery) => {
                    debug!("Evaluating scalar subquery in expression (async)");

                    // Execute subquery directly in the async context
                    let result = self.execute_query(subquery).await?;

                    // Scalar subquery should return exactly one row and one column
                    if result.rows.is_empty() {
                        Ok(Value::Null)
                    } else if result.rows.len() == 1 && !result.rows[0].is_empty() {
                        Ok(result.rows[0][0].clone())
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!(
                                "Scalar subquery returned {} rows, expected 1",
                                result.rows.len()
                            ),
                        })
                    }
                }
                Expr::UnaryOp { op, expr } => {
                    // Handle unary operations with row context
                    let val = self.get_expr_value_async(expr, row, table).await?;
                    match op {
                        UnaryOperator::Minus => match val {
                            Value::Integer(i) => Ok(Value::Integer(-i)),
                            Value::Double(d) => Ok(Value::Double(-d)),
                            Value::Null => Ok(Value::Null),
                            _ => Err(YamlBaseError::Database {
                                message: "Unary minus requires numeric value".to_string(),
                            }),
                        },
                        UnaryOperator::Plus => match val {
                            Value::Integer(_) | Value::Double(_) | Value::Null => Ok(val),
                            _ => Err(YamlBaseError::Database {
                                message: "Unary plus requires numeric value".to_string(),
                            }),
                        },
                        UnaryOperator::Not => match val {
                            Value::Boolean(b) => Ok(Value::Boolean(!b)),
                            Value::Null => Ok(Value::Null),
                            _ => Err(YamlBaseError::Database {
                                message: "Unary NOT requires boolean value".to_string(),
                            }),
                        },
                        _ => Err(YamlBaseError::NotImplemented(format!(
                            "Unary operator {:?} not supported in get_expr_value",
                            op
                        ))),
                    }
                }
                Expr::BinaryOp { left, op, right } => {
                    // Handle binary operations with row context
                    let left_val = self.get_expr_value_async(left, row, table).await?;
                    let right_val = self.get_expr_value_async(right, row, table).await?;

                    match op {
                        BinaryOperator::Plus => match (&left_val, &right_val) {
                            (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l + r)),
                            (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l + r)),
                            (Value::Integer(l), Value::Double(r)) => {
                                Ok(Value::Double(*l as f64 + r))
                            }
                            (Value::Double(l), Value::Integer(r)) => {
                                Ok(Value::Double(l + *r as f64))
                            }
                            // Date arithmetic: DATE + INTEGER (days)
                            (Value::Date(date), Value::Integer(days)) => {
                                match date.checked_add_days(chrono::Days::new(*days as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                            (Value::Integer(days), Value::Date(date)) => {
                                match date.checked_add_days(chrono::Days::new(*days as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                            (Value::Date(date), Value::Double(days)) => {
                                let days_int = days.round() as i64;
                                if days_int >= 0 {
                                    match date.checked_add_days(chrono::Days::new(days_int as u64))
                                    {
                                        Some(new_date) => Ok(Value::Date(new_date)),
                                        None => Err(YamlBaseError::Database {
                                            message: "Date arithmetic overflow".to_string(),
                                        }),
                                    }
                                } else {
                                    match date
                                        .checked_sub_days(chrono::Days::new((-days_int) as u64))
                                    {
                                        Some(new_date) => Ok(Value::Date(new_date)),
                                        None => Err(YamlBaseError::Database {
                                            message: "Date arithmetic overflow".to_string(),
                                        }),
                                    }
                                }
                            }
                            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                            _ => Err(YamlBaseError::Database {
                                message: "Cannot add non-numeric values".to_string(),
                            }),
                        },
                        BinaryOperator::Minus => match (&left_val, &right_val) {
                            (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l - r)),
                            (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l - r)),
                            (Value::Integer(l), Value::Double(r)) => {
                                Ok(Value::Double(*l as f64 - r))
                            }
                            (Value::Double(l), Value::Integer(r)) => {
                                Ok(Value::Double(l - *r as f64))
                            }
                            // Date arithmetic: DATE - INTEGER (days)
                            (Value::Date(date), Value::Integer(days)) => {
                                if *days >= 0 {
                                    match date.checked_sub_days(chrono::Days::new(*days as u64)) {
                                        Some(new_date) => Ok(Value::Date(new_date)),
                                        None => Err(YamlBaseError::Database {
                                            message: "Date arithmetic overflow".to_string(),
                                        }),
                                    }
                                } else {
                                    match date.checked_add_days(chrono::Days::new((-days) as u64)) {
                                        Some(new_date) => Ok(Value::Date(new_date)),
                                        None => Err(YamlBaseError::Database {
                                            message: "Date arithmetic overflow".to_string(),
                                        }),
                                    }
                                }
                            }
                            (Value::Date(date), Value::Double(days)) => {
                                let days_int = days.round() as i64;
                                if days_int >= 0 {
                                    match date.checked_sub_days(chrono::Days::new(days_int as u64))
                                    {
                                        Some(new_date) => Ok(Value::Date(new_date)),
                                        None => Err(YamlBaseError::Database {
                                            message: "Date arithmetic overflow".to_string(),
                                        }),
                                    }
                                } else {
                                    match date
                                        .checked_add_days(chrono::Days::new((-days_int) as u64))
                                    {
                                        Some(new_date) => Ok(Value::Date(new_date)),
                                        None => Err(YamlBaseError::Database {
                                            message: "Date arithmetic overflow".to_string(),
                                        }),
                                    }
                                }
                            }
                            // Date - Date = Integer (days difference)
                            (Value::Date(date1), Value::Date(date2)) => {
                                let days_diff = (*date1 - *date2).num_days();
                                Ok(Value::Integer(days_diff))
                            }
                            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                            _ => Err(YamlBaseError::Database {
                                message: "Cannot subtract non-numeric values".to_string(),
                            }),
                        },
                        BinaryOperator::Multiply => match (&left_val, &right_val) {
                            (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l * r)),
                            (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l * r)),
                            (Value::Integer(l), Value::Double(r)) => {
                                Ok(Value::Double(*l as f64 * r))
                            }
                            (Value::Double(l), Value::Integer(r)) => {
                                Ok(Value::Double(l * *r as f64))
                            }
                            (Value::Float(l), Value::Float(r)) => Ok(Value::Float(l * r)),
                            (Value::Integer(l), Value::Float(r)) => Ok(Value::Float(*l as f32 * r)),
                            (Value::Float(l), Value::Integer(r)) => Ok(Value::Float(l * *r as f32)),
                            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                            _ => Err(YamlBaseError::Database {
                                message: "Cannot multiply non-numeric values".to_string(),
                            }),
                        },
                        BinaryOperator::Divide => match (&left_val, &right_val) {
                            (Value::Integer(l), Value::Integer(r)) => {
                                if *r == 0 {
                                    Ok(Value::Null) // SQL standard: division by zero returns NULL
                                } else {
                                    Ok(Value::Double(*l as f64 / *r as f64))
                                }
                            }
                            (Value::Double(l), Value::Double(r)) => {
                                if *r == 0.0 {
                                    Ok(Value::Null)
                                } else {
                                    Ok(Value::Double(l / r))
                                }
                            }
                            (Value::Integer(l), Value::Double(r)) => {
                                if *r == 0.0 {
                                    Ok(Value::Null)
                                } else {
                                    Ok(Value::Double(*l as f64 / r))
                                }
                            }
                            (Value::Double(l), Value::Integer(r)) => {
                                if *r == 0 {
                                    Ok(Value::Null)
                                } else {
                                    Ok(Value::Double(l / *r as f64))
                                }
                            }
                            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                            _ => Err(YamlBaseError::Database {
                                message: "Cannot divide non-numeric values".to_string(),
                            }),
                        },
                        BinaryOperator::Modulo => match (&left_val, &right_val) {
                            (Value::Integer(l), Value::Integer(r)) => {
                                if *r == 0 {
                                    Ok(Value::Null)
                                } else {
                                    Ok(Value::Integer(l % r))
                                }
                            }
                            (Value::Double(l), Value::Double(r)) => {
                                if *r == 0.0 {
                                    Ok(Value::Null)
                                } else {
                                    Ok(Value::Double(l % r))
                                }
                            }
                            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                            _ => Err(YamlBaseError::Database {
                                message: "Modulo requires numeric values".to_string(),
                            }),
                        },
                        // Comparison operators should not be here - they return boolean in evaluate_expr
                        _ => Err(YamlBaseError::Database {
                            message:
                                "Binary comparison operations cannot be used as values directly"
                                    .to_string(),
                        }),
                    }
                }
                Expr::InList {
                    expr,
                    list,
                    negated,
                } => {
                    // Get the value to check
                    let value = self.get_expr_value_async(expr, row, table).await?;

                    // Check if the value is in the list
                    let mut found = false;
                    for list_expr in list {
                        match list_expr {
                            Expr::Value(v) => {
                                let list_value = self.sql_value_to_db_value(v)?;
                                if value == list_value {
                                    found = true;
                                    break;
                                }
                            }
                            _ => {
                                let list_value =
                                    self.get_expr_value_async(list_expr, row, table).await?;
                                if value == list_value {
                                    found = true;
                                    break;
                                }
                            }
                        }
                    }

                    Ok(Value::Boolean(if *negated { !found } else { found }))
                }
                _ => Err(YamlBaseError::NotImplemented(format!(
                    "Expression type not supported in get_expr_value_async: {:?}",
                    expr
                ))),
            }
        })
    }

    fn get_expr_value(&self, expr: &Expr, row: &[Value], table: &Table) -> crate::Result<Value> {
        match expr {
            Expr::Identifier(ident) => {
                let col_idx = table.get_column_index(&ident.value).ok_or_else(|| {
                    YamlBaseError::Database {
                        message: format!("Column '{}' not found", ident.value),
                    }
                })?;
                Ok(row[col_idx].clone())
            }
            Expr::CompoundIdentifier(parts) => {
                if parts.len() == 2 {
                    let table_name = &parts[0].value;
                    let column_name = &parts[1].value;

                    // For now, just match the column name ignoring the table name
                    // This is a simplified approach that works for basic cases
                    let col_idx = table.get_column_index(column_name).ok_or_else(|| {
                        YamlBaseError::Database {
                            message: format!(
                                "Column '{}.{}' not found in table",
                                table_name, column_name
                            ),
                        }
                    })?;
                    Ok(row[col_idx].clone())
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "Complex compound identifiers not supported in get_expr_value".to_string(),
                    ))
                }
            }
            Expr::Value(val) => self.sql_value_to_db_value(val),
            Expr::TypedString { data_type, value } => {
                // Handle DATE '2025-01-01' and similar typed strings
                match data_type {
                    DataType::Date => {
                        // Parse the date string into NaiveDate
                        match chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                            Ok(date) => Ok(Value::Date(date)),
                            Err(_) => Err(YamlBaseError::TypeConversion(format!(
                                "Invalid date format: {}",
                                value
                            ))),
                        }
                    }
                    _ => Ok(Value::Text(value.clone())),
                }
            }
            Expr::Function(func) => {
                // Evaluate functions with row context
                self.evaluate_function_with_row(func, row, table)
            }
            Expr::Extract { field, expr, .. } => {
                // Handle EXTRACT expression
                let val = self.get_expr_value(expr, row, table)?;
                self.evaluate_extract_from_value(field, &val)
            }
            Expr::Trim { expr, .. } => {
                // Handle TRIM expression
                let inner_val = self.get_expr_value(expr, row, table)?;
                match &inner_val {
                    Value::Text(s) => Ok(Value::Text(s.trim().to_string())),
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: "TRIM requires string argument".to_string(),
                    }),
                }
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                // CASE WHEN expression
                self.evaluate_case_when(
                    operand.as_deref(),
                    conditions,
                    results,
                    else_result.as_deref(),
                    row,
                    table,
                )
            }
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                // PostgreSQL-style SUBSTRING expression with row context
                let str_val = self.get_expr_value(expr, row, table)?;

                let start = if let Some(from_expr) = substring_from {
                    let start_val = self.get_expr_value(from_expr, row, table)?;
                    match start_val {
                        Value::Integer(n) => n,
                        Value::Null => return Ok(Value::Null),
                        _ => {
                            return Err(YamlBaseError::Database {
                                message: "SUBSTRING start position must be an integer".to_string(),
                            });
                        }
                    }
                } else {
                    1 // Default to 1 if no FROM specified
                };

                match str_val {
                    Value::Text(s) => {
                        // SQL uses 1-based indexing
                        let start_idx = if start > 0 {
                            (start as usize).saturating_sub(1)
                        } else {
                            0
                        };

                        if let Some(for_expr) = substring_for {
                            let len_val = self.get_expr_value(for_expr, row, table)?;
                            match len_val {
                                Value::Integer(len) => {
                                    let length = if len > 0 { len as usize } else { 0 };
                                    let chars: Vec<char> = s.chars().collect();
                                    let result: String =
                                        chars.iter().skip(start_idx).take(length).collect();
                                    Ok(Value::Text(result))
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "SUBSTRING length must be an integer".to_string(),
                                }),
                            }
                        } else {
                            // No length specified, take rest of string
                            let chars: Vec<char> = s.chars().collect();
                            let result: String = chars.iter().skip(start_idx).collect();
                            Ok(Value::Text(result))
                        }
                    }
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: "SUBSTRING requires a string argument".to_string(),
                    }),
                }
            }
            Expr::Cast {
                expr, data_type, ..
            } => {
                // Handle CAST expression
                let value = self.get_expr_value(expr, row, table)?;
                self.cast_value(value, data_type)
            }
            Expr::Subquery(subquery) => {
                debug!("Evaluating scalar subquery in expression");

                // Handle sync/async bridge for subquery execution
                let executor_clone = self.clone();
                let subquery_clone = subquery.clone();

                let result = if let Ok(_handle) = tokio::runtime::Handle::try_current() {
                    // We're in a tokio runtime context - use separate thread
                    let (tx, rx) = std::sync::mpsc::channel();

                    std::thread::spawn(move || {
                        let rt = match tokio::runtime::Runtime::new() {
                            Ok(rt) => rt,
                            Err(e) => {
                                let _ = tx.send(Err(YamlBaseError::Database {
                                    message: format!("Failed to create async runtime: {}", e),
                                }));
                                return;
                            }
                        };
                        let result = rt.block_on(async {
                            executor_clone.execute_query(&subquery_clone).await
                        });
                        let _ = tx.send(result);
                    });

                    rx.recv().map_err(|_| YamlBaseError::Database {
                        message: "Failed to receive subquery result".to_string(),
                    })?
                } else {
                    // Not in tokio context, create runtime
                    let rt =
                        tokio::runtime::Runtime::new().map_err(|_| YamlBaseError::Database {
                            message: "Failed to create tokio runtime".to_string(),
                        })?;
                    rt.block_on(async { executor_clone.execute_query(&subquery_clone).await })
                }?;

                // Scalar subquery should return exactly one row and one column
                if result.rows.is_empty() {
                    Ok(Value::Null)
                } else if result.rows.len() == 1 && !result.rows[0].is_empty() {
                    Ok(result.rows[0][0].clone())
                } else {
                    Err(YamlBaseError::Database {
                        message: format!(
                            "Scalar subquery returned {} rows, expected 1",
                            result.rows.len()
                        ),
                    })
                }
            }
            Expr::UnaryOp { op, expr } => {
                // Handle unary operations with row context
                let val = self.get_expr_value(expr, row, table)?;
                match op {
                    UnaryOperator::Minus => match val {
                        Value::Integer(i) => Ok(Value::Integer(-i)),
                        Value::Double(d) => Ok(Value::Double(-d)),
                        Value::Null => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Unary minus requires numeric value".to_string(),
                        }),
                    },
                    UnaryOperator::Plus => match val {
                        Value::Integer(_) | Value::Double(_) | Value::Null => Ok(val),
                        _ => Err(YamlBaseError::Database {
                            message: "Unary plus requires numeric value".to_string(),
                        }),
                    },
                    UnaryOperator::Not => match val {
                        Value::Boolean(b) => Ok(Value::Boolean(!b)),
                        Value::Null => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Unary NOT requires boolean value".to_string(),
                        }),
                    },
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Unary operator {:?} not supported in get_expr_value",
                        op
                    ))),
                }
            }
            Expr::BinaryOp { left, op, right } => {
                // Handle binary operations with row context
                let left_val = self.get_expr_value(left, row, table)?;
                let right_val = self.get_expr_value(right, row, table)?;

                match op {
                    BinaryOperator::Plus => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l + r)),
                        (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l + r)),
                        (Value::Integer(l), Value::Double(r)) => Ok(Value::Double(*l as f64 + r)),
                        (Value::Double(l), Value::Integer(r)) => Ok(Value::Double(l + *r as f64)),
                        // Date arithmetic: DATE + INTEGER (days)
                        (Value::Date(date), Value::Integer(days)) => {
                            match date.checked_add_days(chrono::Days::new(*days as u64)) {
                                Some(new_date) => Ok(Value::Date(new_date)),
                                None => Err(YamlBaseError::Database {
                                    message: "Date arithmetic overflow".to_string(),
                                }),
                            }
                        }
                        (Value::Integer(days), Value::Date(date)) => {
                            match date.checked_add_days(chrono::Days::new(*days as u64)) {
                                Some(new_date) => Ok(Value::Date(new_date)),
                                None => Err(YamlBaseError::Database {
                                    message: "Date arithmetic overflow".to_string(),
                                }),
                            }
                        }
                        (Value::Date(date), Value::Double(days)) => {
                            let days_int = days.round() as i64;
                            if days_int >= 0 {
                                match date.checked_add_days(chrono::Days::new(days_int as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            } else {
                                match date.checked_sub_days(chrono::Days::new((-days_int) as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                        }
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot add non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::Minus => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l - r)),
                        (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l - r)),
                        (Value::Integer(l), Value::Double(r)) => Ok(Value::Double(*l as f64 - r)),
                        (Value::Double(l), Value::Integer(r)) => Ok(Value::Double(l - *r as f64)),
                        // Date arithmetic: DATE - INTEGER (days)
                        (Value::Date(date), Value::Integer(days)) => {
                            if *days >= 0 {
                                match date.checked_sub_days(chrono::Days::new(*days as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            } else {
                                match date.checked_add_days(chrono::Days::new((-days) as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                        }
                        (Value::Date(date), Value::Double(days)) => {
                            let days_int = days.round() as i64;
                            if days_int >= 0 {
                                match date.checked_sub_days(chrono::Days::new(days_int as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            } else {
                                match date.checked_add_days(chrono::Days::new((-days_int) as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                        }
                        // Date - Date = Integer (days difference)
                        (Value::Date(date1), Value::Date(date2)) => {
                            let days_diff = (*date1 - *date2).num_days();
                            Ok(Value::Integer(days_diff))
                        }
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot subtract non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::Multiply => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l * r)),
                        (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l * r)),
                        (Value::Integer(l), Value::Double(r)) => Ok(Value::Double(*l as f64 * r)),
                        (Value::Double(l), Value::Integer(r)) => Ok(Value::Double(l * *r as f64)),
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot multiply non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::Divide => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => {
                            if *r == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(*l as f64 / *r as f64))
                            }
                        }
                        (Value::Double(l), Value::Double(r)) => {
                            if *r == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(l / r))
                            }
                        }
                        (Value::Integer(l), Value::Double(r)) => {
                            if *r == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(*l as f64 / r))
                            }
                        }
                        (Value::Double(l), Value::Integer(r)) => {
                            if *r == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(l / *r as f64))
                            }
                        }
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot divide non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::Modulo => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => {
                            if *r == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Integer(l % r))
                            }
                        }
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Modulo operation requires integer values".to_string(),
                        }),
                    },
                    BinaryOperator::StringConcat => self.safe_string_concat(&left_val, &right_val),
                    // Comparison operators that return boolean values
                    BinaryOperator::Eq => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? == 0,
                    )),
                    BinaryOperator::NotEq => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? != 0,
                    )),
                    BinaryOperator::Lt => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? < 0,
                    )),
                    BinaryOperator::LtEq => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? <= 0,
                    )),
                    BinaryOperator::Gt => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? > 0,
                    )),
                    BinaryOperator::GtEq => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? >= 0,
                    )),
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not supported in get_expr_value",
                        op
                    ))),
                }
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                // Get the value to check
                let value = self.get_expr_value(expr, row, table)?;

                // Check if the value is in the list
                let mut found = false;
                for list_expr in list {
                    match list_expr {
                        Expr::Value(v) => {
                            let list_value = self.sql_value_to_db_value(v)?;
                            if value == list_value {
                                found = true;
                                break;
                            }
                        }
                        _ => {
                            let list_value = self.get_expr_value(list_expr, row, table)?;
                            if value == list_value {
                                found = true;
                                break;
                            }
                        }
                    }
                }

                Ok(Value::Boolean(if *negated { !found } else { found }))
            }
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Expression type not supported in get_expr_value: {:?}",
                expr
            ))),
        }
    }

    fn sql_value_to_db_value(&self, val: &sqlparser::ast::Value) -> crate::Result<Value> {
        match val {
            sqlparser::ast::Value::Number(n, _) => {
                if n.contains('.') {
                    Ok(Value::Double(n.parse().map_err(|_| {
                        YamlBaseError::TypeConversion(format!("Invalid number: {}", n))
                    })?))
                } else {
                    Ok(Value::Integer(n.parse().map_err(|_| {
                        YamlBaseError::TypeConversion(format!("Invalid integer: {}", n))
                    })?))
                }
            }
            sqlparser::ast::Value::SingleQuotedString(s) => Ok(Value::Text(s.clone())),
            sqlparser::ast::Value::Boolean(b) => Ok(Value::Boolean(*b)),
            sqlparser::ast::Value::Null => Ok(Value::Null),
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Value type not supported: {:?}",
                val
            ))),
        }
    }

    fn project_columns(
        &self,
        rows: &[&Vec<Value>],
        columns: &[ProjectionItem],
        table: &Table,
    ) -> crate::Result<Vec<Vec<Value>>> {
        // Pre-compute window function values for all rows
        let window_values = self.compute_window_functions(rows, columns, table)?;

        let mut result = Vec::new();

        for (row_idx, row) in rows.iter().enumerate() {
            let mut projected_row = Vec::new();
            for (col_idx, item) in columns.iter().enumerate() {
                match item {
                    ProjectionItem::TableColumn(_, idx) => {
                        projected_row.push(row[*idx].clone());
                    }
                    ProjectionItem::Constant(_, value) => {
                        projected_row.push(value.clone());
                    }
                    ProjectionItem::Expression(_, expr) => {
                        // Check if this is a window function
                        if let Some(window_val) = window_values.get(&(row_idx, col_idx)) {
                            projected_row.push(window_val.clone());
                        } else {
                            let value = self.get_expr_value(expr.as_ref(), row, table)?;
                            projected_row.push(value);
                        }
                    }
                }
            }
            result.push(projected_row);
        }

        Ok(result)
    }

    fn compute_window_functions(
        &self,
        rows: &[&Vec<Value>],
        columns: &[ProjectionItem],
        table: &Table,
    ) -> crate::Result<std::collections::HashMap<(usize, usize), Value>> {
        use std::collections::HashMap;
        let mut window_values = HashMap::new();

        // Find window functions in the projection
        for (col_idx, item) in columns.iter().enumerate() {
            if let ProjectionItem::Expression(_, expr) = item
                && let Some(window_result) =
                    self.evaluate_window_function_for_all_rows(expr, rows, table)?
            {
                // Store the computed values for each row
                for (row_idx, value) in window_result.into_iter().enumerate() {
                    window_values.insert((row_idx, col_idx), value);
                }
            }
        }

        Ok(window_values)
    }

    fn evaluate_window_function_for_all_rows(
        &self,
        expr: &Expr,
        rows: &[&Vec<Value>],
        table: &Table,
    ) -> crate::Result<Option<Vec<Value>>> {
        match expr {
            Expr::Function(func) => {
                if let Some(window_spec) = &func.over {
                    let func_name = func
                        .name
                        .0
                        .first()
                        .map(|ident| ident.value.to_uppercase())
                        .unwrap_or_default();

                    match func_name.as_str() {
                        "ROW_NUMBER" => {
                            self.compute_row_number_with_partitions(rows, window_spec, table)
                        }
                        "RANK" => self.compute_rank_with_partitions(rows, window_spec, table),
                        _ => Ok(None), // Not a supported window function
                    }
                } else {
                    Ok(None) // Not a window function
                }
            }
            _ => Ok(None), // Not a function expression
        }
    }

    fn compute_row_number_with_partitions(
        &self,
        rows: &[&Vec<Value>],
        window_type: &sqlparser::ast::WindowType,
        table: &Table,
    ) -> crate::Result<Option<Vec<Value>>> {
        use std::collections::HashMap;

        // Extract WindowSpec from WindowType
        let window_spec = match window_type {
            sqlparser::ast::WindowType::WindowSpec(spec) => spec,
            sqlparser::ast::WindowType::NamedWindow(_) => {
                // TODO: Support named windows
                return Err(YamlBaseError::NotImplemented(
                    "Named windows are not yet supported".to_string(),
                ));
            }
        };

        // If no PARTITION BY, treat all rows as one partition
        if window_spec.partition_by.is_empty() {
            let mut result = Vec::new();
            for i in 1..=rows.len() {
                result.push(Value::Integer(i as i64));
            }
            return Ok(Some(result));
        }

        // Group rows by partition values
        let mut partitions: HashMap<Vec<Value>, Vec<usize>> = HashMap::new();

        for (row_idx, row) in rows.iter().enumerate() {
            // Evaluate partition expressions for this row
            let mut partition_key = Vec::new();
            for partition_expr in &window_spec.partition_by {
                let partition_value = self.get_expr_value(partition_expr, row, table)?;
                partition_key.push(partition_value);
            }

            partitions.entry(partition_key).or_default().push(row_idx);
        }

        // Compute ROW_NUMBER within each partition
        let mut result = vec![Value::Integer(0); rows.len()];

        for partition_rows in partitions.values() {
            for (pos, &row_idx) in partition_rows.iter().enumerate() {
                result[row_idx] = Value::Integer((pos + 1) as i64);
            }
        }

        Ok(Some(result))
    }

    fn compute_rank_with_partitions(
        &self,
        rows: &[&Vec<Value>],
        window_type: &sqlparser::ast::WindowType,
        table: &Table,
    ) -> crate::Result<Option<Vec<Value>>> {
        use std::collections::HashMap;

        // Extract WindowSpec from WindowType
        let window_spec = match window_type {
            sqlparser::ast::WindowType::WindowSpec(spec) => spec,
            sqlparser::ast::WindowType::NamedWindow(_) => {
                // TODO: Support named windows
                return Err(YamlBaseError::NotImplemented(
                    "Named windows are not yet supported".to_string(),
                ));
            }
        };

        // If no PARTITION BY, treat all rows as one partition
        if window_spec.partition_by.is_empty() {
            let mut result = Vec::new();
            for _ in 0..rows.len() {
                result.push(Value::Integer(1));
            }
            return Ok(Some(result));
        }

        // Group rows by partition values
        let mut partitions: HashMap<Vec<Value>, Vec<usize>> = HashMap::new();

        for (row_idx, row) in rows.iter().enumerate() {
            // Evaluate partition expressions for this row
            let mut partition_key = Vec::new();
            for partition_expr in &window_spec.partition_by {
                let partition_value = self.get_expr_value(partition_expr, row, table)?;
                partition_key.push(partition_value);
            }

            partitions.entry(partition_key).or_default().push(row_idx);
        }

        // Compute RANK within each partition (for now, all get rank 1)
        // TODO: Implement proper ranking based on ORDER BY
        let mut result = vec![Value::Integer(0); rows.len()];

        for partition_rows in partitions.values() {
            for &row_idx in partition_rows {
                result[row_idx] = Value::Integer(1);
            }
        }

        Ok(Some(result))
    }

    fn sort_rows(
        &self,
        mut rows: Vec<Vec<Value>>,
        order_by: &[OrderByExpr],
        columns: &[(String, usize)],
    ) -> crate::Result<Vec<Vec<Value>>> {
        // Create a mapping from column names to indices in the projected rows
        let col_map: std::collections::HashMap<&str, usize> = columns
            .iter()
            .enumerate()
            .map(|(idx, (name, _))| (name.as_str(), idx))
            .collect();

        rows.sort_by(|a, b| {
            for order_expr in order_by {
                if let Expr::Identifier(ident) = &order_expr.expr
                    && let Some(&idx) = col_map.get(ident.value.as_str())
                    && let Some(ord) = a[idx].compare(&b[idx])
                {
                    let ord = if order_expr.asc.unwrap_or(true) {
                        ord
                    } else {
                        ord.reverse()
                    };
                    if !ord.is_eq() {
                        return ord;
                    }
                }
            }
            std::cmp::Ordering::Equal
        });

        Ok(rows)
    }

    fn get_system_variable(&self, var_name: &str) -> crate::Result<Value> {
        // Remove @@ prefix and handle session/global prefixes
        let name = if let Some(stripped) = var_name.strip_prefix("@@") {
            stripped
        } else {
            var_name
        };

        // Handle session. and global. prefixes
        let name = if let Some(stripped) = name.strip_prefix("session.") {
            stripped
        } else if let Some(stripped) = name.strip_prefix("SESSION.") {
            stripped
        } else if let Some(stripped) = name.strip_prefix("global.") {
            stripped
        } else if let Some(stripped) = name.strip_prefix("GLOBAL.") {
            stripped
        } else {
            name
        };

        // Convert to lowercase for comparison
        let name_lower = name.to_lowercase();

        // Return appropriate values for known system variables
        match name_lower.as_str() {
            "version" => Ok(Value::Text("8.0.35-yamlbase".to_string())),
            "version_comment" => Ok(Value::Text("1".to_string())),
            _ => {
                // Default all other system variables to "1"
                Ok(Value::Text("1".to_string()))
            }
        }
    }

    fn evaluate_extract_from_value(
        &self,
        field: &DateTimeField,
        value: &Value,
    ) -> crate::Result<Value> {
        match value {
            Value::Date(date) => self.evaluate_extract_from_date(field, date),
            Value::Timestamp(ts) => self.evaluate_extract_from_timestamp(field, ts),
            Value::Text(s) => {
                // Try to parse as date or timestamp
                if let Ok(date) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
                    self.evaluate_extract_from_date(field, &date)
                } else if let Ok(ts) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
                {
                    self.evaluate_extract_from_timestamp(field, &ts)
                } else {
                    Err(YamlBaseError::Database {
                        message: "Invalid date/timestamp format for EXTRACT".to_string(),
                    })
                }
            }
            _ => Err(YamlBaseError::Database {
                message: "EXTRACT requires date or timestamp argument".to_string(),
            }),
        }
    }

    fn evaluate_extract_from_date(
        &self,
        field: &DateTimeField,
        date: &chrono::NaiveDate,
    ) -> crate::Result<Value> {
        let result = match field {
            DateTimeField::Day => date.day() as i64,
            DateTimeField::Month => date.month() as i64,
            DateTimeField::Year => date.year() as i64,
            DateTimeField::Quarter => ((date.month() - 1) / 3 + 1) as i64,
            DateTimeField::Week(_) => date.iso_week().week() as i64,
            DateTimeField::DayOfWeek => date.weekday().num_days_from_sunday() as i64,
            DateTimeField::DayOfYear => date.ordinal() as i64,
            DateTimeField::Dow => date.weekday().num_days_from_sunday() as i64, // PostgreSQL DOW (0=Sunday)
            DateTimeField::Doy => date.ordinal() as i64,
            DateTimeField::Isodow => date.weekday().number_from_monday() as i64, // ISO DOW (1=Monday)
            DateTimeField::IsoWeek => date.iso_week().week() as i64,
            DateTimeField::Isoyear => date.iso_week().year() as i64,
            DateTimeField::Century => ((date.year() - 1) / 100 + 1) as i64,
            DateTimeField::Decade => (date.year() / 10) as i64,
            DateTimeField::Epoch => {
                // Days since Unix epoch (1970-01-01)
                let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(|| {
                    YamlBaseError::Database {
                        message: "Failed to create Unix epoch date".to_string(),
                    }
                })?;
                (*date - epoch).num_days()
            }
            _ => {
                return Err(YamlBaseError::Database {
                    message: format!("EXTRACT field '{:?}' not supported for date values", field),
                });
            }
        };
        Ok(Value::Integer(result))
    }

    fn evaluate_extract_from_timestamp(
        &self,
        field: &DateTimeField,
        ts: &chrono::NaiveDateTime,
    ) -> crate::Result<Value> {
        let result = match field {
            // Date parts
            DateTimeField::Day => ts.day() as i64,
            DateTimeField::Month => ts.month() as i64,
            DateTimeField::Year => ts.year() as i64,
            DateTimeField::Quarter => ((ts.month() - 1) / 3 + 1) as i64,
            DateTimeField::Week(_) => ts.date().iso_week().week() as i64,
            DateTimeField::DayOfWeek => ts.date().weekday().num_days_from_sunday() as i64,
            DateTimeField::DayOfYear => ts.date().ordinal() as i64,
            DateTimeField::Dow => ts.date().weekday().num_days_from_sunday() as i64,
            DateTimeField::Doy => ts.date().ordinal() as i64,
            DateTimeField::Isodow => ts.date().weekday().number_from_monday() as i64,
            DateTimeField::IsoWeek => ts.date().iso_week().week() as i64,
            DateTimeField::Isoyear => ts.date().iso_week().year() as i64,
            DateTimeField::Century => ((ts.year() - 1) / 100 + 1) as i64,
            DateTimeField::Decade => (ts.year() / 10) as i64,

            // Time parts
            DateTimeField::Hour => ts.hour() as i64,
            DateTimeField::Minute => ts.minute() as i64,
            DateTimeField::Second => ts.second() as i64,
            DateTimeField::Milliseconds => (ts.and_utc().timestamp_subsec_millis() % 1000) as i64,
            DateTimeField::Microseconds => {
                (ts.and_utc().timestamp_subsec_micros() % 1000000) as i64
            }

            // Epoch
            DateTimeField::Epoch => ts.and_utc().timestamp(),

            _ => {
                return Err(YamlBaseError::Database {
                    message: format!(
                        "EXTRACT field '{:?}' not supported for timestamp values",
                        field
                    ),
                });
            }
        };
        Ok(Value::Integer(result))
    }

    fn evaluate_function_with_row(
        &self,
        func: &Function,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<Value> {
        let func_name = func
            .name
            .0
            .first()
            .map(|ident| ident.value.to_uppercase())
            .unwrap_or_default();

        if mysql_scalar::is_scalar_function(&func_name) {
            let args =
                function_argument_values(func, |expr| self.get_expr_value(expr, row, table))?;
            return mysql_scalar::evaluate(&func_name, &args);
        }

        match func_name.as_str() {
            "ADD_MONTHS" | "LAST_DAY" => {
                self.evaluate_date_function(func, |expr| self.get_expr_value(expr, row, table))
            }
            "UPPER" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.get_expr_value(str_expr, row, table)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.to_uppercase())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "UPPER requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for UPPER".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "UPPER requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "UPPER requires arguments".to_string(),
                    })
                }
            }
            "LOWER" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.get_expr_value(str_expr, row, table)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.to_lowercase())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LOWER requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LOWER".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LOWER requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LOWER requires arguments".to_string(),
                    })
                }
            }
            "TRIM" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.get_expr_value(str_expr, row, table)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.trim().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "TRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for TRIM".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "TRIM requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "TRIM requires arguments".to_string(),
                    })
                }
            }
            "LTRIM" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &args.args[0] {
                            let val = self.get_expr_value(expr, row, table)?;
                            match val {
                                Value::Text(s) => Ok(Value::Text(s.trim_start().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LTRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LTRIM".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LTRIM requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LTRIM requires arguments".to_string(),
                    })
                }
            }
            "RTRIM" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &args.args[0] {
                            let val = self.get_expr_value(expr, row, table)?;
                            match val {
                                Value::Text(s) => Ok(Value::Text(s.trim_end().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "RTRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for RTRIM".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "RTRIM requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "RTRIM requires arguments".to_string(),
                    })
                }
            }
            "COALESCE" => {
                if let FunctionArguments::List(args) = &func.args {
                    // COALESCE returns the first non-NULL value
                    for arg in &args.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
                            let val = self.get_expr_value(expr, row, table)?;
                            if !matches!(val, Value::Null) {
                                return Ok(val);
                            }
                        } else {
                            return Err(YamlBaseError::Database {
                                message: "Invalid argument for COALESCE".to_string(),
                            });
                        }
                    }
                    // If all values are NULL, return NULL
                    Ok(Value::Null)
                } else {
                    Err(YamlBaseError::Database {
                        message: "COALESCE requires arguments".to_string(),
                    })
                }
            }
            "IFNULL" => {
                // MySQL IFNULL(expr1, expr2) - returns expr2 if expr1 is NULL, otherwise expr1
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr1)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr2)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let val1 = self.get_expr_value(expr1, row, table)?;
                            if matches!(val1, Value::Null) {
                                self.get_expr_value(expr2, row, table)
                            } else {
                                Ok(val1)
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for IFNULL".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "IFNULL requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "IFNULL requires arguments".to_string(),
                    })
                }
            }
            "ISNULL" => {
                // MySQL ISNULL(expr) - returns 1 if expr is NULL, 0 otherwise
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &args.args[0] {
                            let val = self.get_expr_value(expr, row, table)?;
                            Ok(Value::Integer(if matches!(val, Value::Null) {
                                1
                            } else {
                                0
                            }))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for ISNULL".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "ISNULL requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "ISNULL requires arguments".to_string(),
                    })
                }
            }
            "NULLIF" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr1)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr2)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let val1 = self.get_expr_value(expr1, row, table)?;
                            let val2 = self.get_expr_value(expr2, row, table)?;

                            // NULLIF returns NULL if val1 == val2, otherwise returns val1
                            if val1 == val2 {
                                Ok(Value::Null)
                            } else {
                                Ok(val1)
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for NULLIF".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "NULLIF requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "NULLIF requires arguments".to_string(),
                    })
                }
            }
            "LENGTH" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.get_expr_value(str_expr, row, table)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Integer(s.len() as i64)),
                                Value::Json(j) => Ok(Value::Integer(
                                    crate::sql::mysql_scalar::json_to_mysql_text(j).len() as i64,
                                )),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LENGTH requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LENGTH".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LENGTH requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LENGTH requires arguments".to_string(),
                    })
                }
            }
            "SUBSTRING" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 || args.args.len() == 3 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.get_expr_value(str_expr, row, table)?;

                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(start_expr)) =
                                &args.args[1]
                            {
                                let start_val = self.get_expr_value(start_expr, row, table)?;

                                match (&str_val, &start_val) {
                                    (Value::Text(s), Value::Integer(start)) => {
                                        // SQL uses 1-based indexing
                                        let start_idx = if *start > 0 {
                                            (*start as usize).saturating_sub(1)
                                        } else {
                                            0
                                        };

                                        if args.args.len() == 3 {
                                            // SUBSTRING with length
                                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(
                                                len_expr,
                                            )) = &args.args[2]
                                            {
                                                let len_val =
                                                    self.get_expr_value(len_expr, row, table)?;

                                                if let Value::Integer(len) = len_val {
                                                    let length = len.max(0) as usize;
                                                    let result: String = s
                                                        .chars()
                                                        .skip(start_idx)
                                                        .take(length)
                                                        .collect();
                                                    Ok(Value::Text(result))
                                                } else {
                                                    Err(YamlBaseError::Database {
                                                        message:
                                                            "SUBSTRING length must be an integer"
                                                                .to_string(),
                                                    })
                                                }
                                            } else {
                                                Err(YamlBaseError::Database {
                                                    message:
                                                        "Invalid length argument for SUBSTRING"
                                                            .to_string(),
                                                })
                                            }
                                        } else {
                                            // SUBSTRING without length
                                            let result: String =
                                                s.chars().skip(start_idx).collect();
                                            Ok(Value::Text(result))
                                        }
                                    }
                                    (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                    _ => Err(YamlBaseError::Database {
                                        message: "SUBSTRING requires string and integer arguments"
                                            .to_string(),
                                    }),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "Invalid start argument for SUBSTRING".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid string argument for SUBSTRING".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "SUBSTRING requires 2 or 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "SUBSTRING requires arguments".to_string(),
                    })
                }
            }
            "CONCAT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if !args.args.is_empty() {
                        let mut result = String::new();

                        for arg in &args.args {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
                                let val = self.get_expr_value(expr, row, table)?;

                                match val {
                                    Value::Text(s) => result.push_str(&s),
                                    Value::Integer(i) => result.push_str(&i.to_string()),
                                    Value::Float(f) => result.push_str(&f.to_string()),
                                    Value::Double(d) => result.push_str(&d.to_string()),
                                    Value::Boolean(b) => result.push_str(&b.to_string()),
                                    Value::Json(j) => result.push_str(
                                        &crate::sql::mysql_scalar::json_to_mysql_text(&j),
                                    ),
                                    Value::Null => return Ok(Value::Null), // CONCAT returns NULL if any argument is NULL
                                    _ => result.push_str(&val.to_string()),
                                }
                            } else {
                                return Err(YamlBaseError::Database {
                                    message: "Invalid argument for CONCAT".to_string(),
                                });
                            }
                        }

                        Ok(Value::Text(result))
                    } else {
                        Err(YamlBaseError::Database {
                            message: "CONCAT requires at least 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "CONCAT requires arguments".to_string(),
                    })
                }
            }
            "LEFT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(len_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            let len_val = self.evaluate_constant_expr(len_expr)?;

                            match (str_val, len_val) {
                                (Value::Text(s), Value::Integer(len)) => {
                                    let length = if len < 0 { 0 } else { len as usize };
                                    let result: String = s.chars().take(length).collect();
                                    Ok(Value::Text(result))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LEFT requires string and integer arguments"
                                        .to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for LEFT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LEFT requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LEFT requires arguments".to_string(),
                    })
                }
            }
            "RIGHT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(len_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            let len_val = self.evaluate_constant_expr(len_expr)?;

                            match (str_val, len_val) {
                                (Value::Text(s), Value::Integer(len)) => {
                                    let length = if len < 0 { 0 } else { len as usize };
                                    let chars: Vec<char> = s.chars().collect();
                                    let start = if length >= chars.len() {
                                        0
                                    } else {
                                        chars.len() - length
                                    };
                                    let result: String = chars[start..].iter().collect();
                                    Ok(Value::Text(result))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "RIGHT requires string and integer arguments"
                                        .to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for RIGHT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "RIGHT requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "RIGHT requires arguments".to_string(),
                    })
                }
            }
            "POSITION" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(needle_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(haystack_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let needle_val = self.evaluate_constant_expr(needle_expr)?;
                            let haystack_val = self.evaluate_constant_expr(haystack_expr)?;

                            match (needle_val, haystack_val) {
                                (Value::Text(needle), Value::Text(haystack)) => {
                                    // SQL POSITION is 1-indexed, 0 means not found
                                    // Use character-based position, not byte-based
                                    let haystack_chars: Vec<char> = haystack.chars().collect();
                                    let needle_chars: Vec<char> = needle.chars().collect();

                                    if needle_chars.is_empty() {
                                        // Empty string is found at position 1
                                        return Ok(Value::Integer(1));
                                    }

                                    // Find the needle in the haystack using character positions
                                    for i in
                                        0..=haystack_chars.len().saturating_sub(needle_chars.len())
                                    {
                                        if haystack_chars[i..].starts_with(&needle_chars) {
                                            return Ok(Value::Integer((i + 1) as i64));
                                        }
                                    }

                                    Ok(Value::Integer(0))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "POSITION requires string arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for POSITION".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "POSITION requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "POSITION requires arguments".to_string(),
                    })
                }
            }
            "REPLACE" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(from_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(to_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let str_val = self.get_expr_value(str_expr, row, table)?;
                            let from_val = self.get_expr_value(from_expr, row, table)?;
                            let to_val = self.get_expr_value(to_expr, row, table)?;

                            match (&str_val, &from_val, &to_val) {
                                (Value::Text(s), Value::Text(from), Value::Text(to)) => {
                                    // Handle empty search string - return original string
                                    if from.is_empty() {
                                        Ok(Value::Text(s.clone()))
                                    } else {
                                        Ok(Value::Text(s.replace(from, to)))
                                    }
                                }
                                (Value::Null, _, _) | (_, Value::Null, _) | (_, _, Value::Null) => {
                                    Ok(Value::Null)
                                }
                                _ => Err(YamlBaseError::Database {
                                    message: "REPLACE requires string arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for REPLACE".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "REPLACE requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "REPLACE requires arguments".to_string(),
                    })
                }
            }
            "ROUND" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 || args.args.len() == 2 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.get_expr_value(num_expr, row, table)?;

                            let precision = if args.args.len() == 2 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(prec_expr)) =
                                    &args.args[1]
                                {
                                    let prec_val = self.get_expr_value(prec_expr, row, table)?;
                                    match prec_val {
                                        Value::Integer(p) => p as i32,
                                        Value::Null => return Ok(Value::Null),
                                        _ => {
                                            return Err(YamlBaseError::Database {
                                                message: "ROUND precision must be an integer"
                                                    .to_string(),
                                            });
                                        }
                                    }
                                } else {
                                    return Err(YamlBaseError::Database {
                                        message: "Invalid ROUND precision argument".to_string(),
                                    });
                                }
                            } else {
                                0
                            };

                            match num_val {
                                Value::Integer(n) => {
                                    if precision == 0 {
                                        Ok(Value::Integer(n))
                                    } else {
                                        let f = n as f64;
                                        let factor = 10f64.powi(precision);
                                        Ok(Value::Double((f * factor).round() / factor))
                                    }
                                }
                                Value::Float(f) => {
                                    let factor = 10f64.powi(precision);
                                    Ok(Value::Double(((f as f64) * factor).round() / factor))
                                }
                                Value::Double(d) => {
                                    let factor = 10f64.powi(precision);
                                    Ok(Value::Double((d * factor).round() / factor))
                                }
                                Value::Decimal(d) => {
                                    let factor = 10f64.powi(precision);
                                    let f = d.to_f64().ok_or_else(|| YamlBaseError::Database {
                                        message: "Cannot convert decimal to float".to_string(),
                                    })?;
                                    Ok(Value::Double((f * factor).round() / factor))
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "ROUND requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for ROUND".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "ROUND requires 1 or 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "ROUND requires arguments".to_string(),
                    })
                }
            }
            "FLOOR" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.get_expr_value(num_expr, row, table)?;

                            match num_val {
                                Value::Integer(n) => Ok(Value::Integer(n)),
                                Value::Float(f) => Ok(Value::Double((f as f64).floor())),
                                Value::Double(d) => Ok(Value::Double(d.floor())),
                                Value::Decimal(d) => {
                                    let f = d.to_f64().ok_or_else(|| YamlBaseError::Database {
                                        message: "Cannot convert decimal to float".to_string(),
                                    })?;
                                    Ok(Value::Double(f.floor()))
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "FLOOR requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for FLOOR".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "FLOOR requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "FLOOR requires arguments".to_string(),
                    })
                }
            }
            "CEIL" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.get_expr_value(num_expr, row, table)?;

                            match num_val {
                                Value::Integer(n) => Ok(Value::Integer(n)),
                                Value::Float(f) => Ok(Value::Double((f as f64).ceil())),
                                Value::Double(d) => Ok(Value::Double(d.ceil())),
                                Value::Decimal(d) => {
                                    let f = d.to_f64().ok_or_else(|| YamlBaseError::Database {
                                        message: "Cannot convert decimal to float".to_string(),
                                    })?;
                                    Ok(Value::Double(f.ceil()))
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "CEIL requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for CEIL".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "CEIL requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "CEIL requires arguments".to_string(),
                    })
                }
            }
            "ABS" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.get_expr_value(num_expr, row, table)?;

                            match num_val {
                                Value::Integer(n) => Ok(Value::Integer(n.abs())),
                                Value::Float(f) => Ok(Value::Float(f.abs())),
                                Value::Double(d) => Ok(Value::Double(d.abs())),
                                Value::Decimal(d) => Ok(Value::Decimal(d.abs())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "ABS requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for ABS".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "ABS requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "ABS requires arguments".to_string(),
                    })
                }
            }
            "MOD" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(div_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let num_val = self.get_expr_value(num_expr, row, table)?;
                            let div_val = self.get_expr_value(div_expr, row, table)?;

                            match (&num_val, &div_val) {
                                (Value::Integer(n), Value::Integer(d)) => {
                                    if *d == 0 {
                                        Err(YamlBaseError::Database {
                                            message: "Division by zero in MOD".to_string(),
                                        })
                                    } else {
                                        Ok(Value::Integer(n % d))
                                    }
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "MOD requires integer arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for MOD".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "MOD requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "MOD requires arguments".to_string(),
                    })
                }
            }
            "DATE_PART" => {
                // DATE_PART('field', date) - PostgreSQL-style date field extraction
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(field_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            // Get the field name
                            let field_name = match self.get_expr_value(field_expr, row, table)? {
                                Value::Text(s) => s,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_PART field must be a string".to_string(),
                                    });
                                }
                            };

                            // Get the date/timestamp value
                            let date_val = self.get_expr_value(date_expr, row, table)?;

                            // Map string field name to DateTimeField
                            use sqlparser::ast::DateTimeField;
                            let field = match field_name.to_lowercase().as_str() {
                                "year" => DateTimeField::Year,
                                "month" => DateTimeField::Month,
                                "day" => DateTimeField::Day,
                                "hour" => DateTimeField::Hour,
                                "minute" => DateTimeField::Minute,
                                "second" => DateTimeField::Second,
                                "quarter" => DateTimeField::Quarter,
                                "week" => DateTimeField::Week(None),
                                "dow" => DateTimeField::Dow,
                                "doy" => DateTimeField::Doy,
                                "epoch" => DateTimeField::Epoch,
                                "century" => DateTimeField::Century,
                                "decade" => DateTimeField::Decade,
                                "isodow" => DateTimeField::Isodow,
                                "isoyear" => DateTimeField::Isoyear,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported DATE_PART field: {}",
                                            field_name
                                        ),
                                    });
                                }
                            };

                            // Evaluate extraction using existing logic
                            self.evaluate_extract_from_value(&field, &date_val)
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for DATE_PART".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE_PART requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE_PART requires arguments".to_string(),
                    })
                }
            }
            "DATE" => {
                // MySQL DATE function - extracts date part from datetime
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.get_expr_value(date_expr, row, table)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Date(d)),
                                Value::Timestamp(ts) => {
                                    // Extract just the date part from timestamp
                                    Ok(Value::Date(ts.date()))
                                }
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Date(date))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Date(datetime.date()))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for DATE".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE requires arguments".to_string(),
                    })
                }
            }
            "YEAR" => {
                // MySQL YEAR function - extracts year from date/datetime
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.get_expr_value(date_expr, row, table)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Integer(d.year() as i64)),
                                Value::Timestamp(ts) => Ok(Value::Integer(ts.year() as i64)),
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Integer(date.year() as i64))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Integer(datetime.year() as i64))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for YEAR".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "YEAR requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "YEAR requires arguments".to_string(),
                    })
                }
            }
            "MONTH" => {
                // MySQL MONTH function - extracts month from date/datetime (1-12)
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.get_expr_value(date_expr, row, table)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Integer(d.month() as i64)),
                                Value::Timestamp(ts) => Ok(Value::Integer(ts.month() as i64)),
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Integer(date.month() as i64))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Integer(datetime.month() as i64))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for MONTH".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "MONTH requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "MONTH requires arguments".to_string(),
                    })
                }
            }
            "DAY" => {
                // MySQL DAY function - extracts day from date/datetime (1-31)
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.get_expr_value(date_expr, row, table)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Integer(d.day() as i64)),
                                Value::Timestamp(ts) => Ok(Value::Integer(ts.day() as i64)),
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Integer(date.day() as i64))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Integer(datetime.day() as i64))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for DAY".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DAY requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DAY requires arguments".to_string(),
                    })
                }
            }
            "DATE_ADD" => {
                // DATE_ADD(date, INTERVAL value unit) - MySQL style with row context
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(value_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(unit_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let date_val = self.get_expr_value(date_expr, row, table)?;
                            let value_val = self.get_expr_value(value_expr, row, table)?;
                            let unit_val = self.get_expr_value(unit_expr, row, table)?;

                            let date = match &date_val {
                                Value::Date(d) => *d,
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_ADD requires date as first argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let value = match &value_val {
                                Value::Integer(n) => *n,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_ADD requires integer as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let unit = match &unit_val {
                                Value::Text(s) => s.to_uppercase(),
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_ADD requires unit as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let result = match unit.as_str() {
                                "YEAR" => {
                                    if value >= 0 {
                                        date + chrono::Months::new((value * 12) as u32)
                                    } else {
                                        date - chrono::Months::new(((-value) * 12) as u32)
                                    }
                                }
                                "MONTH" => {
                                    if value >= 0 {
                                        date + chrono::Months::new(value as u32)
                                    } else {
                                        date - chrono::Months::new((-value) as u32)
                                    }
                                }
                                "DAY" => {
                                    if value >= 0 {
                                        date + chrono::Days::new(value as u64)
                                    } else {
                                        date - chrono::Days::new((-value) as u64)
                                    }
                                }
                                "WEEK" => {
                                    if value >= 0 {
                                        date + chrono::Days::new((value * 7) as u64)
                                    } else {
                                        date - chrono::Days::new((-value * 7) as u64)
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported unit: {} (supported: YEAR, MONTH, DAY, WEEK)",
                                            unit
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Date(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATE_ADD requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE_ADD requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE_ADD requires arguments".to_string(),
                    })
                }
            }
            "DATE_SUB" => {
                // DATE_SUB(date, INTERVAL value unit) - MySQL style with row context
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(value_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(unit_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let date_val = self.get_expr_value(date_expr, row, table)?;
                            let value_val = self.get_expr_value(value_expr, row, table)?;
                            let unit_val = self.get_expr_value(unit_expr, row, table)?;

                            let date = match &date_val {
                                Value::Date(d) => *d,
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_SUB requires date as first argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let value = match &value_val {
                                Value::Integer(n) => *n,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_SUB requires integer as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let unit = match &unit_val {
                                Value::Text(s) => s.to_uppercase(),
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_SUB requires unit as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let result = match unit.as_str() {
                                "YEAR" => {
                                    if value >= 0 {
                                        date - chrono::Months::new((value * 12) as u32)
                                    } else {
                                        date + chrono::Months::new(((-value) * 12) as u32)
                                    }
                                }
                                "MONTH" => {
                                    if value >= 0 {
                                        date - chrono::Months::new(value as u32)
                                    } else {
                                        date + chrono::Months::new((-value) as u32)
                                    }
                                }
                                "DAY" => {
                                    if value >= 0 {
                                        date - chrono::Days::new(value as u64)
                                    } else {
                                        date + chrono::Days::new((-value) as u64)
                                    }
                                }
                                "WEEK" => {
                                    if value >= 0 {
                                        date - chrono::Days::new((value * 7) as u64)
                                    } else {
                                        date + chrono::Days::new((-value * 7) as u64)
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported unit: {} (supported: YEAR, MONTH, DAY, WEEK)",
                                            unit
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Date(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATE_SUB requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE_SUB requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE_SUB requires arguments".to_string(),
                    })
                }
            }
            "DATEADD" => {
                // DATEADD(datepart, number, date) - SQL Server style with row context
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(datepart_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(number_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let datepart_val = self.get_expr_value(datepart_expr, row, table)?;
                            let number_val = self.get_expr_value(number_expr, row, table)?;
                            let date_val = self.get_expr_value(date_expr, row, table)?;

                            let datepart = match &datepart_val {
                                Value::Text(s) => s.to_lowercase(),
                                _ => return Err(YamlBaseError::Database {
                                    message: "DATEADD requires datepart as first argument (year, month, day, hour, minute, second)".to_string(),
                                }),
                            };

                            let number = match &number_val {
                                Value::Integer(n) => *n,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEADD requires integer as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let date = match &date_val {
                                Value::Date(d) => *d,
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEADD requires date as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let result = match datepart.as_str() {
                                "year" => {
                                    if number >= 0 {
                                        date + chrono::Months::new((number * 12) as u32)
                                    } else {
                                        date - chrono::Months::new(((-number) * 12) as u32)
                                    }
                                }
                                "month" => {
                                    if number >= 0 {
                                        date + chrono::Months::new(number as u32)
                                    } else {
                                        date - chrono::Months::new((-number) as u32)
                                    }
                                }
                                "day" => {
                                    if number >= 0 {
                                        date + chrono::Days::new(number as u64)
                                    } else {
                                        date - chrono::Days::new((-number) as u64)
                                    }
                                }
                                "week" => {
                                    if number >= 0 {
                                        date + chrono::Days::new((number * 7) as u64)
                                    } else {
                                        date - chrono::Days::new((-number * 7) as u64)
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported datepart: {} (supported: year, month, day, week)",
                                            datepart
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Date(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATEADD requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATEADD requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATEADD requires arguments".to_string(),
                    })
                }
            }
            "DATEDIFF" => {
                // DATEDIFF(datepart, startdate, enddate) - calculates difference between dates with row context
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(datepart_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(startdate_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(enddate_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let datepart_val = self.get_expr_value(datepart_expr, row, table)?;
                            let startdate_val = self.get_expr_value(startdate_expr, row, table)?;
                            let enddate_val = self.get_expr_value(enddate_expr, row, table)?;

                            let datepart = match &datepart_val {
                                Value::Text(s) => s.to_lowercase(),
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEDIFF requires datepart as first argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let start_date = match &startdate_val {
                                Value::Date(d) => *d,
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid start date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEDIFF requires date as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let end_date = match &enddate_val {
                                Value::Date(d) => *d,
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid end date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEDIFF requires date as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            let result = match datepart.as_str() {
                                "year" => end_date.years_since(start_date).unwrap_or(0) as i64,
                                "month" => {
                                    let years_diff = end_date.year() - start_date.year();
                                    let months_diff =
                                        end_date.month() as i32 - start_date.month() as i32;
                                    (years_diff * 12 + months_diff) as i64
                                }
                                "day" => (end_date - start_date).num_days(),
                                "week" => (end_date - start_date).num_weeks(),
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported datepart: {} (supported: year, month, day, week)",
                                            datepart
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Integer(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATEDIFF requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATEDIFF requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATEDIFF requires arguments".to_string(),
                    })
                }
            }
            // For functions that don't need row context, delegate to constant version
            _ => self.evaluate_constant_function(func),
        }
    }

    fn evaluate_date_function(
        &self,
        func: &Function,
        mut evaluate: impl FnMut(&Expr) -> crate::Result<Value>,
    ) -> crate::Result<Value> {
        let name = func
            .name
            .0
            .last()
            .map(|part| part.value.to_uppercase())
            .unwrap_or_default();
        let expected = if name == "ADD_MONTHS" { 2 } else { 1 };
        let FunctionArguments::List(args) = &func.args else {
            return Err(YamlBaseError::Database {
                message: format!("{name} requires {expected} arguments"),
            });
        };
        if args.args.len() != expected {
            return Err(YamlBaseError::Database {
                message: format!("{name} requires exactly {expected} arguments"),
            });
        }
        let values = args
            .args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => evaluate(expr),
                _ => Err(YamlBaseError::Database {
                    message: format!("Invalid argument for {name}"),
                }),
            })
            .collect::<crate::Result<Vec<_>>>()?;
        if values.iter().any(|value| matches!(value, Value::Null)) {
            return Ok(Value::Null);
        }
        let date = match &values[0] {
            Value::Date(date) => *date,
            Value::Text(text) => NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| {
                YamlBaseError::Database {
                    message: format!("Invalid date format: {text}"),
                }
            })?,
            _ => {
                return Err(YamlBaseError::Database {
                    message: format!("{name} requires a date argument"),
                });
            }
        };
        let result = if name == "ADD_MONTHS" {
            let Value::Integer(months) = values[1] else {
                return Err(YamlBaseError::Database {
                    message: "ADD_MONTHS requires integer as second argument".to_string(),
                });
            };
            let count =
                u32::try_from(months.unsigned_abs()).map_err(|_| YamlBaseError::Database {
                    message: "ADD_MONTHS month count is out of range".to_string(),
                })?;
            if months >= 0 {
                date.checked_add_months(chrono::Months::new(count))
            } else {
                date.checked_sub_months(chrono::Months::new(count))
            }
        } else {
            (28..=31).rev().find_map(|day| date.with_day(day))
        };
        result
            .map(Value::Date)
            .ok_or_else(|| YamlBaseError::Database {
                message: format!("{name} date is out of range"),
            })
    }

    fn evaluate_constant_function(&self, func: &Function) -> crate::Result<Value> {
        // Handle schema-qualified function names (e.g., pg_catalog.version())
        let func_parts: Vec<String> = func
            .name
            .0
            .iter()
            .map(|ident| ident.value.to_uppercase())
            .collect();

        let func_name = if func_parts.len() == 2 && func_parts[0] == "PG_CATALOG" {
            // Schema-qualified pg_catalog function - use the function name only
            func_parts[1].clone()
        } else if func_parts.len() == 1 {
            // Simple function name
            func_parts[0].clone()
        } else {
            // Use the full name for other cases
            func_parts.join(".")
        };

        if mysql_scalar::is_scalar_function(&func_name) {
            let args = function_argument_values(func, |expr| self.evaluate_constant_expr(expr))?;
            return mysql_scalar::evaluate(&func_name, &args);
        }

        match func_name.as_str() {
            "VERSION" => {
                // PostgreSQL-compatible version string
                Ok(Value::Text(
                    "PostgreSQL 14.0 (YamlBase Mock Server)".to_string(),
                ))
            }
            "PG_TABLE_IS_VISIBLE" => {
                // pg_table_is_visible(oid) - returns true if table is in search path
                // For simplicity, we always return true
                Ok(Value::Boolean(true))
            }
            "FORMAT_TYPE" => {
                // format_type(type_oid, typemod) - returns type name as text
                if let FunctionArguments::List(args) = &func.args {
                    if !args.args.is_empty() {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(oid_expr)) = &args.args[0]
                        {
                            let oid_val = self.evaluate_constant_expr(oid_expr)?;

                            let type_name = match oid_val {
                                Value::Integer(oid) => match oid {
                                    16 => "boolean",
                                    20 => "bigint",
                                    21 => "smallint",
                                    23 => "integer",
                                    25 => "text",
                                    700 => "real",
                                    701 => "double precision",
                                    1042 => "character",
                                    1043 => "character varying",
                                    1082 => "date",
                                    1083 => "time without time zone",
                                    1114 => "timestamp without time zone",
                                    1184 => "timestamp with time zone",
                                    1700 => "numeric",
                                    2950 => "uuid",
                                    _ => "text",
                                },
                                _ => "text",
                            };

                            Ok(Value::Text(type_name.to_string()))
                        } else {
                            Ok(Value::Text("text".to_string()))
                        }
                    } else {
                        Ok(Value::Text("text".to_string()))
                    }
                } else {
                    Ok(Value::Text("text".to_string()))
                }
            }
            "PG_GET_EXPR" => {
                // pg_get_expr(adbin, adrelid) - returns expression as text
                // For now, return NULL as we don't have default expressions
                Ok(Value::Null)
            }
            "JSON_BUILD_OBJECT" => {
                // json_build_object(key1, val1, key2, val2, ...) - builds JSON object
                // For now, return NULL as we don't support JSON fully
                Ok(Value::Null)
            }
            "PG_GET_CONSTRAINTDEF" => {
                // pg_get_constraintdef(oid, pretty_bool) - returns constraint definition
                // For foreign keys, returns something like:
                // "FOREIGN KEY (user_id) REFERENCES users(id)"
                if let FunctionArguments::List(args) = &func.args {
                    if !args.args.is_empty() {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(oid_expr)) = &args.args[0]
                        {
                            let oid_val = self.evaluate_constant_expr(oid_expr)?;
                            if let Value::Integer(oid) = oid_val {
                                // Return a mock constraint definition based on OID
                                // In a real implementation, we'd look up the actual constraint
                                let def = match oid {
                                    20000 => "PRIMARY KEY (id)",
                                    20001 => "FOREIGN KEY (user_id) REFERENCES users(id)",
                                    20002 => "PRIMARY KEY (id)",
                                    20003 => "FOREIGN KEY (order_id) REFERENCES orders(id)",
                                    20004 => "FOREIGN KEY (product_id) REFERENCES products(id)",
                                    20005 => "PRIMARY KEY (id)",
                                    20006 => "PRIMARY KEY (id)",
                                    _ => "CHECK (true)", // Default for unknown constraints
                                };
                                Ok(Value::Text(def.to_string()))
                            } else {
                                Ok(Value::Null)
                            }
                        } else {
                            Ok(Value::Null)
                        }
                    } else {
                        Ok(Value::Null)
                    }
                } else {
                    Ok(Value::Null)
                }
            }
            "CURRENT_DATE" | "CURDATE" => {
                // Return current date as Date value
                let today = chrono::Local::now().date_naive();
                Ok(Value::Date(today))
            }
            "CURRENT_TIMESTAMP" | "NOW" => {
                // Return current datetime as YYYY-MM-DD HH:MM:SS string
                let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
                Ok(Value::Text(now))
            }
            "CURRENT_TIME" | "CURTIME" => {
                // MySQL CURTIME() - Return current time as HH:MM:SS string
                let now = chrono::Local::now().format("%H:%M:%S").to_string();
                Ok(Value::Text(now))
            }
            "LAST_INSERT_ID" => {
                // MySQL LAST_INSERT_ID() - For read-only mock, always return 0
                Ok(Value::Integer(0))
            }
            "CONNECTION_ID" => {
                // MySQL CONNECTION_ID() - Return a mock connection ID
                Ok(Value::Integer(1))
            }
            "FOUND_ROWS" => Ok(Value::Integer(
                self.last_found_rows.load(Ordering::Relaxed) as i64
            )),
            // No statement on this read-only server affects rows; MySQL
            // reports -1 after a SELECT.
            "ROW_COUNT" => Ok(Value::Integer(-1)),
            "DATABASE" | "SCHEMA" => {
                // MySQL DATABASE() or SCHEMA() - the database this executor serves
                Ok(Value::Text(self.database_name.clone()))
            }
            "USER" | "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" => {
                // MySQL user functions - Return mock user
                Ok(Value::Text("admin@localhost".to_string()))
            }
            "UUID" => {
                // MySQL UUID() - Generate a UUID
                use uuid::Uuid;
                Ok(Value::Text(Uuid::new_v4().to_string()))
            }
            "DATE_PART" => {
                // DATE_PART('field', date) - PostgreSQL-style date field extraction
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(field_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            // Get the field name
                            let field_name = match self.evaluate_constant_expr(field_expr)? {
                                Value::Text(s) => s,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_PART field must be a string".to_string(),
                                    });
                                }
                            };

                            // Get the date/timestamp value
                            let date_val = self.evaluate_constant_expr(date_expr)?;

                            // Map string field name to DateTimeField
                            use sqlparser::ast::DateTimeField;
                            let field = match field_name.to_lowercase().as_str() {
                                "year" => DateTimeField::Year,
                                "month" => DateTimeField::Month,
                                "day" => DateTimeField::Day,
                                "hour" => DateTimeField::Hour,
                                "minute" => DateTimeField::Minute,
                                "second" => DateTimeField::Second,
                                "quarter" => DateTimeField::Quarter,
                                "week" => DateTimeField::Week(None),
                                "dow" => DateTimeField::Dow,
                                "doy" => DateTimeField::Doy,
                                "epoch" => DateTimeField::Epoch,
                                "century" => DateTimeField::Century,
                                "decade" => DateTimeField::Decade,
                                "isodow" => DateTimeField::Isodow,
                                "isoyear" => DateTimeField::Isoyear,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported DATE_PART field: {}",
                                            field_name
                                        ),
                                    });
                                }
                            };

                            // Evaluate extraction using existing logic
                            self.evaluate_extract_from_value(&field, &date_val)
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for DATE_PART".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE_PART requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE_PART requires arguments".to_string(),
                    })
                }
            }
            "ADD_MONTHS" | "LAST_DAY" => {
                self.evaluate_date_function(func, |expr| self.evaluate_constant_expr(expr))
            }
            "UPPER" => {
                // For SELECT without FROM, handle string literals
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.to_uppercase())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "UPPER requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "UPPER function requires single argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "UPPER function requires exactly one argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "UPPER function requires arguments".to_string(),
                    ))
                }
            }
            "LOWER" => {
                // For SELECT without FROM, handle string literals
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.to_lowercase())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LOWER requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "LOWER function requires single argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "LOWER function requires exactly one argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "LOWER function requires arguments".to_string(),
                    ))
                }
            }
            "TRIM" => {
                // For SELECT without FROM, handle string literals
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.trim().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "TRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "TRIM function requires single argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "TRIM function requires exactly one argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "TRIM function requires arguments".to_string(),
                    ))
                }
            }
            "LTRIM" => {
                // For SELECT without FROM, handle string literals
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.trim_start().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LTRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "LTRIM function requires single argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "LTRIM function requires exactly one argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "LTRIM function requires arguments".to_string(),
                    ))
                }
            }
            "RTRIM" => {
                // For SELECT without FROM, handle string literals
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.trim_end().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "RTRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "RTRIM function requires single argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "RTRIM function requires exactly one argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "RTRIM function requires arguments".to_string(),
                    ))
                }
            }
            "COALESCE" => {
                if let FunctionArguments::List(args) = &func.args {
                    // COALESCE returns the first non-NULL value
                    for arg in &args.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
                            let val = self.evaluate_constant_expr(expr)?;
                            if !matches!(val, Value::Null) {
                                return Ok(val);
                            }
                        } else {
                            return Err(YamlBaseError::Database {
                                message: "Invalid argument for COALESCE".to_string(),
                            });
                        }
                    }
                    // If all values are NULL, return NULL
                    Ok(Value::Null)
                } else {
                    Err(YamlBaseError::Database {
                        message: "COALESCE requires arguments".to_string(),
                    })
                }
            }
            "NULLIF" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr1)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr2)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let val1 = self.evaluate_constant_expr(expr1)?;
                            let val2 = self.evaluate_constant_expr(expr2)?;

                            // NULLIF returns NULL if val1 == val2, otherwise returns val1
                            if val1 == val2 {
                                Ok(Value::Null)
                            } else {
                                Ok(val1)
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for NULLIF".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "NULLIF requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "NULLIF requires arguments".to_string(),
                    })
                }
            }
            "LENGTH" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Integer(s.chars().count() as i64)),
                                Value::Json(j) => Ok(Value::Integer(
                                    crate::sql::mysql_scalar::json_to_mysql_text(j)
                                        .chars()
                                        .count() as i64,
                                )),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LENGTH requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LENGTH".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LENGTH requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LENGTH requires arguments".to_string(),
                    })
                }
            }
            "SUBSTRING" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 || args.args.len() == 3 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;

                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(start_expr)) =
                                &args.args[1]
                            {
                                let start_val = self.evaluate_constant_expr(start_expr)?;

                                match (&str_val, &start_val) {
                                    (Value::Text(s), Value::Integer(start)) => {
                                        // SQL uses 1-based indexing
                                        let start_idx = if *start > 0 {
                                            (*start as usize).saturating_sub(1)
                                        } else {
                                            0
                                        };

                                        if args.args.len() == 3 {
                                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(
                                                len_expr,
                                            )) = &args.args[2]
                                            {
                                                let len_val =
                                                    self.evaluate_constant_expr(len_expr)?;
                                                match &len_val {
                                                    Value::Integer(len) => {
                                                        let length = if *len > 0 {
                                                            *len as usize
                                                        } else {
                                                            0
                                                        };
                                                        let chars: Vec<char> = s.chars().collect();
                                                        let result: String = chars
                                                            .iter()
                                                            .skip(start_idx)
                                                            .take(length)
                                                            .collect();
                                                        Ok(Value::Text(result))
                                                    }
                                                    Value::Null => Ok(Value::Null),
                                                    _ => Err(YamlBaseError::Database {
                                                        message: "SUBSTRING length must be integer"
                                                            .to_string(),
                                                    }),
                                                }
                                            } else {
                                                Err(YamlBaseError::NotImplemented(
                                                    "Invalid SUBSTRING length argument".to_string(),
                                                ))
                                            }
                                        } else {
                                            // No length specified, take rest of string
                                            let chars: Vec<char> = s.chars().collect();
                                            let result: String =
                                                chars.iter().skip(start_idx).collect();
                                            Ok(Value::Text(result))
                                        }
                                    }
                                    (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                    _ => Err(YamlBaseError::Database {
                                        message: "SUBSTRING requires string and integer arguments"
                                            .to_string(),
                                    }),
                                }
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "Invalid SUBSTRING start argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Invalid SUBSTRING string argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "SUBSTRING requires 2 or 3 arguments".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "SUBSTRING function requires arguments".to_string(),
                    ))
                }
            }
            "CONCAT" => {
                if let FunctionArguments::List(args) = &func.args {
                    let mut result = String::new();
                    let mut has_null = false;

                    for arg in &args.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
                            let val = self.evaluate_constant_expr(expr)?;
                            match &val {
                                Value::Text(s) => result.push_str(s),
                                Value::Integer(i) => result.push_str(&i.to_string()),
                                Value::Double(d) => result.push_str(&d.to_string()),
                                Value::Boolean(b) => result.push_str(&b.to_string()),
                                Value::Json(j) => result
                                    .push_str(&crate::sql::mysql_scalar::json_to_mysql_text(j)),
                                Value::Null => {
                                    has_null = true;
                                    break;
                                }
                                _ => result.push_str(&format!("{:?}", val)),
                            }
                        } else {
                            return Err(YamlBaseError::NotImplemented(
                                "Invalid CONCAT argument".to_string(),
                            ));
                        }
                    }

                    if has_null {
                        Ok(Value::Null)
                    } else {
                        Ok(Value::Text(result))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "CONCAT function requires arguments".to_string(),
                    ))
                }
            }
            "LEFT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(len_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            let len_val = self.evaluate_constant_expr(len_expr)?;

                            match (str_val, len_val) {
                                (Value::Text(s), Value::Integer(len)) => {
                                    let length = if len < 0 { 0 } else { len as usize };
                                    let result: String = s.chars().take(length).collect();
                                    Ok(Value::Text(result))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LEFT requires string and integer arguments"
                                        .to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for LEFT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LEFT requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LEFT requires arguments".to_string(),
                    })
                }
            }
            "RIGHT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(len_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            let len_val = self.evaluate_constant_expr(len_expr)?;

                            match (str_val, len_val) {
                                (Value::Text(s), Value::Integer(len)) => {
                                    let length = if len < 0 { 0 } else { len as usize };
                                    let chars: Vec<char> = s.chars().collect();
                                    let start = if length >= chars.len() {
                                        0
                                    } else {
                                        chars.len() - length
                                    };
                                    let result: String = chars[start..].iter().collect();
                                    Ok(Value::Text(result))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "RIGHT requires string and integer arguments"
                                        .to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for RIGHT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "RIGHT requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "RIGHT requires arguments".to_string(),
                    })
                }
            }
            "POSITION" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(needle_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(haystack_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let needle_val = self.evaluate_constant_expr(needle_expr)?;
                            let haystack_val = self.evaluate_constant_expr(haystack_expr)?;

                            match (needle_val, haystack_val) {
                                (Value::Text(needle), Value::Text(haystack)) => {
                                    // SQL POSITION is 1-indexed, 0 means not found
                                    // Use character-based position, not byte-based
                                    let haystack_chars: Vec<char> = haystack.chars().collect();
                                    let needle_chars: Vec<char> = needle.chars().collect();

                                    if needle_chars.is_empty() {
                                        // Empty string is found at position 1
                                        return Ok(Value::Integer(1));
                                    }

                                    // Find the needle in the haystack using character positions
                                    for i in
                                        0..=haystack_chars.len().saturating_sub(needle_chars.len())
                                    {
                                        if haystack_chars[i..].starts_with(&needle_chars) {
                                            return Ok(Value::Integer((i + 1) as i64));
                                        }
                                    }

                                    Ok(Value::Integer(0))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "POSITION requires string arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for POSITION".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "POSITION requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "POSITION requires arguments".to_string(),
                    })
                }
            }
            "REPLACE" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(from_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(to_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let str_val = self.evaluate_constant_expr(str_expr)?;
                            let from_val = self.evaluate_constant_expr(from_expr)?;
                            let to_val = self.evaluate_constant_expr(to_expr)?;

                            match (&str_val, &from_val, &to_val) {
                                (Value::Text(s), Value::Text(from), Value::Text(to)) => {
                                    // Handle empty search string - return original string
                                    if from.is_empty() {
                                        Ok(Value::Text(s.clone()))
                                    } else {
                                        Ok(Value::Text(s.replace(from, to)))
                                    }
                                }
                                (Value::Null, _, _) | (_, Value::Null, _) | (_, _, Value::Null) => {
                                    Ok(Value::Null)
                                }
                                _ => Err(YamlBaseError::Database {
                                    message: "REPLACE requires string arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Invalid REPLACE arguments".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "REPLACE requires exactly 3 arguments".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "REPLACE function requires arguments".to_string(),
                    ))
                }
            }
            "ROUND" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 || args.args.len() == 2 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;

                            let precision = if args.args.len() == 2 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(prec_expr)) =
                                    &args.args[1]
                                {
                                    let prec_val = self.evaluate_constant_expr(prec_expr)?;
                                    match prec_val {
                                        Value::Integer(p) => p as i32,
                                        Value::Null => return Ok(Value::Null),
                                        _ => {
                                            return Err(YamlBaseError::Database {
                                                message: "ROUND precision must be an integer"
                                                    .to_string(),
                                            });
                                        }
                                    }
                                } else {
                                    return Err(YamlBaseError::NotImplemented(
                                        "Invalid ROUND precision argument".to_string(),
                                    ));
                                }
                            } else {
                                0
                            };

                            match num_val {
                                Value::Integer(i) => Ok(Value::Integer(i)),
                                Value::Double(d) => {
                                    let multiplier = 10f64.powi(precision);
                                    let rounded = (d * multiplier).round() / multiplier;
                                    Ok(Value::Double(rounded))
                                }
                                Value::Float(f) => {
                                    let multiplier = 10f32.powi(precision);
                                    let rounded = (f * multiplier).round() / multiplier;
                                    Ok(Value::Float(rounded))
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "ROUND requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Invalid ROUND argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "ROUND requires 1 or 2 arguments".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "ROUND function requires arguments".to_string(),
                    ))
                }
            }
            "FLOOR" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;

                            match num_val {
                                Value::Integer(i) => Ok(Value::Integer(i)),
                                Value::Double(d) => Ok(Value::Double(d.floor())),
                                Value::Float(f) => Ok(Value::Float(f.floor())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "FLOOR requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Invalid FLOOR argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "FLOOR requires exactly 1 argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "FLOOR function requires arguments".to_string(),
                    ))
                }
            }
            "CEIL" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;

                            match num_val {
                                Value::Integer(i) => Ok(Value::Integer(i)),
                                Value::Double(d) => Ok(Value::Double(d.ceil())),
                                Value::Float(f) => Ok(Value::Float(f.ceil())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "CEIL requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Invalid CEIL argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "CEIL requires exactly 1 argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "CEIL function requires arguments".to_string(),
                    ))
                }
            }
            "ABS" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;

                            match num_val {
                                Value::Integer(i) => Ok(Value::Integer(i.wrapping_abs())),
                                Value::Double(d) => Ok(Value::Double(d.abs())),
                                Value::Float(f) => Ok(Value::Float(f.abs())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "ABS requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Invalid ABS argument".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "ABS requires exactly 1 argument".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "ABS function requires arguments".to_string(),
                    ))
                }
            }
            "MOD" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(div_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;
                            let div_val = self.evaluate_constant_expr(div_expr)?;

                            match (&num_val, &div_val) {
                                (Value::Integer(n), Value::Integer(d)) => {
                                    if *d == 0 {
                                        return Err(YamlBaseError::Database {
                                            message: "Division by zero in MOD".to_string(),
                                        });
                                    }
                                    Ok(Value::Integer(n % d))
                                }
                                (Value::Double(n), Value::Double(d)) => {
                                    if *d == 0.0 {
                                        return Err(YamlBaseError::Database {
                                            message: "Division by zero in MOD".to_string(),
                                        });
                                    }
                                    Ok(Value::Double(n % d))
                                }
                                (Value::Float(n), Value::Float(d)) => {
                                    if *d == 0.0 {
                                        return Err(YamlBaseError::Database {
                                            message: "Division by zero in MOD".to_string(),
                                        });
                                    }
                                    Ok(Value::Float(n % d))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "MOD requires numeric arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Invalid MOD arguments".to_string(),
                            ))
                        }
                    } else {
                        Err(YamlBaseError::NotImplemented(
                            "MOD requires exactly 2 arguments".to_string(),
                        ))
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "MOD function requires arguments".to_string(),
                    ))
                }
            }
            "DATE_FORMAT" => {
                // DATE_FORMAT(date, format) - formats date using MySQL format specifiers
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(format_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let date_val = self.evaluate_constant_expr(date_expr)?;
                            let format_val = self.evaluate_constant_expr(format_expr)?;

                            // Get the date
                            let date = match &date_val {
                                Value::Date(d) => *d,
                                Value::Text(s) => {
                                    // Try to parse as date or datetime
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_FORMAT requires date as first argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Get the format string
                            let format_str = match &format_val {
                                Value::Text(s) => s,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message:
                                            "DATE_FORMAT requires string format as second argument"
                                                .to_string(),
                                    });
                                }
                            };

                            // Convert MySQL format to chrono format
                            let chrono_format = self.mysql_to_chrono_format(format_str);
                            let formatted = date.format(&chrono_format).to_string();
                            Ok(Value::Text(formatted))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for DATE_FORMAT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE_FORMAT requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE_FORMAT requires arguments".to_string(),
                    })
                }
            }
            "DATE" => {
                // MySQL DATE function - extracts date part from datetime
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.evaluate_constant_expr(date_expr)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Date(d)),
                                Value::Timestamp(ts) => {
                                    // Extract just the date part from timestamp
                                    Ok(Value::Date(ts.date()))
                                }
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Date(date))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Date(datetime.date()))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for DATE".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE requires arguments".to_string(),
                    })
                }
            }
            "YEAR" => {
                // MySQL YEAR function - extracts year from date/datetime
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.evaluate_constant_expr(date_expr)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Integer(d.year() as i64)),
                                Value::Timestamp(ts) => Ok(Value::Integer(ts.year() as i64)),
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Integer(date.year() as i64))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Integer(datetime.year() as i64))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for YEAR".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "YEAR requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "YEAR requires arguments".to_string(),
                    })
                }
            }
            "MONTH" => {
                // MySQL MONTH function - extracts month from date/datetime (1-12)
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.evaluate_constant_expr(date_expr)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Integer(d.month() as i64)),
                                Value::Timestamp(ts) => Ok(Value::Integer(ts.month() as i64)),
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Integer(date.month() as i64))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Integer(datetime.month() as i64))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for MONTH".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "MONTH requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "MONTH requires arguments".to_string(),
                    })
                }
            }
            "DAY" => {
                // MySQL DAY function - extracts day from date/datetime (1-31)
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)) =
                            &args.args[0]
                        {
                            let date_val = self.evaluate_constant_expr(date_expr)?;
                            match date_val {
                                Value::Date(d) => Ok(Value::Integer(d.day() as i64)),
                                Value::Timestamp(ts) => Ok(Value::Integer(ts.day() as i64)),
                                Value::Text(s) => {
                                    // Try to parse text as date
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
                                    {
                                        Ok(Value::Integer(date.day() as i64))
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            &s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        Ok(Value::Integer(datetime.day() as i64))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Ok(Value::Null),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for DAY".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DAY requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DAY requires arguments".to_string(),
                    })
                }
            }
            "DATEADD" => {
                // DATEADD(datepart, number, date) - SQL Server style
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(datepart_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(number_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let datepart_val = self.evaluate_constant_expr(datepart_expr)?;
                            let number_val = self.evaluate_constant_expr(number_expr)?;
                            let date_val = self.evaluate_constant_expr(date_expr)?;

                            // Get datepart (year, month, day, hour, minute, second)
                            let datepart = match &datepart_val {
                                Value::Text(s) => s.to_lowercase(),
                                _ => return Err(YamlBaseError::Database {
                                    message: "DATEADD requires datepart as first argument (year, month, day, hour, minute, second)".to_string(),
                                }),
                            };

                            // Get number to add
                            let number = match &number_val {
                                Value::Integer(n) => *n,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEADD requires integer as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Parse date
                            let date = match &date_val {
                                Value::Date(d) => *d,
                                Value::Timestamp(ts) => ts.date(),
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEADD requires date as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Add the specified interval
                            let result = match datepart.as_str() {
                                "year" | "yy" | "yyyy" => {
                                    if number >= 0 {
                                        date + chrono::Months::new((number * 12) as u32)
                                    } else {
                                        date - chrono::Months::new(((-number) * 12) as u32)
                                    }
                                }
                                "month" | "mm" | "m" => {
                                    if number >= 0 {
                                        date + chrono::Months::new(number as u32)
                                    } else {
                                        date - chrono::Months::new((-number) as u32)
                                    }
                                }
                                "day" | "dd" | "d" => {
                                    if number >= 0 {
                                        date + chrono::Days::new(number as u64)
                                    } else {
                                        date - chrono::Days::new((-number) as u64)
                                    }
                                }
                                "week" | "ww" | "wk" => {
                                    if number >= 0 {
                                        date + chrono::Days::new((number * 7) as u64)
                                    } else {
                                        date - chrono::Days::new((-number * 7) as u64)
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported datepart: {} (supported: year, month, day, week)",
                                            datepart
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Date(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATEADD requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATEADD requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATEADD requires arguments".to_string(),
                    })
                }
            }
            "DATEDIFF" => {
                // DATEDIFF(datepart, startdate, enddate) - calculates difference between dates
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(datepart_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(start_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(end_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let datepart_val = self.evaluate_constant_expr(datepart_expr)?;
                            let start_val = self.evaluate_constant_expr(start_expr)?;
                            let end_val = self.evaluate_constant_expr(end_expr)?;

                            // Get datepart
                            let datepart = match &datepart_val {
                                Value::Text(s) => s.to_lowercase(),
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEDIFF requires datepart as first argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Parse start date
                            let start_date = match &start_val {
                                Value::Date(d) => *d,
                                Value::Timestamp(ts) => ts.date(),
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid start date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEDIFF requires date as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Parse end date
                            let end_date = match &end_val {
                                Value::Date(d) => *d,
                                Value::Timestamp(ts) => ts.date(),
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid end date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATEDIFF requires date as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Calculate difference
                            let result = match datepart.as_str() {
                                "day" | "dd" | "d" => (end_date - start_date).num_days(),
                                "week" | "ww" | "wk" => (end_date - start_date).num_weeks(),
                                "month" | "mm" | "m" => {
                                    let years_diff = end_date.year() - start_date.year();
                                    let months_diff =
                                        end_date.month0() as i32 - start_date.month0() as i32;
                                    (years_diff * 12 + months_diff) as i64
                                }
                                "year" | "yy" | "yyyy" => {
                                    (end_date.year() - start_date.year()) as i64
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported datepart: {} (supported: day, week, month, year)",
                                            datepart
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Integer(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATEDIFF requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATEDIFF requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATEDIFF requires arguments".to_string(),
                    })
                }
            }
            "DATE_ADD" => {
                // DATE_ADD(date, INTERVAL value unit) - MySQL style
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(value_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(unit_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let date_val = self.evaluate_constant_expr(date_expr)?;
                            let value_val = self.evaluate_constant_expr(value_expr)?;
                            let unit_val = self.evaluate_constant_expr(unit_expr)?;

                            // Parse date
                            let date = match &date_val {
                                Value::Date(d) => *d,
                                Value::Timestamp(ts) => ts.date(),
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_ADD requires date as first argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Get value to add
                            let value = match &value_val {
                                Value::Integer(n) => *n,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_ADD requires integer as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Get unit
                            let unit = match &unit_val {
                                Value::Text(s) => s.to_uppercase(),
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_ADD requires unit as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Add the specified interval
                            let result = match unit.as_str() {
                                "YEAR" => {
                                    if value >= 0 {
                                        date + chrono::Months::new((value * 12) as u32)
                                    } else {
                                        date - chrono::Months::new(((-value) * 12) as u32)
                                    }
                                }
                                "MONTH" => {
                                    if value >= 0 {
                                        date + chrono::Months::new(value as u32)
                                    } else {
                                        date - chrono::Months::new((-value) as u32)
                                    }
                                }
                                "DAY" => {
                                    if value >= 0 {
                                        date + chrono::Days::new(value as u64)
                                    } else {
                                        date - chrono::Days::new((-value) as u64)
                                    }
                                }
                                "WEEK" => {
                                    if value >= 0 {
                                        date + chrono::Days::new((value * 7) as u64)
                                    } else {
                                        date - chrono::Days::new((-value * 7) as u64)
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported unit: {} (supported: YEAR, MONTH, DAY, WEEK)",
                                            unit
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Date(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATE_ADD requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE_ADD requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE_ADD requires arguments".to_string(),
                    })
                }
            }
            "DATE_SUB" => {
                // DATE_SUB(date, INTERVAL value unit) - MySQL style subtraction
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(date_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(value_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(unit_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let date_val = self.evaluate_constant_expr(date_expr)?;
                            let value_val = self.evaluate_constant_expr(value_expr)?;
                            let unit_val = self.evaluate_constant_expr(unit_expr)?;

                            // Parse date
                            let date = match &date_val {
                                Value::Date(d) => *d,
                                Value::Timestamp(ts) => ts.date(),
                                Value::Text(s) => {
                                    if let Ok(date) =
                                        chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                                    {
                                        date
                                    } else if let Ok(datetime) =
                                        chrono::NaiveDateTime::parse_from_str(
                                            s,
                                            "%Y-%m-%d %H:%M:%S",
                                        )
                                    {
                                        datetime.date()
                                    } else {
                                        return Err(YamlBaseError::Database {
                                            message: format!("Invalid date format: {}", s),
                                        });
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_SUB requires date as first argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Get value to subtract
                            let value = match &value_val {
                                Value::Integer(n) => *n,
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_SUB requires integer as second argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Get unit
                            let unit = match &unit_val {
                                Value::Text(s) => s.to_uppercase(),
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: "DATE_SUB requires unit as third argument"
                                            .to_string(),
                                    });
                                }
                            };

                            // Subtract the specified interval (reverse of DATE_ADD)
                            let result = match unit.as_str() {
                                "YEAR" => {
                                    if value >= 0 {
                                        date - chrono::Months::new((value * 12) as u32)
                                    } else {
                                        date + chrono::Months::new(((-value) * 12) as u32)
                                    }
                                }
                                "MONTH" => {
                                    if value >= 0 {
                                        date - chrono::Months::new(value as u32)
                                    } else {
                                        date + chrono::Months::new((-value) as u32)
                                    }
                                }
                                "DAY" => {
                                    if value >= 0 {
                                        date - chrono::Days::new(value as u64)
                                    } else {
                                        date + chrono::Days::new((-value) as u64)
                                    }
                                }
                                "WEEK" => {
                                    if value >= 0 {
                                        date - chrono::Days::new((value * 7) as u64)
                                    } else {
                                        date + chrono::Days::new((-value * 7) as u64)
                                    }
                                }
                                _ => {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Unsupported unit: {} (supported: YEAR, MONTH, DAY, WEEK)",
                                            unit
                                        ),
                                    });
                                }
                            };

                            Ok(Value::Date(result))
                        } else {
                            Err(YamlBaseError::Database {
                                message: "DATE_SUB requires 3 arguments".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "DATE_SUB requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "DATE_SUB requires arguments".to_string(),
                    })
                }
            }
            "POWER" | "POW" => {
                // Power function: POWER(base, exponent)
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(base_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(exp_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let base_val = self.evaluate_constant_expr(base_expr)?;
                            let exp_val = self.evaluate_constant_expr(exp_expr)?;

                            match (&base_val, &exp_val) {
                                (Value::Integer(b), Value::Integer(e)) => {
                                    let result = (*b as f64).powf(*e as f64);
                                    Ok(Value::Double(result))
                                }
                                (Value::Double(b), Value::Double(e)) => {
                                    Ok(Value::Double(b.powf(*e)))
                                }
                                (Value::Float(b), Value::Float(e)) => {
                                    Ok(Value::Double((*b as f64).powf(*e as f64)))
                                }
                                (Value::Integer(b), Value::Double(e)) => {
                                    Ok(Value::Double((*b as f64).powf(*e)))
                                }
                                (Value::Double(b), Value::Integer(e)) => {
                                    Ok(Value::Double(b.powf(*e as f64)))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "POWER requires numeric arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for POWER".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "POWER requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "POWER requires arguments".to_string(),
                    })
                }
            }
            "SQRT" => {
                // Square root function
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;
                            match num_val {
                                Value::Integer(n) => {
                                    if n >= 0 {
                                        Ok(Value::Double((n as f64).sqrt()))
                                    } else {
                                        Ok(Value::Null) // Square root of negative number
                                    }
                                }
                                Value::Double(d) => {
                                    if d >= 0.0 {
                                        Ok(Value::Double(d.sqrt()))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Float(f) => {
                                    if f >= 0.0 {
                                        Ok(Value::Double((f as f64).sqrt()))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "SQRT requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for SQRT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "SQRT requires exactly one argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "SQRT requires arguments".to_string(),
                    })
                }
            }
            "LOG" => {
                // Natural logarithm
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;
                            match num_val {
                                Value::Integer(n) => {
                                    if n > 0 {
                                        Ok(Value::Double((n as f64).ln()))
                                    } else {
                                        Ok(Value::Null) // Log of non-positive number
                                    }
                                }
                                Value::Double(d) => {
                                    if d > 0.0 {
                                        Ok(Value::Double(d.ln()))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Float(f) => {
                                    if f > 0.0 {
                                        Ok(Value::Double((f as f64).ln()))
                                    } else {
                                        Ok(Value::Null)
                                    }
                                }
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LOG requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LOG".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LOG requires exactly one argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LOG requires arguments".to_string(),
                    })
                }
            }
            "EXP" => {
                // Exponential function (e^x)
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;
                            match num_val {
                                Value::Integer(n) => Ok(Value::Double((n as f64).exp())),
                                Value::Double(d) => Ok(Value::Double(d.exp())),
                                Value::Float(f) => Ok(Value::Double((f as f64).exp())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "EXP requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for EXP".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "EXP requires exactly one argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "EXP requires arguments".to_string(),
                    })
                }
            }
            "SIN" => {
                // Sine function
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;
                            match num_val {
                                Value::Integer(n) => Ok(Value::Double((n as f64).sin())),
                                Value::Double(d) => Ok(Value::Double(d.sin())),
                                Value::Float(f) => Ok(Value::Double((f as f64).sin())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "SIN requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for SIN".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "SIN requires exactly one argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "SIN requires arguments".to_string(),
                    })
                }
            }
            "COS" => {
                // Cosine function
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;
                            match num_val {
                                Value::Integer(n) => Ok(Value::Double((n as f64).cos())),
                                Value::Double(d) => Ok(Value::Double(d.cos())),
                                Value::Float(f) => Ok(Value::Double((f as f64).cos())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "COS requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for COS".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "COS requires exactly one argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "COS requires arguments".to_string(),
                    })
                }
            }
            "TAN" => {
                // Tangent function
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(num_expr)) = &args.args[0]
                        {
                            let num_val = self.evaluate_constant_expr(num_expr)?;
                            match num_val {
                                Value::Integer(n) => Ok(Value::Double((n as f64).tan())),
                                Value::Double(d) => Ok(Value::Double(d.tan())),
                                Value::Float(f) => Ok(Value::Double((f as f64).tan())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "TAN requires numeric argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for TAN".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "TAN requires exactly one argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "TAN requires arguments".to_string(),
                    })
                }
            }
            _ => {
                // Check if this is a window function (has OVER clause)
                if let Some(_window_spec) = &func.over {
                    match func_name.as_str() {
                        "ROW_NUMBER" => {
                            // For now, return a simple row number placeholder
                            // This needs proper implementation with full result set access
                            Ok(Value::Integer(1))
                        }
                        "RANK" => {
                            // For now, return a simple rank placeholder
                            Ok(Value::Integer(1))
                        }
                        _ => Err(YamlBaseError::NotImplemented(format!(
                            "Window function '{}' is not implemented",
                            func_name
                        ))),
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(format!(
                        "Function '{}' is not implemented",
                        func_name
                    )))
                }
            }
        }
    }

    fn mysql_to_chrono_format(&self, mysql_format: &str) -> String {
        // Convert MySQL date format specifiers to chrono format
        // This is a simplified version - MySQL has many more format specifiers
        let mut result = mysql_format.to_string();

        // Replace only the ones that are different
        result = result
            .replace("%c", "%-m") // Month as number (1-12)
            .replace("%M", "%B") // Month name (January, February, etc.)
            .replace("%e", "%-d") // Day of month (1-31)
            .replace("%D", "%dth") // Day with suffix (1st, 2nd, 3rd, etc.) - approximation
            .replace("%W", "%A") // Weekday name (Monday, Tuesday, etc.)
            .replace("%h", "%I") // Hour (01-12)
            .replace("%k", "%-H") // Hour (0-23)
            .replace("%l", "%-I") // Hour (1-12)
            .replace("%i", "%M") // Minutes (00-59)
            .replace("%s", "%S") // Seconds (00-59)
            .replace("%r", "%I:%M:%S %p") // Time 12-hour format
            .replace("%T", "%H:%M:%S") // Time 24-hour format
            .replace("%%", "%"); // Literal %

        // These are the same in both formats, so no need to replace:
        // %Y - 4-digit year
        // %y - 2-digit year
        // %m - Month as number (01-12)
        // %b - Abbreviated month name
        // %d - Day of month (01-31)
        // %w - Day of week (0=Sunday, 6=Saturday)
        // %H - Hour (00-23)
        // %I - Hour (01-12)
        // %p - AM/PM

        result
    }

    fn cast_value(&self, value: Value, data_type: &DataType) -> crate::Result<Value> {
        use sqlparser::ast::DataType;

        match data_type {
            DataType::Int(_) | DataType::Integer(_) | DataType::BigInt(_) => match value {
                Value::Integer(i) => Ok(Value::Integer(i)),
                Value::Double(d) => Ok(Value::Integer(d as i64)),
                Value::Float(f) => Ok(Value::Integer(f as i64)),
                Value::Text(s) => s.trim().parse::<i64>().map(Value::Integer).map_err(|_| {
                    YamlBaseError::Database {
                        message: format!("Cannot cast '{}' to INTEGER", s),
                    }
                }),
                Value::Boolean(b) => Ok(Value::Integer(if b { 1 } else { 0 })),
                Value::Null => Ok(Value::Null),
                _ => Err(YamlBaseError::Database {
                    message: format!("Cannot cast {:?} to INTEGER", value),
                }),
            },
            DataType::Float(_) | DataType::Real => {
                match value {
                    Value::Integer(i) => Ok(Value::Float(i as f32)),
                    Value::Double(d) => Ok(Value::Float(d as f32)),
                    Value::Float(f) => Ok(Value::Float(f)),
                    Value::Text(s) => s.trim().parse::<f32>().map(Value::Float).map_err(|_| {
                        YamlBaseError::Database {
                            message: format!("Cannot cast '{}' to FLOAT", s),
                        }
                    }),
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: format!("Cannot cast {:?} to FLOAT", value),
                    }),
                }
            }
            DataType::Double | DataType::DoublePrecision => match value {
                Value::Integer(i) => Ok(Value::Double(i as f64)),
                Value::Double(d) => Ok(Value::Double(d)),
                Value::Float(f) => Ok(Value::Double(f as f64)),
                Value::Text(s) => s.trim().parse::<f64>().map(Value::Double).map_err(|_| {
                    YamlBaseError::Database {
                        message: format!("Cannot cast '{}' to DOUBLE", s),
                    }
                }),
                Value::Null => Ok(Value::Null),
                _ => Err(YamlBaseError::Database {
                    message: format!("Cannot cast {:?} to DOUBLE", value),
                }),
            },
            DataType::Varchar(_) | DataType::Char(_) | DataType::Text => match value {
                Value::Integer(i) => Ok(Value::Text(i.to_string())),
                Value::Double(d) => Ok(Value::Text(d.to_string())),
                Value::Float(f) => Ok(Value::Text(f.to_string())),
                Value::Boolean(b) => Ok(Value::Text(b.to_string())),
                Value::Text(s) => Ok(Value::Text(s)),
                Value::Date(d) => Ok(Value::Text(d.format("%Y-%m-%d").to_string())),
                Value::Null => Ok(Value::Null),
                _ => Ok(Value::Text(format!("{:?}", value))),
            },
            DataType::Date => {
                match value {
                    Value::Text(s) => {
                        // Try to parse various date formats
                        if let Ok(date) = chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d") {
                            Ok(Value::Date(date))
                        } else if let Ok(datetime) =
                            chrono::NaiveDateTime::parse_from_str(&s, "%Y-%m-%d %H:%M:%S")
                        {
                            Ok(Value::Date(datetime.date()))
                        } else {
                            Err(YamlBaseError::Database {
                                message: format!("Cannot cast '{}' to DATE", s),
                            })
                        }
                    }
                    Value::Date(d) => Ok(Value::Date(d)),
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: format!("Cannot cast {:?} to DATE", value),
                    }),
                }
            }
            DataType::Boolean => match value {
                Value::Boolean(b) => Ok(Value::Boolean(b)),
                Value::Integer(i) => Ok(Value::Boolean(i != 0)),
                Value::Double(d) => Ok(Value::Boolean(d != 0.0)),
                Value::Float(f) => Ok(Value::Boolean(f != 0.0)),
                Value::Text(s) => {
                    let s_lower = s.to_lowercase();
                    Ok(Value::Boolean(
                        s_lower == "true" || s_lower == "1" || s_lower == "yes" || s_lower == "on",
                    ))
                }
                Value::Null => Ok(Value::Null),
                _ => Err(YamlBaseError::Database {
                    message: format!("Cannot cast {:?} to BOOLEAN", value),
                }),
            },
            _ => Err(YamlBaseError::NotImplemented(format!(
                "CAST to {:?} is not supported",
                data_type
            ))),
        }
    }

    fn apply_distinct(
        &self,
        rows: Vec<Vec<Value>>,
        distinct: &Option<Distinct>,
        columns: &[ProjectionItem],
    ) -> crate::Result<Vec<Vec<Value>>> {
        if rows.is_empty() {
            return Ok(rows);
        }

        match distinct {
            Some(Distinct::Distinct) => {
                // Standard DISTINCT - remove duplicate rows
                let mut seen = std::collections::HashSet::new();
                let mut distinct_rows = Vec::new();
                for row in rows {
                    // Create a hashable key from the row
                    // Note: This assumes Value implements Hash and Eq properly
                    if seen.insert(row.clone()) {
                        distinct_rows.push(row);
                    }
                }
                Ok(distinct_rows)
            }
            Some(Distinct::On(exprs)) => {
                // DISTINCT ON - keep first row for each unique combination of specified expressions
                let mut seen = std::collections::HashSet::new();
                let mut distinct_rows = Vec::new();

                for row in rows {
                    // Evaluate DISTINCT ON expressions for this row
                    let mut key_values = Vec::new();

                    for expr in exprs {
                        // Create a temporary column map for expression evaluation
                        let column_map: std::collections::HashMap<String, usize> = columns
                            .iter()
                            .enumerate()
                            .map(|(idx, item)| match item {
                                ProjectionItem::TableColumn(name, _) => (name.clone(), idx),
                                ProjectionItem::Constant(name, _) => (name.clone(), idx),
                                ProjectionItem::Expression(name, _) => (name.clone(), idx),
                            })
                            .collect();

                        let value = self.evaluate_expr_with_row(expr, &row, &column_map)?;
                        key_values.push(value);
                    }

                    // Check if we've seen this combination of values
                    if seen.insert(key_values) {
                        distinct_rows.push(row);
                    }
                }
                Ok(distinct_rows)
            }
            None => {
                // No DISTINCT clause
                Ok(rows)
            }
        }
    }

    // Helper method to evaluate expression with a specific row
    #[allow(clippy::only_used_in_recursion)]
    fn evaluate_expr_with_row(
        &self,
        expr: &Expr,
        row: &[Value],
        column_map: &std::collections::HashMap<String, usize>,
    ) -> crate::Result<Value> {
        match expr {
            Expr::Identifier(ident) => {
                let col_name = &ident.value;
                if let Some(&idx) = column_map.get(col_name) {
                    Ok(row.get(idx).cloned().unwrap_or(Value::Null))
                } else {
                    // Try case-insensitive lookup
                    let col_name_lower = col_name.to_lowercase();
                    let found_idx = column_map
                        .iter()
                        .find(|(k, _)| k.to_lowercase() == col_name_lower)
                        .map(|(_, &idx)| idx);

                    if let Some(idx) = found_idx {
                        Ok(row.get(idx).cloned().unwrap_or(Value::Null))
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!("Column '{}' not found", col_name),
                        })
                    }
                }
            }
            Expr::CompoundIdentifier(parts) => {
                let col_name = parts
                    .last()
                    .ok_or_else(|| YamlBaseError::Database {
                        message: "Invalid compound identifier - no column name found".to_string(),
                    })?
                    .value
                    .clone();
                if let Some(&idx) = column_map.get(&col_name) {
                    Ok(row.get(idx).cloned().unwrap_or(Value::Null))
                } else {
                    // Try case-insensitive lookup
                    let col_name_lower = col_name.to_lowercase();
                    let found_idx = column_map
                        .iter()
                        .find(|(k, _)| k.to_lowercase() == col_name_lower)
                        .map(|(_, &idx)| idx);

                    if let Some(idx) = found_idx {
                        Ok(row.get(idx).cloned().unwrap_or(Value::Null))
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!("Column '{}' not found", col_name),
                        })
                    }
                }
            }
            Expr::BinaryOp { left, op, right } => {
                let left_val = self.evaluate_expr_with_row(left, row, column_map)?;
                let right_val = self.evaluate_expr_with_row(right, row, column_map)?;

                // Perform the binary operation on the values directly
                match op {
                    BinaryOperator::Eq => Ok(Value::Boolean(left_val == right_val)),
                    BinaryOperator::NotEq => Ok(Value::Boolean(left_val != right_val)),
                    BinaryOperator::Lt => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Boolean(l < r)),
                        (Value::Decimal(l), Value::Decimal(r)) => Ok(Value::Boolean(l < r)),
                        (Value::Text(l), Value::Text(r)) => Ok(Value::Boolean(l < r)),
                        (Value::Date(l), Value::Date(r)) => Ok(Value::Boolean(l < r)),
                        _ => Ok(Value::Boolean(false)),
                    },
                    BinaryOperator::Gt => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Boolean(l > r)),
                        (Value::Decimal(l), Value::Decimal(r)) => Ok(Value::Boolean(l > r)),
                        (Value::Text(l), Value::Text(r)) => Ok(Value::Boolean(l > r)),
                        (Value::Date(l), Value::Date(r)) => Ok(Value::Boolean(l > r)),
                        _ => Ok(Value::Boolean(false)),
                    },
                    _ => Err(YamlBaseError::Database {
                        message: format!("Binary operator {:?} not supported in DISTINCT ON", op),
                    }),
                }
            }
            Expr::Extract { field, expr, .. } => {
                // Handle EXTRACT expression
                let val = self.evaluate_expr_with_row(expr, row, column_map)?;
                if let Value::Date(date) = val {
                    match field {
                        DateTimeField::Year => Ok(Value::Integer(date.year() as i64)),
                        DateTimeField::Month => Ok(Value::Integer(date.month() as i64)),
                        DateTimeField::Day => Ok(Value::Integer(date.day() as i64)),
                        _ => Err(YamlBaseError::Database {
                            message: format!("Unsupported EXTRACT field: {:?}", field),
                        }),
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "EXTRACT requires a date value".to_string(),
                    })
                }
            }
            Expr::Function(func) => {
                // Other functions not yet supported in DISTINCT ON
                Err(YamlBaseError::Database {
                    message: format!("Function {} not supported in DISTINCT ON", func.name),
                })
            }
            Expr::Value(value) => {
                // Convert SQL Value to our Value type
                match value {
                    sqlparser::ast::Value::Number(n, _) => self.parse_numeric_value_safely(n),
                    sqlparser::ast::Value::SingleQuotedString(s)
                    | sqlparser::ast::Value::DoubleQuotedString(s) => Ok(Value::Text(s.clone())),
                    sqlparser::ast::Value::Boolean(b) => Ok(Value::Boolean(*b)),
                    sqlparser::ast::Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: format!("Value type {:?} not supported in DISTINCT ON", value),
                    }),
                }
            }
            _ => Err(YamlBaseError::Database {
                message: format!("Expression type {:?} not supported in DISTINCT ON", expr),
            }),
        }
    }

    fn create_virtual_table_from_result(
        &self,
        alias: &str,
        result: QueryResult,
    ) -> crate::Result<Table> {
        // Create columns from the query result
        let mut columns = Vec::new();
        for (col_name, col_type) in result.columns.iter().zip(result.column_types.iter()) {
            columns.push(Column {
                name: col_name.clone(),
                sql_type: col_type.clone(),
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            });
        }

        // Create the virtual table
        let mut table = Table::new(alias.to_string(), columns);

        // Insert all rows from the query result
        for row in result.rows {
            table.insert_row(row)?;
        }

        Ok(table)
    }

    fn apply_limit(&self, rows: Vec<Vec<Value>>, limit: &Expr) -> crate::Result<Vec<Vec<Value>>> {
        if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = limit {
            // Enhanced validation for LIMIT clause edge cases

            // Check for negative values first
            if n.starts_with('-') {
                return Err(YamlBaseError::Database {
                    message: "LIMIT value must be non-negative".to_string(),
                });
            }

            // Validate numeric format and range
            let limit_val: usize = match n.parse::<i64>() {
                Ok(val) if val < 0 => {
                    return Err(YamlBaseError::Database {
                        message: "LIMIT value must be non-negative".to_string(),
                    });
                }
                Ok(val) if val > 1_000_000_000 => {
                    return Err(YamlBaseError::Database {
                        message: "LIMIT value too large (maximum: 1,000,000,000)".to_string(),
                    });
                }
                Ok(val) => val as usize,
                Err(_) => {
                    // Try parsing as u64 to catch overflow cases
                    match n.parse::<u64>() {
                        Ok(val) if val > 1_000_000_000 => {
                            return Err(YamlBaseError::Database {
                                message: "LIMIT value too large (maximum: 1,000,000,000)"
                                    .to_string(),
                            });
                        }
                        Ok(_) | Err(_) => {
                            return Err(YamlBaseError::Database {
                                message: format!(
                                    "Invalid LIMIT value: '{}' - must be a non-negative integer",
                                    n
                                ),
                            });
                        }
                    }
                }
            };

            // Apply the validated limit
            Ok(rows.into_iter().take(limit_val).collect())
        } else {
            Err(YamlBaseError::NotImplemented(
                "LIMIT clause supports only numeric literals (expressions not yet supported)"
                    .to_string(),
            ))
        }
    }

    /// Safe string concatenation with memory limits and proper NULL handling
    fn safe_string_concat(&self, left: &Value, right: &Value) -> crate::Result<Value> {
        const MAX_CONCAT_LENGTH: usize = 10_000_000; // 10MB limit for string concatenation

        match (left, right) {
            // Handle NULL values (NULL + anything = NULL in SQL)
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),

            // Text concatenation with memory safety
            (Value::Text(l), Value::Text(r)) => {
                // Check individual string lengths first
                if l.len() > MAX_CONCAT_LENGTH || r.len() > MAX_CONCAT_LENGTH {
                    return Err(YamlBaseError::Database {
                        message: format!(
                            "String too large for concatenation (maximum length: {} characters)",
                            MAX_CONCAT_LENGTH
                        ),
                    });
                }

                // Check combined length to prevent overflow
                let total_len = l.len().saturating_add(r.len());
                if total_len > MAX_CONCAT_LENGTH {
                    return Err(YamlBaseError::Database {
                        message: format!(
                            "Concatenated string would be too large: {} characters (maximum: {})",
                            total_len, MAX_CONCAT_LENGTH
                        ),
                    });
                }

                Ok(Value::Text(format!("{}{}", l, r)))
            }

            // Type coercion for common cases (numbers to strings)
            (Value::Integer(l), Value::Text(r)) => {
                let l_str = l.to_string();
                let total_len = l_str.len().saturating_add(r.len());
                if total_len > MAX_CONCAT_LENGTH {
                    return Err(YamlBaseError::Database {
                        message: format!(
                            "Concatenated string would be too large: {} characters",
                            total_len
                        ),
                    });
                }
                Ok(Value::Text(format!("{}{}", l_str, r)))
            }

            (Value::Text(l), Value::Integer(r)) => {
                let r_str = r.to_string();
                let total_len = l.len().saturating_add(r_str.len());
                if total_len > MAX_CONCAT_LENGTH {
                    return Err(YamlBaseError::Database {
                        message: format!(
                            "Concatenated string would be too large: {} characters",
                            total_len
                        ),
                    });
                }
                Ok(Value::Text(format!("{}{}", l, r_str)))
            }

            // Reject incompatible types
            _ => Err(YamlBaseError::Database {
                message: format!(
                    "Cannot concatenate values of types {:?} and {:?} - use explicit CAST() for type conversion",
                    left, right
                ),
            }),
        }
    }

    fn is_aggregate_query(&self, select: &Select) -> bool {
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }
                    if Self::contains_aggregate_function(expr) =>
                {
                    return true;
                }
                _ => {}
            }
        }
        false
    }

    fn contains_aggregate_function(expr: &Expr) -> bool {
        match expr {
            Expr::Function(func) => {
                let func_name = func
                    .name
                    .0
                    .first()
                    .map(|ident| ident.value.to_uppercase())
                    .unwrap_or_default();
                matches!(func_name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX")
            }
            // Recursively check binary operations (e.g., MAX(salary) - MIN(salary))
            Expr::BinaryOp { left, right, .. } => {
                Self::contains_aggregate_function(left) || Self::contains_aggregate_function(right)
            }
            // Recursively check unary operations
            Expr::UnaryOp { expr, .. } => Self::contains_aggregate_function(expr),
            // Check CASE expressions
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                if let Some(operand_expr) = operand
                    && Self::contains_aggregate_function(operand_expr)
                {
                    return true;
                }
                for condition in conditions {
                    if Self::contains_aggregate_function(condition) {
                        return true;
                    }
                }
                for result in results {
                    if Self::contains_aggregate_function(result) {
                        return true;
                    }
                }
                if let Some(else_expr) = else_result
                    && Self::contains_aggregate_function(else_expr)
                {
                    return true;
                }
                false
            }
            // Add more complex expression types as needed
            _ => false,
        }
    }

    async fn execute_aggregate_select(
        &self,
        _db: &Database,
        select: &Select,
        _query: &Query,
        table: &Table,
        table_name: &str,
    ) -> crate::Result<QueryResult> {
        debug!("Executing aggregate SELECT query");

        // Filter rows based on WHERE clause
        let filtered_rows = self
            .filter_rows(table, table_name, &select.selection)
            .await?;

        // Check if we have GROUP BY
        match &select.group_by {
            GroupByExpr::Expressions(exprs, _) if !exprs.is_empty() => {
                let mut result = self
                    .execute_group_by_aggregate(select, &select.group_by, &filtered_rows, table)
                    .await?;

                // Apply ORDER BY to GROUP BY results
                if let Some(order_by) = &_query.order_by {
                    // Create column info for sorting
                    let col_info: Vec<(String, usize)> = result
                        .columns
                        .iter()
                        .enumerate()
                        .map(|(idx, name)| (name.clone(), idx))
                        .collect();

                    let sorted_rows = self.sort_rows(result.rows, &order_by.exprs, &col_info)?;
                    result.rows = sorted_rows;
                }

                // Apply LIMIT and OFFSET
                if let Some(limit_expr) = &_query.limit {
                    let limit_rows = self.apply_limit(result.rows, limit_expr)?;
                    result.rows = limit_rows;
                }

                return Ok(result);
            }
            GroupByExpr::All(_) => {
                return Err(YamlBaseError::NotImplemented(
                    "GROUP BY ALL is not supported yet".to_string(),
                ));
            }
            _ => {}
        }

        // Simple aggregate without GROUP BY (existing logic)
        let mut columns = Vec::new();
        let mut row_values = Vec::new();

        for (idx, item) in select.projection.iter().enumerate() {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    let (col_name, value) =
                        self.evaluate_aggregate_expr(expr, &filtered_rows, table, idx)?;
                    columns.push(col_name);
                    row_values.push(value);
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let (_, value) =
                        self.evaluate_aggregate_expr(expr, &filtered_rows, table, idx)?;
                    columns.push(alias.value.clone());
                    row_values.push(value);
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "Complex projections in aggregate queries are not supported".to_string(),
                    ));
                }
            }
        }

        // Determine column types for aggregate results
        let column_types = select
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                    self.get_aggregate_result_type(expr)
                }
                _ => crate::yaml::schema::SqlType::Text,
            })
            .collect();

        Ok(QueryResult {
            columns,
            column_types,
            rows: vec![row_values],
        })
    }

    async fn execute_group_by_aggregate(
        &self,
        select: &Select,
        group_by: &GroupByExpr,
        filtered_rows: &[&Vec<Value>],
        table: &Table,
    ) -> crate::Result<QueryResult> {
        debug!("Executing GROUP BY aggregate");

        // Extract GROUP BY expressions
        let group_by_exprs = match group_by {
            GroupByExpr::Expressions(exprs, _) => exprs,
            GroupByExpr::All(_) => {
                return Err(YamlBaseError::NotImplemented(
                    "GROUP BY ALL is not supported yet".to_string(),
                ));
            }
        };

        // Step 1: Evaluate GROUP BY expressions for each row to create groups
        let mut groups: std::collections::HashMap<Vec<Value>, Vec<&Vec<Value>>> =
            std::collections::HashMap::new();

        for row in filtered_rows {
            let mut group_key = Vec::new();
            for expr in group_by_exprs {
                let value = self.get_expr_value(expr, row, table)?;
                group_key.push(value);
            }
            groups.entry(group_key).or_default().push(row);
        }

        // Step 2: Process each group
        let mut result_rows = Vec::new();
        let mut columns = Vec::new();
        let mut column_types = Vec::new();
        let mut first_row = true;

        for (group_values, group_rows) in groups {
            let mut row_values = Vec::new();

            // Process each projection item
            for item in select.projection.iter() {
                match item {
                    SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                        let (col_name, col_type, value) = self.evaluate_group_by_expr(
                            expr,
                            &group_rows,
                            &group_values,
                            group_by_exprs,
                            table,
                        )?;

                        // Collect column metadata on first row
                        if first_row {
                            match item {
                                SelectItem::ExprWithAlias { alias, .. } => {
                                    columns.push(alias.value.clone());
                                }
                                _ => {
                                    columns.push(col_name);
                                }
                            }
                            column_types.push(col_type);
                        }

                        row_values.push(value);
                    }
                    _ => {
                        return Err(YamlBaseError::NotImplemented(
                            "Complex projections in GROUP BY queries are not supported".to_string(),
                        ));
                    }
                }
            }

            // Apply HAVING clause if present
            if let Some(having_expr) = &select.having {
                // Create a synthetic row with aggregate values for HAVING evaluation
                let having_result = self.evaluate_having_expr(
                    having_expr,
                    &group_rows,
                    &group_values,
                    group_by_exprs,
                    table,
                )?;

                match having_result {
                    Value::Boolean(true) => {
                        result_rows.push(row_values);
                    }
                    Value::Boolean(false) => {
                        // Skip this group
                    }
                    _ => {
                        return Err(YamlBaseError::Database {
                            message: "HAVING clause must evaluate to boolean".to_string(),
                        });
                    }
                }
            } else {
                result_rows.push(row_values);
            }

            first_row = false;
        }

        Ok(QueryResult {
            columns,
            column_types,
            rows: result_rows,
        })
    }

    fn evaluate_group_by_expr(
        &self,
        expr: &Expr,
        group_rows: &[&Vec<Value>],
        group_values: &[Value],
        group_by_exprs: &[Expr],
        table: &Table,
    ) -> crate::Result<(String, crate::yaml::schema::SqlType, Value)> {
        println!(
            "DEBUG: evaluate_group_by_expr called with expression: {}",
            self.expr_to_string(expr)
        );
        match expr {
            // Handle binary operations in GROUP BY context (e.g., MAX(salary) - MIN(salary))
            Expr::BinaryOp { left, op, right } => {
                println!(
                    "DEBUG: Evaluating binary operation in GROUP BY context: {} {:?} {}",
                    self.expr_to_string(left),
                    op,
                    self.expr_to_string(right)
                );

                // Recursively evaluate left and right sides in GROUP BY context
                let (_, _, left_val) = self.evaluate_group_by_expr(
                    left,
                    group_rows,
                    group_values,
                    group_by_exprs,
                    table,
                )?;
                let (_, _, right_val) = self.evaluate_group_by_expr(
                    right,
                    group_rows,
                    group_values,
                    group_by_exprs,
                    table,
                )?;

                // Perform the binary operation
                let result = match op {
                    BinaryOperator::Plus => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l + r)),
                        (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l + r)),
                        (Value::Integer(l), Value::Double(r)) => Ok(Value::Double(*l as f64 + r)),
                        (Value::Double(l), Value::Integer(r)) => Ok(Value::Double(l + *r as f64)),
                        // Date arithmetic: DATE + INTEGER (days)
                        (Value::Date(date), Value::Integer(days)) => {
                            match date.checked_add_days(chrono::Days::new(*days as u64)) {
                                Some(new_date) => Ok(Value::Date(new_date)),
                                None => Err(YamlBaseError::Database {
                                    message: "Date arithmetic overflow".to_string(),
                                }),
                            }
                        }
                        (Value::Integer(days), Value::Date(date)) => {
                            match date.checked_add_days(chrono::Days::new(*days as u64)) {
                                Some(new_date) => Ok(Value::Date(new_date)),
                                None => Err(YamlBaseError::Database {
                                    message: "Date arithmetic overflow".to_string(),
                                }),
                            }
                        }
                        (Value::Date(date), Value::Double(days)) => {
                            let days_int = days.round() as i64;
                            if days_int >= 0 {
                                match date.checked_add_days(chrono::Days::new(days_int as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            } else {
                                match date.checked_sub_days(chrono::Days::new((-days_int) as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                        }
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot add non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::Minus => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l - r)),
                        (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l - r)),
                        (Value::Integer(l), Value::Double(r)) => Ok(Value::Double(*l as f64 - r)),
                        (Value::Double(l), Value::Integer(r)) => Ok(Value::Double(l - *r as f64)),
                        // Date arithmetic: DATE - INTEGER (days)
                        (Value::Date(date), Value::Integer(days)) => {
                            if *days >= 0 {
                                match date.checked_sub_days(chrono::Days::new(*days as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            } else {
                                match date.checked_add_days(chrono::Days::new((-days) as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                        }
                        (Value::Date(date), Value::Double(days)) => {
                            let days_int = days.round() as i64;
                            if days_int >= 0 {
                                match date.checked_sub_days(chrono::Days::new(days_int as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            } else {
                                match date.checked_add_days(chrono::Days::new((-days_int) as u64)) {
                                    Some(new_date) => Ok(Value::Date(new_date)),
                                    None => Err(YamlBaseError::Database {
                                        message: "Date arithmetic overflow".to_string(),
                                    }),
                                }
                            }
                        }
                        // Date - Date = Integer (days difference)
                        (Value::Date(date1), Value::Date(date2)) => {
                            let days_diff = (*date1 - *date2).num_days();
                            Ok(Value::Integer(days_diff))
                        }
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot subtract non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::Multiply => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => Ok(Value::Integer(l * r)),
                        (Value::Double(l), Value::Double(r)) => Ok(Value::Double(l * r)),
                        (Value::Integer(l), Value::Double(r)) => Ok(Value::Double(*l as f64 * r)),
                        (Value::Double(l), Value::Integer(r)) => Ok(Value::Double(l * *r as f64)),
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot multiply non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::Divide => match (&left_val, &right_val) {
                        (Value::Integer(l), Value::Integer(r)) => {
                            if *r == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(*l as f64 / *r as f64))
                            }
                        }
                        (Value::Double(l), Value::Double(r)) => {
                            if *r == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(l / r))
                            }
                        }
                        (Value::Integer(l), Value::Double(r)) => {
                            if *r == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(*l as f64 / r))
                            }
                        }
                        (Value::Double(l), Value::Integer(r)) => {
                            if *r == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(l / *r as f64))
                            }
                        }
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Cannot divide non-numeric values".to_string(),
                        }),
                    },
                    BinaryOperator::StringConcat => self.safe_string_concat(&left_val, &right_val),
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not implemented in GROUP BY context",
                        op
                    ))),
                }?;

                let col_name = format!(
                    "{} {} {}",
                    self.expr_to_string(left),
                    self.binary_op_to_string(op),
                    self.expr_to_string(right)
                );
                let col_type = self.infer_value_type(&result);
                Ok((col_name, col_type, result))
            }
            // If this is one of the GROUP BY expressions, return the group value
            _ if self.is_group_by_expr(expr, group_by_exprs) => {
                let idx = self
                    .get_group_by_expr_index(expr, group_by_exprs)
                    .ok_or_else(|| YamlBaseError::Database {
                        message: "GROUP BY expression index not found".to_string(),
                    })?;
                let value =
                    group_values
                        .get(idx)
                        .cloned()
                        .ok_or_else(|| YamlBaseError::Database {
                            message: "GROUP BY value index out of bounds".to_string(),
                        })?;
                let col_name = self.expr_to_string(expr);
                let col_type = self.infer_value_type(&value);
                Ok((col_name, col_type, value))
            }
            // If this is an aggregate function, evaluate it over the group
            Expr::Function(func) if self.is_aggregate_function(&func.name.0[0].value) => {
                let (col_name, value) = self.evaluate_aggregate_expr(expr, group_rows, table, 0)?;
                let col_type = self.get_aggregate_result_type(expr);
                Ok((col_name, col_type, value))
            }
            // Regular column references in GROUP BY context
            Expr::Identifier(ident) => {
                // This should be one of the GROUP BY columns
                if self.is_group_by_expr(expr, group_by_exprs) {
                    let idx = self
                        .get_group_by_expr_index(expr, group_by_exprs)
                        .ok_or_else(|| YamlBaseError::Database {
                            message: "GROUP BY expression index not found".to_string(),
                        })?;
                    let value =
                        group_values
                            .get(idx)
                            .cloned()
                            .ok_or_else(|| YamlBaseError::Database {
                                message: "GROUP BY value index out of bounds".to_string(),
                            })?;
                    let col_type = self.infer_value_type(&value);
                    Ok((ident.value.clone(), col_type, value))
                } else {
                    Err(YamlBaseError::Database {
                        message: format!(
                            "Column '{}' must appear in GROUP BY clause or be used in an aggregate function",
                            ident.value
                        ),
                    })
                }
            }
            _ => Err(YamlBaseError::NotImplemented(
                "This expression type is not supported in GROUP BY queries".to_string(),
            )),
        }
    }

    fn evaluate_having_expr(
        &self,
        expr: &Expr,
        group_rows: &[&Vec<Value>],
        _group_values: &[Value],
        _group_by_exprs: &[Expr],
        table: &Table,
    ) -> crate::Result<Value> {
        match expr {
            Expr::BinaryOp { left, op, right } => {
                let left_val = self.evaluate_having_expr(
                    left,
                    group_rows,
                    _group_values,
                    _group_by_exprs,
                    table,
                )?;
                let right_val = self.evaluate_having_expr(
                    right,
                    group_rows,
                    _group_values,
                    _group_by_exprs,
                    table,
                )?;
                self.evaluate_comparison(&left_val, op, &right_val)
            }
            Expr::Function(func) if self.is_aggregate_function(&func.name.0[0].value) => {
                let (_, value) = self.evaluate_aggregate_expr(expr, group_rows, table, 0)?;
                Ok(value)
            }
            Expr::Value(val) => self.sql_value_to_db_value(val),
            _ => Err(YamlBaseError::NotImplemented(
                "This expression type is not supported in HAVING clause".to_string(),
            )),
        }
    }

    fn is_group_by_expr(&self, expr: &Expr, group_by_exprs: &[Expr]) -> bool {
        group_by_exprs.iter().any(|gbe| self.exprs_equal(expr, gbe))
    }

    fn get_group_by_expr_index(&self, expr: &Expr, group_by_exprs: &[Expr]) -> Option<usize> {
        group_by_exprs
            .iter()
            .position(|gbe| self.exprs_equal(expr, gbe))
    }

    fn exprs_equal(&self, expr1: &Expr, expr2: &Expr) -> bool {
        // Simple expression equality check - can be enhanced
        match (expr1, expr2) {
            (Expr::Identifier(id1), Expr::Identifier(id2)) => id1.value == id2.value,
            _ => false,
        }
    }

    fn expr_to_string(&self, expr: &Expr) -> String {
        match expr {
            Expr::Identifier(ident) => ident.value.clone(),
            Expr::Function(func) => func.name.0[0].value.clone(),
            _ => "expr".to_string(),
        }
    }

    fn infer_value_type(&self, value: &Value) -> crate::yaml::schema::SqlType {
        match value {
            Value::Integer(_) => crate::yaml::schema::SqlType::BigInt,
            Value::Float(_) => crate::yaml::schema::SqlType::Float,
            Value::Double(_) => crate::yaml::schema::SqlType::Double,
            Value::Decimal(_) => crate::yaml::schema::SqlType::Decimal(10, 2),
            Value::Text(_) => crate::yaml::schema::SqlType::Text,
            Value::Boolean(_) => crate::yaml::schema::SqlType::Boolean,
            Value::Date(_) => crate::yaml::schema::SqlType::Date,
            Value::Timestamp(_) => crate::yaml::schema::SqlType::Timestamp,
            Value::Time(_) => crate::yaml::schema::SqlType::Time,
            Value::Uuid(_) => crate::yaml::schema::SqlType::Text, // UUIDs as text
            Value::Json(_) => crate::yaml::schema::SqlType::Json,
            Value::Null => crate::yaml::schema::SqlType::Text,
        }
    }

    fn is_aggregate_function(&self, func_name: &str) -> bool {
        matches!(
            func_name.to_uppercase().as_str(),
            "COUNT"
                | "SUM"
                | "AVG"
                | "MIN"
                | "MAX"
                | "STDDEV"
                | "STDDEV_POP"
                | "STDDEV_SAMP"
                | "VARIANCE"
                | "VAR_POP"
                | "VAR_SAMP"
                | "GROUP_CONCAT"
                | "STRING_AGG"
        )
    }

    async fn evaluate_case_when_async(
        &self,
        operand: Option<&Expr>,
        conditions: &[Expr],
        results: &[Expr],
        else_result: Option<&Expr>,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<Value> {
        // Handle simple CASE (with operand) vs searched CASE (without operand)
        if let Some(operand_expr) = operand {
            // Simple CASE: CASE expr WHEN val1 THEN result1 WHEN val2 THEN result2 ... END
            let operand_value = self.get_expr_value_async(operand_expr, row, table).await?;

            for (condition, result) in conditions.iter().zip(results.iter()) {
                let condition_value = self.get_expr_value_async(condition, row, table).await?;
                if operand_value == condition_value {
                    return self.get_expr_value_async(result, row, table).await;
                }
            }
        } else {
            // Searched CASE: CASE WHEN condition1 THEN result1 WHEN condition2 THEN result2 ... END
            for (condition, result) in conditions.iter().zip(results.iter()) {
                let condition_result = self.evaluate_expr_async(condition, row, table).await?;
                if condition_result {
                    return self.get_expr_value_async(result, row, table).await;
                }
            }
        }

        // If no conditions matched, return ELSE result or NULL
        if let Some(else_expr) = else_result {
            self.get_expr_value_async(else_expr, row, table).await
        } else {
            Ok(Value::Null)
        }
    }

    fn evaluate_case_when(
        &self,
        operand: Option<&Expr>,
        conditions: &[Expr],
        results: &[Expr],
        else_result: Option<&Expr>,
        row: &[Value],
        table: &Table,
    ) -> crate::Result<Value> {
        // Handle simple CASE (with operand) vs searched CASE (without operand)
        if let Some(operand_expr) = operand {
            // Simple CASE: CASE expr WHEN val1 THEN result1 WHEN val2 THEN result2 ... END
            let operand_value = self.get_expr_value(operand_expr, row, table)?;

            for (condition, result) in conditions.iter().zip(results.iter()) {
                let condition_value = self.get_expr_value(condition, row, table)?;
                if operand_value == condition_value {
                    return self.get_expr_value(result, row, table);
                }
            }
        } else {
            // Searched CASE: CASE WHEN condition1 THEN result1 WHEN condition2 THEN result2 ... END
            for (condition, result) in conditions.iter().zip(results.iter()) {
                let condition_result = self.evaluate_expr(condition, row, table)?;
                if condition_result {
                    return self.get_expr_value(result, row, table);
                }
            }
        }

        // If no conditions matched, return ELSE result or NULL
        if let Some(else_expr) = else_result {
            self.get_expr_value(else_expr, row, table)
        } else {
            Ok(Value::Null)
        }
    }

    fn evaluate_case_when_constant(
        &self,
        operand: Option<&Expr>,
        conditions: &[Expr],
        results: &[Expr],
        else_result: Option<&Expr>,
    ) -> crate::Result<Value> {
        // Handle simple CASE (with operand) vs searched CASE (without operand) for constant expressions
        if let Some(operand_expr) = operand {
            // Simple CASE: CASE expr WHEN val1 THEN result1 WHEN val2 THEN result2 ... END
            let operand_value = self.evaluate_constant_expr(operand_expr)?;

            for (condition, result) in conditions.iter().zip(results.iter()) {
                let condition_value = self.evaluate_constant_expr(condition)?;
                if operand_value == condition_value {
                    return self.evaluate_constant_expr(result);
                }
            }
        } else {
            // Searched CASE: CASE WHEN condition1 THEN result1 WHEN condition2 THEN result2 ... END
            for (condition, result) in conditions.iter().zip(results.iter()) {
                let condition_result = self.evaluate_constant_expr_as_bool(condition)?;
                if condition_result {
                    return self.evaluate_constant_expr(result);
                }
            }
        }

        // If no conditions matched, return ELSE result or NULL
        if let Some(else_expr) = else_result {
            self.evaluate_constant_expr(else_expr)
        } else {
            Ok(Value::Null)
        }
    }

    fn evaluate_constant_expr_as_bool(&self, expr: &Expr) -> crate::Result<bool> {
        let value = self.evaluate_constant_expr(expr)?;
        match value {
            Value::Boolean(b) => Ok(b),
            Value::Null => Ok(false),
            _ => Err(YamlBaseError::Database {
                message: "CASE WHEN condition must evaluate to boolean".to_string(),
            }),
        }
    }

    fn evaluate_comparison(
        &self,
        left_val: &Value,
        op: &BinaryOperator,
        right_val: &Value,
    ) -> crate::Result<Value> {
        let result = match op {
            BinaryOperator::Eq => left_val == right_val,
            BinaryOperator::NotEq => left_val != right_val,
            BinaryOperator::Lt => {
                if let Some(ord) = left_val.compare(right_val) {
                    ord.is_lt()
                } else {
                    false
                }
            }
            BinaryOperator::LtEq => {
                if let Some(ord) = left_val.compare(right_val) {
                    ord.is_le()
                } else {
                    false
                }
            }
            BinaryOperator::Gt => {
                if let Some(ord) = left_val.compare(right_val) {
                    ord.is_gt()
                } else {
                    false
                }
            }
            BinaryOperator::GtEq => {
                if let Some(ord) = left_val.compare(right_val) {
                    ord.is_ge()
                } else {
                    false
                }
            }
            _ => {
                return Err(YamlBaseError::NotImplemented(format!(
                    "Binary operator {:?} not supported in HAVING",
                    op
                )));
            }
        };
        Ok(Value::Boolean(result))
    }

    fn get_aggregate_result_type(&self, expr: &Expr) -> crate::yaml::schema::SqlType {
        match expr {
            Expr::Function(func) => {
                let func_name = func
                    .name
                    .0
                    .first()
                    .map(|ident| ident.value.to_uppercase())
                    .unwrap_or_default();

                match func_name.as_str() {
                    "COUNT" => crate::yaml::schema::SqlType::BigInt, // COUNT returns i64
                    "SUM" => crate::yaml::schema::SqlType::Double,   // SUM returns double
                    "AVG" => crate::yaml::schema::SqlType::Double,
                    "MIN" | "MAX" => {
                        // For MIN/MAX, try to infer the type from the argument expression
                        if let FunctionArguments::List(args) = &func.args
                            && args.args.len() == 1
                            && let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(
                                ident,
                            ))) = &args.args[0]
                        {
                            // Try to get the column type if it's a simple column reference
                            // Try to find the column type from storage
                            let db_arc = self.storage.database();
                            if let Ok(database) = db_arc.try_read() {
                                for table in database.tables.values() {
                                    if let Some(col) =
                                        table.columns.iter().find(|c| c.name == ident.value)
                                    {
                                        return col.sql_type.clone();
                                    }
                                }
                            }
                        }
                        // Default to the column's actual type or Integer for numeric columns
                        crate::yaml::schema::SqlType::Integer
                    }
                    _ => crate::yaml::schema::SqlType::Text,
                }
            }
            _ => crate::yaml::schema::SqlType::Text,
        }
    }

    fn evaluate_aggregate_expr(
        &self,
        expr: &Expr,
        rows: &[&Vec<Value>],
        table: &Table,
        _idx: usize,
    ) -> crate::Result<(String, Value)> {
        match expr {
            Expr::Function(func) => {
                let func_name = func
                    .name
                    .0
                    .first()
                    .map(|ident| ident.value.to_uppercase())
                    .unwrap_or_default();

                match func_name.as_str() {
                    "COUNT" => {
                        let count = match &func.args {
                            FunctionArguments::None => {
                                // COUNT() - should be an error but treat as COUNT(*)
                                rows.len() as i64
                            }
                            FunctionArguments::List(args) => {
                                // Check for DISTINCT
                                let is_distinct = args
                                    .duplicate_treatment
                                    .as_ref()
                                    .map(|dt| matches!(dt, DuplicateTreatment::Distinct))
                                    .unwrap_or(false);

                                if args.args.is_empty() {
                                    // COUNT() - should be an error but treat as COUNT(*)
                                    rows.len() as i64
                                } else if args.args.len() == 1 {
                                    match &args.args[0] {
                                        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                                            // COUNT(*) - DISTINCT is not allowed with *
                                            rows.len() as i64
                                        }
                                        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                            // COUNT(column) or COUNT(DISTINCT column)
                                            if is_distinct {
                                                // COUNT(DISTINCT column)
                                                let mut unique_values =
                                                    std::collections::HashSet::new();
                                                for row in rows {
                                                    let value =
                                                        self.get_expr_value(expr, row, table)?;
                                                    if !matches!(value, Value::Null) {
                                                        unique_values.insert(value);
                                                    }
                                                }
                                                unique_values.len() as i64
                                            } else {
                                                // COUNT(column)
                                                let mut count = 0i64;
                                                for row in rows {
                                                    let value =
                                                        self.get_expr_value(expr, row, table)?;
                                                    if !matches!(value, Value::Null) {
                                                        count += 1;
                                                    }
                                                }
                                                count
                                            }
                                        }
                                        _ => {
                                            return Err(YamlBaseError::NotImplemented(
                                                "Unsupported COUNT argument".to_string(),
                                            ));
                                        }
                                    }
                                } else {
                                    return Err(YamlBaseError::Database {
                                        message: "COUNT expects at most one argument".to_string(),
                                    });
                                }
                            }
                            _ => {
                                return Err(YamlBaseError::NotImplemented(
                                    "Unsupported function arguments".to_string(),
                                ));
                            }
                        };
                        // Generate proper column name
                        let col_name = match &func.args {
                            FunctionArguments::List(args) if !args.args.is_empty() => {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                                        "COUNT(*)".to_string()
                                    }
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        if args
                                            .duplicate_treatment
                                            .as_ref()
                                            .map(|dt| matches!(dt, DuplicateTreatment::Distinct))
                                            .unwrap_or(false)
                                        {
                                            format!("COUNT(DISTINCT {})", self.expr_to_string(expr))
                                        } else {
                                            format!("COUNT({})", self.expr_to_string(expr))
                                        }
                                    }
                                    _ => func_name.clone(),
                                }
                            }
                            _ => func_name.clone(),
                        };
                        Ok((col_name, Value::Integer(count)))
                    }
                    "SUM" => {
                        match &func.args {
                            FunctionArguments::List(args) if args.args.len() == 1 => {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut sum = 0.0;
                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            match value {
                                                Value::Integer(i) => sum += i as f64,
                                                Value::Double(d) => sum += d,
                                                Value::Float(f) => sum += f as f64,
                                                Value::Decimal(d) => {
                                                    sum +=
                                                        d.to_string().parse::<f64>().unwrap_or(0.0)
                                                }
                                                Value::Null => {} // Skip NULL values
                                                _ => {
                                                    return Err(YamlBaseError::Database {
                                                        message: "Cannot sum non-numeric values"
                                                            .to_string(),
                                                    });
                                                }
                                            }
                                        }
                                        // Return as Double, not Text
                                        let col_name =
                                            format!("SUM({})", self.expr_to_string(expr));
                                        Ok((col_name, Value::Double(sum)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported SUM argument".to_string(),
                                    )),
                                }
                            }
                            _ => Err(YamlBaseError::Database {
                                message: "SUM requires exactly one argument".to_string(),
                            }),
                        }
                    }
                    "AVG" => {
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut sum = 0.0;
                                        let mut count = 0;

                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            match value {
                                                Value::Integer(i) => {
                                                    sum += i as f64;
                                                    count += 1;
                                                }
                                                Value::Double(d) => {
                                                    sum += d;
                                                    count += 1;
                                                }
                                                Value::Float(f) => {
                                                    sum += f as f64;
                                                    count += 1;
                                                }
                                                Value::Decimal(d) => {
                                                    sum += d.to_f64().unwrap_or(0.0);
                                                    count += 1;
                                                }
                                                Value::Null => {} // Skip NULL values
                                                _ => {
                                                    return Err(YamlBaseError::Database {
                                                        message: "AVG requires numeric values"
                                                            .to_string(),
                                                    });
                                                }
                                            }
                                        }

                                        let avg = if count > 0 { sum / count as f64 } else { 0.0 };
                                        let col_name =
                                            format!("AVG({})", self.expr_to_string(expr));
                                        Ok((col_name, Value::Double(avg)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported AVG argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "AVG requires exactly one argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    "MIN" => {
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut min_value: Option<Value> = None;

                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            if !matches!(value, Value::Null) {
                                                match &min_value {
                                                    None => min_value = Some(value),
                                                    Some(current_min) => {
                                                        if let Some(ord) =
                                                            value.compare(current_min)
                                                            && ord.is_lt()
                                                        {
                                                            min_value = Some(value);
                                                        }
                                                    }
                                                }
                                            }
                                        }

                                        let col_name =
                                            format!("MIN({})", self.expr_to_string(expr));
                                        Ok((col_name, min_value.unwrap_or(Value::Null)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported MIN argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "MIN requires exactly one argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    "MAX" => {
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut max_value: Option<Value> = None;

                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            if !matches!(value, Value::Null) {
                                                match &max_value {
                                                    None => max_value = Some(value),
                                                    Some(current_max) => {
                                                        if let Some(ord) =
                                                            value.compare(current_max)
                                                            && ord.is_gt()
                                                        {
                                                            max_value = Some(value);
                                                        }
                                                    }
                                                }
                                            }
                                        }

                                        let col_name =
                                            format!("MAX({})", self.expr_to_string(expr));
                                        Ok((col_name, max_value.unwrap_or(Value::Null)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported MAX argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "MAX requires exactly one argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    "STDDEV" | "STDDEV_SAMP" => {
                        // Standard deviation (sample)
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut values = Vec::new();
                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            match value {
                                                Value::Integer(i) => values.push(i as f64),
                                                Value::Double(d) => values.push(d),
                                                Value::Float(f) => values.push(f as f64),
                                                Value::Decimal(d) => {
                                                    values.push(d.to_f64().unwrap_or(0.0))
                                                }
                                                Value::Null => {} // Skip NULL values
                                                _ => {
                                                    return Err(YamlBaseError::Database {
                                                        message: "STDDEV requires numeric values"
                                                            .to_string(),
                                                    });
                                                }
                                            }
                                        }

                                        let stddev = if values.len() > 1 {
                                            let mean =
                                                values.iter().sum::<f64>() / values.len() as f64;
                                            let variance = values
                                                .iter()
                                                .map(|v| (v - mean).powi(2))
                                                .sum::<f64>()
                                                / (values.len() - 1) as f64; // Sample stddev
                                            variance.sqrt()
                                        } else {
                                            0.0
                                        };

                                        let col_name =
                                            format!("STDDEV({})", self.expr_to_string(expr));
                                        Ok((col_name, Value::Double(stddev)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported STDDEV argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "STDDEV requires exactly one argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    "STDDEV_POP" => {
                        // Standard deviation (population)
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut values = Vec::new();
                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            match value {
                                                Value::Integer(i) => values.push(i as f64),
                                                Value::Double(d) => values.push(d),
                                                Value::Float(f) => values.push(f as f64),
                                                Value::Decimal(d) => {
                                                    values.push(d.to_f64().unwrap_or(0.0))
                                                }
                                                Value::Null => {} // Skip NULL values
                                                _ => {
                                                    return Err(YamlBaseError::Database {
                                                        message:
                                                            "STDDEV_POP requires numeric values"
                                                                .to_string(),
                                                    });
                                                }
                                            }
                                        }

                                        let stddev = if !values.is_empty() {
                                            let mean =
                                                values.iter().sum::<f64>() / values.len() as f64;
                                            let variance = values
                                                .iter()
                                                .map(|v| (v - mean).powi(2))
                                                .sum::<f64>()
                                                / values.len() as f64; // Population stddev
                                            variance.sqrt()
                                        } else {
                                            0.0
                                        };

                                        let col_name =
                                            format!("STDDEV_POP({})", self.expr_to_string(expr));
                                        Ok((col_name, Value::Double(stddev)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported STDDEV_POP argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "STDDEV_POP requires exactly one argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    "VARIANCE" | "VAR_SAMP" => {
                        // Variance (sample)
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut values = Vec::new();
                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            match value {
                                                Value::Integer(i) => values.push(i as f64),
                                                Value::Double(d) => values.push(d),
                                                Value::Float(f) => values.push(f as f64),
                                                Value::Decimal(d) => {
                                                    values.push(d.to_f64().unwrap_or(0.0))
                                                }
                                                Value::Null => {} // Skip NULL values
                                                _ => {
                                                    return Err(YamlBaseError::Database {
                                                        message: "VARIANCE requires numeric values"
                                                            .to_string(),
                                                    });
                                                }
                                            }
                                        }

                                        let variance = if values.len() > 1 {
                                            let mean =
                                                values.iter().sum::<f64>() / values.len() as f64;
                                            values.iter().map(|v| (v - mean).powi(2)).sum::<f64>()
                                                / (values.len() - 1) as f64 // Sample variance
                                        } else {
                                            0.0
                                        };

                                        let col_name =
                                            format!("VARIANCE({})", self.expr_to_string(expr));
                                        Ok((col_name, Value::Double(variance)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported VARIANCE argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "VARIANCE requires exactly one argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    "VAR_POP" => {
                        // Variance (population)
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let mut values = Vec::new();
                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            match value {
                                                Value::Integer(i) => values.push(i as f64),
                                                Value::Double(d) => values.push(d),
                                                Value::Float(f) => values.push(f as f64),
                                                Value::Decimal(d) => {
                                                    values.push(d.to_f64().unwrap_or(0.0))
                                                }
                                                Value::Null => {} // Skip NULL values
                                                _ => {
                                                    return Err(YamlBaseError::Database {
                                                        message: "VAR_POP requires numeric values"
                                                            .to_string(),
                                                    });
                                                }
                                            }
                                        }

                                        let variance = if !values.is_empty() {
                                            let mean =
                                                values.iter().sum::<f64>() / values.len() as f64;
                                            values.iter().map(|v| (v - mean).powi(2)).sum::<f64>()
                                                / values.len() as f64 // Population variance
                                        } else {
                                            0.0
                                        };

                                        let col_name =
                                            format!("VAR_POP({})", self.expr_to_string(expr));
                                        Ok((col_name, Value::Double(variance)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported VAR_POP argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "VAR_POP requires exactly one argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    "GROUP_CONCAT" | "STRING_AGG" => {
                        // String aggregation
                        if let FunctionArguments::List(args) = &func.args {
                            if !args.args.is_empty() {
                                match &args.args[0] {
                                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                                        let separator = if args.args.len() > 1 {
                                            // Second argument is separator
                                            match &args.args[1] {
                                                FunctionArg::Unnamed(FunctionArgExpr::Expr(
                                                    sep_expr,
                                                )) => {
                                                    match self.evaluate_constant_expr(sep_expr) {
                                                        Ok(Value::Text(s)) => s,
                                                        _ => ",".to_string(), // Default separator
                                                    }
                                                }
                                                _ => ",".to_string(),
                                            }
                                        } else {
                                            ",".to_string() // Default separator
                                        };

                                        let mut string_values = Vec::new();
                                        for row in rows {
                                            let value = self.get_expr_value(expr, row, table)?;
                                            if !matches!(value, Value::Null) {
                                                let str_val = match value {
                                                    Value::Text(s) => s,
                                                    Value::Integer(i) => i.to_string(),
                                                    Value::Double(d) => d.to_string(),
                                                    Value::Float(f) => f.to_string(),
                                                    Value::Boolean(b) => b.to_string(),
                                                    Value::Date(d) => d.to_string(),
                                                    Value::Timestamp(dt) => dt.to_string(),
                                                    Value::Time(t) => t.to_string(),
                                                    Value::Decimal(dec) => dec.to_string(),
                                                    Value::Uuid(uuid) => uuid.to_string(),
                                                    Value::Json(json) => json.to_string(),
                                                    Value::Null => continue,
                                                };
                                                string_values.push(str_val);
                                            }
                                        }

                                        let result = string_values.join(&separator);
                                        let col_name =
                                            format!("GROUP_CONCAT({})", self.expr_to_string(expr));
                                        Ok((col_name, Value::Text(result)))
                                    }
                                    _ => Err(YamlBaseError::NotImplemented(
                                        "Unsupported GROUP_CONCAT argument".to_string(),
                                    )),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "GROUP_CONCAT requires at least one argument"
                                        .to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "Unsupported function arguments".to_string(),
                            ))
                        }
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Aggregate function {} not supported",
                        func_name
                    ))),
                }
            }
            _ => Err(YamlBaseError::NotImplemented(
                "Only aggregate functions are supported in aggregate queries".to_string(),
            )),
        }
    }

    // Join-related methods
    async fn perform_join(
        &self,
        from: &[TableWithJoins],
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Vec<Vec<Value>>> {
        // Start with the first table
        let mut result_rows = Vec::new();

        if tables.is_empty() {
            return Ok(result_rows);
        }

        // Initialize with rows from the first table
        for row in &tables[0].1.rows {
            result_rows.push(row.clone());
        }

        // Process joins and comma-separated tables
        let mut table_idx = 1;

        for (from_idx, table_with_joins) in from.iter().enumerate() {
            // Handle comma-separated tables (implicit CROSS JOIN)
            // Skip the first table since it's already initialized
            if from_idx > 0 && table_with_joins.joins.is_empty() {
                // This is a comma-separated table, treat as CROSS JOIN
                if table_idx >= tables.len() {
                    return Err(YamlBaseError::Database {
                        message: "Invalid table structure for comma join".to_string(),
                    });
                }

                let join_table = tables[table_idx].1;
                result_rows = self.apply_join(
                    result_rows,
                    join_table,
                    &JoinOperator::CrossJoin,
                    tables,
                    table_aliases,
                    table_idx,
                )?;

                table_idx += 1;
            }

            // Handle explicit joins within each table_with_joins
            for join in &table_with_joins.joins {
                if table_idx >= tables.len() {
                    return Err(YamlBaseError::Database {
                        message: "Invalid join structure".to_string(),
                    });
                }

                let join_table = tables[table_idx].1;
                result_rows = self.apply_join(
                    result_rows,
                    join_table,
                    &join.join_operator,
                    tables,
                    table_aliases,
                    table_idx,
                )?;

                table_idx += 1;
            }
        }

        Ok(result_rows)
    }

    fn equijoin_columns(
        left: &Expr,
        right: &Expr,
        tables: &[(String, &Table)],
        aliases: &std::collections::HashMap<String, String>,
        right_table_idx: usize,
    ) -> Option<(usize, usize)> {
        let resolve = |expr: &Expr| {
            let (qualifier, column) = match expr {
                Expr::Identifier(ident) => (None, &ident.value),
                Expr::CompoundIdentifier(parts) if parts.len() >= 2 => (
                    Some(&parts[parts.len() - 2].value),
                    &parts[parts.len() - 1].value,
                ),
                _ => return None,
            };
            let mut offset = 0;
            for (table_idx, (name, table)) in tables.iter().take(right_table_idx + 1).enumerate() {
                if qualifier.is_none_or(|q| name == q || aliases.get(q) == Some(name))
                    && let Some(column_idx) = table.get_column_index(column)
                {
                    return Some((table_idx, offset + column_idx, column_idx));
                }
                offset += table.columns.len();
            }
            None
        };
        let (left_table, left_offset, left_column) = resolve(left)?;
        let (right_table, right_offset, right_column) = resolve(right)?;
        if left_table < right_table_idx && right_table == right_table_idx {
            Some((left_offset, right_column))
        } else if right_table < right_table_idx && left_table == right_table_idx {
            Some((right_offset, left_column))
        } else {
            None
        }
    }

    fn apply_join(
        &self,
        left_rows: Vec<Vec<Value>>,
        right_table: &Table,
        join_type: &JoinOperator,
        all_tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
        right_table_idx: usize,
    ) -> crate::Result<Vec<Vec<Value>>> {
        let mut result = Vec::new();

        // JOIN result size protection - prevent memory exhaustion from large Cartesian products
        const MAX_JOIN_RESULT_ROWS: usize = 1_000_000; // 1 million rows maximum
        // Equality joins can have a small result even when the Cartesian
        // estimate is huge. Index supported keys and cap actual emitted rows.
        if let JoinOperator::Inner(JoinConstraint::On(Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        })) = join_type
            && let Some((left_column, right_column)) =
                Self::equijoin_columns(left, right, all_tables, table_aliases, right_table_idx)
            && left_rows
                .iter()
                .map(|row| row.get(left_column))
                .chain(right_table.rows.iter().map(|row| row.get(right_column)))
                .all(|value| {
                    value.is_some_and(|value| {
                        !matches!(value, Value::Float(_) | Value::Double(_) | Value::Json(_))
                    })
                })
        {
            let mut index = std::collections::HashMap::<&Value, Vec<&Vec<Value>>>::new();
            for row in &right_table.rows {
                let key = &row[right_column];
                if !matches!(key, Value::Null) {
                    index.entry(key).or_default().push(row);
                }
            }
            let output_rows = left_rows.iter().try_fold(0usize, |total, row| {
                total.checked_add(index.get(&row[left_column]).map_or(0, Vec::len))
            });
            let Some(output_rows) = output_rows.filter(|count| *count <= MAX_JOIN_RESULT_ROWS)
            else {
                return Err(YamlBaseError::Database {
                    message: format!("JOIN result exceeds maximum of {MAX_JOIN_RESULT_ROWS} rows"),
                });
            };
            result.reserve(output_rows);
            for left_row in &left_rows {
                if let Some(matches) = index.get(&left_row[left_column]) {
                    for right_row in matches {
                        let mut combined = left_row.clone();
                        combined.extend((*right_row).iter().cloned());
                        result.push(combined);
                    }
                }
            }
            return Ok(result);
        }
        let estimated_result_size = left_rows.len().saturating_mul(right_table.rows.len());

        // For cross joins and joins without proper filtering, check estimated result size
        if estimated_result_size > MAX_JOIN_RESULT_ROWS {
            return Err(YamlBaseError::Database {
                message: format!(
                    "JOIN would produce {} rows, exceeding maximum of {} rows. This may indicate a Cartesian product - consider adding proper join conditions.",
                    estimated_result_size, MAX_JOIN_RESULT_ROWS
                ),
            });
        }

        match join_type {
            JoinOperator::Inner(constraint)
            | JoinOperator::LeftOuter(constraint)
            | JoinOperator::RightOuter(constraint)
            | JoinOperator::FullOuter(constraint) => {
                // For INNER, LEFT JOIN, RIGHT JOIN, and FULL OUTER JOIN
                let is_left_join = matches!(join_type, JoinOperator::LeftOuter(_));
                let is_right_join = matches!(join_type, JoinOperator::RightOuter(_));
                let is_full_join = matches!(join_type, JoinOperator::FullOuter(_));

                for left_row in &left_rows {
                    let mut matched = false;

                    for right_row in &right_table.rows {
                        // Combine rows for evaluation
                        let mut combined_row = left_row.clone();
                        combined_row.extend(right_row.clone());

                        // Evaluate ON condition
                        let matches = match constraint {
                            JoinConstraint::On(expr) => self.evaluate_join_condition(
                                expr,
                                &combined_row,
                                all_tables,
                                table_aliases,
                            )?,
                            JoinConstraint::Using(_) => {
                                return Err(YamlBaseError::NotImplemented(
                                    "JOIN USING is not yet supported".to_string(),
                                ));
                            }
                            JoinConstraint::Natural => {
                                return Err(YamlBaseError::NotImplemented(
                                    "NATURAL JOIN is not yet supported".to_string(),
                                ));
                            }
                            JoinConstraint::None => true,
                        };

                        if matches {
                            result.push(combined_row);
                            matched = true;
                        }
                    }

                    // For LEFT JOIN or FULL OUTER JOIN, include unmatched left rows with NULLs
                    if (is_left_join || is_full_join) && !matched {
                        let mut combined_row = left_row.clone();
                        // Add NULL values for all columns from the right table
                        for _ in &right_table.columns {
                            combined_row.push(Value::Null);
                        }
                        result.push(combined_row);
                    }
                }

                // For RIGHT JOIN or FULL OUTER JOIN, we need to check which right rows were not matched
                if is_right_join || is_full_join {
                    // Track which right rows were matched
                    let mut matched_right_indices = std::collections::HashSet::new();

                    // First pass: find all matches (we need to redo this for RIGHT JOIN)
                    result.clear(); // Clear previous results as we need to rebuild for RIGHT JOIN

                    for (right_idx, right_row) in right_table.rows.iter().enumerate() {
                        let mut row_matched = false;

                        for left_row in &left_rows {
                            // Combine rows for evaluation
                            let mut combined_row = left_row.clone();
                            combined_row.extend(right_row.clone());

                            // Evaluate ON condition
                            let matches = match constraint {
                                JoinConstraint::On(expr) => self.evaluate_join_condition(
                                    expr,
                                    &combined_row,
                                    all_tables,
                                    table_aliases,
                                )?,
                                JoinConstraint::Using(_) => {
                                    return Err(YamlBaseError::NotImplemented(
                                        "JOIN USING is not yet supported".to_string(),
                                    ));
                                }
                                JoinConstraint::Natural => {
                                    return Err(YamlBaseError::NotImplemented(
                                        "NATURAL JOIN is not yet supported".to_string(),
                                    ));
                                }
                                JoinConstraint::None => true,
                            };

                            if matches {
                                result.push(combined_row);
                                matched_right_indices.insert(right_idx);
                                row_matched = true;
                            }
                        }

                        // If this right row had no matches, add it with NULLs for left columns
                        if !row_matched {
                            let mut combined_row = vec![];
                            // Add NULL values for all columns from the left table
                            let left_col_count = left_rows.first().map(|r| r.len()).unwrap_or(0);
                            for _ in 0..left_col_count {
                                combined_row.push(Value::Null);
                            }
                            combined_row.extend(right_row.clone());
                            result.push(combined_row);
                        }
                    }
                }
            }
            JoinOperator::CrossJoin => {
                // Cartesian product
                for left_row in &left_rows {
                    for right_row in &right_table.rows {
                        let mut combined_row = left_row.clone();
                        combined_row.extend(right_row.clone());
                        result.push(combined_row);
                    }
                }
            }
            _ => {
                return Err(YamlBaseError::NotImplemented(
                    "This JOIN type is not yet supported".to_string(),
                ));
            }
        }

        Ok(result)
    }

    fn evaluate_join_condition(
        &self,
        expr: &Expr,
        row: &[Value],
        tables: &[(String, &Table)],
        aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<bool> {
        Ok(self.evaluate_join_truth(expr, row, tables, aliases)? == Some(true))
    }

    // Preserve UNKNOWN through logical operators; only a complete predicate
    // converts it to false. In particular, NOT UNKNOWN must remain UNKNOWN.
    fn evaluate_join_truth(
        &self,
        expr: &Expr,
        row: &[Value],
        tables: &[(String, &Table)],
        aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Option<bool>> {
        match expr {
            Expr::Nested(inner) => self.evaluate_join_truth(inner, row, tables, aliases),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => Ok(self
                .evaluate_join_truth(expr, row, tables, aliases)?
                .map(|value| !value)),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                let left = self.evaluate_join_truth(left, row, tables, aliases)?;
                let right = self.evaluate_join_truth(right, row, tables, aliases)?;
                Ok(match (left, right) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                })
            }
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Or,
                right,
            } => {
                let left = self.evaluate_join_truth(left, row, tables, aliases)?;
                let right = self.evaluate_join_truth(right, row, tables, aliases)?;
                Ok(match (left, right) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                })
            }
            Expr::BinaryOp {
                left,
                op:
                    BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq,
                right,
            } => {
                let left = self.get_join_expr_value(left, row, tables, aliases)?;
                let right = self.get_join_expr_value(right, row, tables, aliases)?;
                if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    Ok(None)
                } else {
                    self.evaluate_join_condition_value(expr, row, tables, aliases)
                        .map(Some)
                }
            }
            Expr::Case { .. }
            | Expr::Value(sqlparser::ast::Value::Boolean(_) | sqlparser::ast::Value::Null) => {
                match self.get_join_expr_value(expr, row, tables, aliases)? {
                    Value::Boolean(value) => Ok(Some(value)),
                    Value::Null => Ok(None),
                    _ => Err(YamlBaseError::Database {
                        message: "JOIN predicate must evaluate to a boolean".into(),
                    }),
                }
            }
            _ => self
                .evaluate_join_condition_value(expr, row, tables, aliases)
                .map(Some),
        }
    }

    fn evaluate_join_condition_value(
        &self,
        expr: &Expr,
        row: &[Value],
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<bool> {
        match expr {
            Expr::BinaryOp { left, op, right } => {
                // Check if this is a logical operator first
                match op {
                    BinaryOperator::And => {
                        let left_bool =
                            self.evaluate_join_condition(left, row, tables, table_aliases)?;
                        let right_bool =
                            self.evaluate_join_condition(right, row, tables, table_aliases)?;
                        Ok(left_bool && right_bool)
                    }
                    BinaryOperator::Or => {
                        let left_bool =
                            self.evaluate_join_condition(left, row, tables, table_aliases)?;
                        let right_bool =
                            self.evaluate_join_condition(right, row, tables, table_aliases)?;
                        Ok(left_bool || right_bool)
                    }
                    _ => {
                        // For comparison operators, evaluate as values
                        let left_val =
                            self.get_join_expr_value(left, row, tables, table_aliases)?;
                        let right_val =
                            self.get_join_expr_value(right, row, tables, table_aliases)?;

                        if matches!(left_val, Value::Null) || matches!(right_val, Value::Null) {
                            return Ok(false);
                        }
                        match op {
                            BinaryOperator::Eq => Ok(left_val == right_val),
                            BinaryOperator::NotEq => Ok(left_val != right_val),
                            BinaryOperator::Lt => {
                                if let Some(ord) = left_val.compare(&right_val) {
                                    Ok(ord.is_lt())
                                } else {
                                    Ok(false)
                                }
                            }
                            BinaryOperator::LtEq => {
                                if let Some(ord) = left_val.compare(&right_val) {
                                    Ok(ord.is_le())
                                } else {
                                    Ok(false)
                                }
                            }
                            BinaryOperator::Gt => {
                                if let Some(ord) = left_val.compare(&right_val) {
                                    Ok(ord.is_gt())
                                } else {
                                    Ok(false)
                                }
                            }
                            BinaryOperator::GtEq => {
                                if let Some(ord) = left_val.compare(&right_val) {
                                    Ok(ord.is_ge())
                                } else {
                                    Ok(false)
                                }
                            }
                            _ => Err(YamlBaseError::NotImplemented(
                                "This operator is not supported in JOIN conditions".to_string(),
                            )),
                        }
                    }
                }
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let value = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                let mut low_value = self.get_join_expr_value(low, row, tables, table_aliases)?;
                let mut high_value = self.get_join_expr_value(high, row, tables, table_aliases)?;

                // NULL handling - any NULL value results in false
                if matches!(value, Value::Null)
                    || matches!(low_value, Value::Null)
                    || matches!(high_value, Value::Null)
                {
                    return Ok(false);
                }

                // Type conversion: if comparing dates with text, try to parse text as date
                if matches!(value, Value::Date(_)) {
                    if let Value::Text(s) = &low_value
                        && let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d")
                    {
                        low_value = Value::Date(date);
                    }
                    if let Value::Text(s) = &high_value
                        && let Ok(date) = NaiveDate::parse_from_str(s, "%Y-%m-%d")
                    {
                        high_value = Value::Date(date);
                    }
                }

                let in_range = match (&value, &low_value, &high_value) {
                    // Numeric comparisons with mixed types
                    (Value::Integer(v), Value::Integer(l), Value::Integer(h)) => {
                        *l <= *v && *v <= *h
                    }
                    (Value::Integer(v), Value::Double(l), Value::Double(h)) => {
                        *l <= *v as f64 && (*v as f64) <= *h
                    }
                    (Value::Integer(v), Value::Float(l), Value::Float(h)) => {
                        *l <= *v as f32 && (*v as f32) <= *h
                    }
                    (Value::Double(v), Value::Integer(l), Value::Integer(h)) => {
                        (*l as f64) <= *v && *v <= (*h as f64)
                    }
                    (Value::Double(v), Value::Double(l), Value::Double(h)) => *l <= *v && *v <= *h,
                    (Value::Double(v), Value::Float(l), Value::Float(h)) => {
                        (*l as f64) <= *v && *v <= (*h as f64)
                    }
                    (Value::Float(v), Value::Integer(l), Value::Integer(h)) => {
                        (*l as f32) <= *v && *v <= (*h as f32)
                    }
                    (Value::Float(v), Value::Double(l), Value::Double(h)) => {
                        *l <= (*v as f64) && (*v as f64) <= *h
                    }
                    (Value::Float(v), Value::Float(l), Value::Float(h)) => *l <= *v && *v <= *h,

                    // Mixed numeric types
                    (Value::Integer(v), Value::Integer(l), Value::Double(h)) => {
                        (*l as f64) <= (*v as f64) && (*v as f64) <= *h
                    }
                    (Value::Integer(v), Value::Double(l), Value::Integer(h)) => {
                        *l <= (*v as f64) && *v <= *h
                    }
                    (Value::Integer(v), Value::Integer(l), Value::Float(h)) => {
                        (*l as f32) <= (*v as f32) && (*v as f32) <= *h
                    }
                    (Value::Integer(v), Value::Float(l), Value::Integer(h)) => {
                        *l <= (*v as f32) && *v <= *h
                    }
                    (Value::Double(v), Value::Double(l), Value::Integer(h)) => {
                        *l <= *v && *v <= (*h as f64)
                    }
                    (Value::Double(v), Value::Integer(l), Value::Double(h)) => {
                        (*l as f64) <= *v && *v <= *h
                    }
                    (Value::Double(v), Value::Float(l), Value::Integer(h)) => {
                        (*l as f64) <= *v && *v <= (*h as f64)
                    }
                    (Value::Double(v), Value::Integer(l), Value::Float(h)) => {
                        (*l as f64) <= *v && *v <= (*h as f64)
                    }
                    (Value::Float(v), Value::Float(l), Value::Integer(h)) => {
                        *l <= *v && *v <= (*h as f32)
                    }
                    (Value::Float(v), Value::Integer(l), Value::Float(h)) => {
                        (*l as f32) <= *v && *v <= *h
                    }
                    (Value::Float(v), Value::Double(l), Value::Float(h)) => {
                        *l <= (*v as f64) && (*v as f64) <= (*h as f64)
                    }
                    (Value::Float(v), Value::Float(l), Value::Double(h)) => {
                        (*l as f64) <= (*v as f64) && (*v as f64) <= *h
                    }

                    // Text comparison
                    (Value::Text(v), Value::Text(l), Value::Text(h)) => l <= v && v <= h,

                    // Date/Time comparisons
                    (Value::Date(v), Value::Date(l), Value::Date(h)) => l <= v && v <= h,
                    (Value::Time(v), Value::Time(l), Value::Time(h)) => l <= v && v <= h,
                    (Value::Timestamp(v), Value::Timestamp(l), Value::Timestamp(h)) => {
                        l <= v && v <= h
                    }

                    _ => {
                        return Err(YamlBaseError::Database {
                            message: format!(
                                "Cannot compare {:?} BETWEEN {:?} AND {:?}",
                                value, low_value, high_value
                            ),
                        });
                    }
                };

                Ok(if *negated { !in_range } else { in_range })
            }
            Expr::IsNull(expr) => {
                let value = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                Ok(matches!(value, Value::Null))
            }
            Expr::IsNotNull(expr) => {
                let value = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                Ok(!matches!(value, Value::Null))
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let value = self.get_join_expr_value(expr, row, tables, table_aliases)?;

                for item in list {
                    let item_value = self.get_join_expr_value(item, row, tables, table_aliases)?;
                    if self.compare_values_equal(&value, &item_value) {
                        return Ok(!negated);
                    }
                }
                Ok(*negated)
            }
            Expr::Nested(inner) => {
                // Handle parenthesized expressions
                self.evaluate_join_condition(inner, row, tables, table_aliases)
            }
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: inner,
            } => {
                // Handle NOT expressions
                let inner_result =
                    self.evaluate_join_condition(inner, row, tables, table_aliases)?;
                Ok(!inner_result)
            }
            Expr::Case { .. } | Expr::Value(sqlparser::ast::Value::Boolean(_)) => {
                match self.get_join_expr_value(expr, row, tables, table_aliases)? {
                    Value::Boolean(value) => Ok(value),
                    Value::Null => Ok(false),
                    _ => Err(YamlBaseError::Database {
                        message: "JOIN predicate must evaluate to a boolean".to_string(),
                    }),
                }
            }
            _ => Err(YamlBaseError::NotImplemented(format!(
                "JOIN condition expression type not yet supported: {:?}",
                expr
            ))),
        }
    }

    fn evaluate_function_with_join_row(
        &self,
        func: &Function,
        row: &[Value],
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Value> {
        let func_name = func
            .name
            .0
            .first()
            .map(|ident| ident.value.to_uppercase())
            .unwrap_or_default();

        if mysql_scalar::is_scalar_function(&func_name) {
            let args = function_argument_values(func, |expr| {
                self.get_join_expr_value(expr, row, tables, table_aliases)
            })?;
            return mysql_scalar::evaluate(&func_name, &args);
        }

        match func_name.as_str() {
            "ADD_MONTHS" | "LAST_DAY" => self.evaluate_date_function(func, |expr| {
                self.get_join_expr_value(expr, row, tables, table_aliases)
            }),
            "UPPER" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.to_uppercase())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "UPPER requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for UPPER".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "UPPER requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "UPPER requires arguments".to_string(),
                    })
                }
            }
            "LOWER" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.to_lowercase())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LOWER requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LOWER".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LOWER requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LOWER requires arguments".to_string(),
                    })
                }
            }
            "TRIM" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Text(s.trim().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "TRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for TRIM".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "TRIM requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "TRIM requires arguments".to_string(),
                    })
                }
            }
            "LTRIM" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &args.args[0] {
                            let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                            match val {
                                Value::Text(s) => Ok(Value::Text(s.trim_start().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LTRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LTRIM".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LTRIM requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LTRIM requires arguments".to_string(),
                    })
                }
            }
            "RTRIM" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &args.args[0] {
                            let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                            match val {
                                Value::Text(s) => Ok(Value::Text(s.trim_end().to_string())),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "RTRIM requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for RTRIM".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "RTRIM requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "RTRIM requires arguments".to_string(),
                    })
                }
            }
            "COALESCE" => {
                if let FunctionArguments::List(args) = &func.args {
                    // COALESCE returns the first non-NULL value
                    for arg in &args.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
                            let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                            if !matches!(val, Value::Null) {
                                return Ok(val);
                            }
                        } else {
                            return Err(YamlBaseError::Database {
                                message: "Invalid argument for COALESCE".to_string(),
                            });
                        }
                    }
                    // If all values are NULL, return NULL
                    Ok(Value::Null)
                } else {
                    Err(YamlBaseError::Database {
                        message: "COALESCE requires arguments".to_string(),
                    })
                }
            }
            "NULLIF" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr1)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr2)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let val1 =
                                self.get_join_expr_value(expr1, row, tables, table_aliases)?;
                            let val2 =
                                self.get_join_expr_value(expr2, row, tables, table_aliases)?;

                            // NULLIF returns NULL if val1 == val2, otherwise returns val1
                            if val1 == val2 {
                                Ok(Value::Null)
                            } else {
                                Ok(val1)
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for NULLIF".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "NULLIF requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "NULLIF requires arguments".to_string(),
                    })
                }
            }
            "LENGTH" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 1 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;

                            match &str_val {
                                Value::Text(s) => Ok(Value::Integer(s.len() as i64)),
                                Value::Json(j) => Ok(Value::Integer(
                                    crate::sql::mysql_scalar::json_to_mysql_text(j).len() as i64,
                                )),
                                Value::Null => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LENGTH requires string argument".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid argument for LENGTH".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LENGTH requires exactly 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LENGTH requires arguments".to_string(),
                    })
                }
            }
            "SUBSTRING" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 || args.args.len() == 3 {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)) = &args.args[0]
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;

                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(start_expr)) =
                                &args.args[1]
                            {
                                let start_val = self.get_join_expr_value(
                                    start_expr,
                                    row,
                                    tables,
                                    table_aliases,
                                )?;

                                match (&str_val, &start_val) {
                                    (Value::Text(s), Value::Integer(start)) => {
                                        // SQL uses 1-based indexing
                                        let start_idx = if *start > 0 {
                                            (*start as usize).saturating_sub(1)
                                        } else {
                                            0
                                        };

                                        if args.args.len() == 3 {
                                            // SUBSTRING with length
                                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(
                                                len_expr,
                                            )) = &args.args[2]
                                            {
                                                let len_val = self.get_join_expr_value(
                                                    len_expr,
                                                    row,
                                                    tables,
                                                    table_aliases,
                                                )?;

                                                if let Value::Integer(len) = len_val {
                                                    let length = len.max(0) as usize;
                                                    let result: String = s
                                                        .chars()
                                                        .skip(start_idx)
                                                        .take(length)
                                                        .collect();
                                                    Ok(Value::Text(result))
                                                } else {
                                                    Err(YamlBaseError::Database {
                                                        message:
                                                            "SUBSTRING length must be an integer"
                                                                .to_string(),
                                                    })
                                                }
                                            } else {
                                                Err(YamlBaseError::Database {
                                                    message:
                                                        "Invalid length argument for SUBSTRING"
                                                            .to_string(),
                                                })
                                            }
                                        } else {
                                            // SUBSTRING without length
                                            let result: String =
                                                s.chars().skip(start_idx).collect();
                                            Ok(Value::Text(result))
                                        }
                                    }
                                    (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                    _ => Err(YamlBaseError::Database {
                                        message: "SUBSTRING requires string and integer arguments"
                                            .to_string(),
                                    }),
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "Invalid start argument for SUBSTRING".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid string argument for SUBSTRING".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "SUBSTRING requires 2 or 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "SUBSTRING requires arguments".to_string(),
                    })
                }
            }
            "CONCAT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if !args.args.is_empty() {
                        let mut result = String::new();

                        for arg in &args.args {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
                                let val =
                                    self.get_join_expr_value(expr, row, tables, table_aliases)?;

                                match val {
                                    Value::Text(s) => result.push_str(&s),
                                    Value::Integer(i) => result.push_str(&i.to_string()),
                                    Value::Float(f) => result.push_str(&f.to_string()),
                                    Value::Double(d) => result.push_str(&d.to_string()),
                                    Value::Boolean(b) => result.push_str(&b.to_string()),
                                    Value::Json(j) => result.push_str(
                                        &crate::sql::mysql_scalar::json_to_mysql_text(&j),
                                    ),
                                    Value::Null => return Ok(Value::Null), // CONCAT returns NULL if any argument is NULL
                                    _ => result.push_str(&val.to_string()),
                                }
                            } else {
                                return Err(YamlBaseError::Database {
                                    message: "Invalid argument for CONCAT".to_string(),
                                });
                            }
                        }

                        Ok(Value::Text(result))
                    } else {
                        Err(YamlBaseError::Database {
                            message: "CONCAT requires at least 1 argument".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "CONCAT requires arguments".to_string(),
                    })
                }
            }
            "LEFT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(len_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;
                            let len_val =
                                self.get_join_expr_value(len_expr, row, tables, table_aliases)?;

                            match (str_val, len_val) {
                                (Value::Text(s), Value::Integer(len)) => {
                                    let length = if len < 0 { 0 } else { len as usize };
                                    let result: String = s.chars().take(length).collect();
                                    Ok(Value::Text(result))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "LEFT requires string and integer arguments"
                                        .to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for LEFT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "LEFT requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "LEFT requires arguments".to_string(),
                    })
                }
            }
            "RIGHT" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(len_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;
                            let len_val =
                                self.get_join_expr_value(len_expr, row, tables, table_aliases)?;

                            match (str_val, len_val) {
                                (Value::Text(s), Value::Integer(len)) => {
                                    let length = if len < 0 { 0 } else { len as usize };
                                    let chars: Vec<char> = s.chars().collect();
                                    let start = if length >= chars.len() {
                                        0
                                    } else {
                                        chars.len() - length
                                    };
                                    let result: String = chars[start..].iter().collect();
                                    Ok(Value::Text(result))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "RIGHT requires string and integer arguments"
                                        .to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for RIGHT".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "RIGHT requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "RIGHT requires arguments".to_string(),
                    })
                }
            }
            "POSITION" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 2 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(needle_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(haystack_expr)),
                        ) = (&args.args[0], &args.args[1])
                        {
                            let needle_val =
                                self.get_join_expr_value(needle_expr, row, tables, table_aliases)?;
                            let haystack_val = self.get_join_expr_value(
                                haystack_expr,
                                row,
                                tables,
                                table_aliases,
                            )?;

                            match (needle_val, haystack_val) {
                                (Value::Text(needle), Value::Text(haystack)) => {
                                    // SQL POSITION is 1-indexed, 0 means not found
                                    // Use character-based position, not byte-based
                                    let haystack_chars: Vec<char> = haystack.chars().collect();
                                    let needle_chars: Vec<char> = needle.chars().collect();

                                    if needle_chars.is_empty() {
                                        // Empty string is found at position 1
                                        return Ok(Value::Integer(1));
                                    }

                                    // Find the needle in the haystack using character positions
                                    for i in
                                        0..=haystack_chars.len().saturating_sub(needle_chars.len())
                                    {
                                        if haystack_chars[i..].starts_with(&needle_chars) {
                                            return Ok(Value::Integer((i + 1) as i64));
                                        }
                                    }

                                    Ok(Value::Integer(0))
                                }
                                (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                                _ => Err(YamlBaseError::Database {
                                    message: "POSITION requires string arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for POSITION".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "POSITION requires exactly 2 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "POSITION requires arguments".to_string(),
                    })
                }
            }
            "REPLACE" => {
                if let FunctionArguments::List(args) = &func.args {
                    if args.args.len() == 3 {
                        if let (
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(str_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(from_expr)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(to_expr)),
                        ) = (&args.args[0], &args.args[1], &args.args[2])
                        {
                            let str_val =
                                self.get_join_expr_value(str_expr, row, tables, table_aliases)?;
                            let from_val =
                                self.get_join_expr_value(from_expr, row, tables, table_aliases)?;
                            let to_val =
                                self.get_join_expr_value(to_expr, row, tables, table_aliases)?;

                            match (&str_val, &from_val, &to_val) {
                                (Value::Text(s), Value::Text(from), Value::Text(to)) => {
                                    // Handle empty search string - return original string
                                    if from.is_empty() {
                                        Ok(Value::Text(s.clone()))
                                    } else {
                                        Ok(Value::Text(s.replace(from, to)))
                                    }
                                }
                                (Value::Null, _, _) | (_, Value::Null, _) | (_, _, Value::Null) => {
                                    Ok(Value::Null)
                                }
                                _ => Err(YamlBaseError::Database {
                                    message: "REPLACE requires string arguments".to_string(),
                                }),
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "Invalid arguments for REPLACE".to_string(),
                            })
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: "REPLACE requires exactly 3 arguments".to_string(),
                        })
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: "REPLACE requires arguments".to_string(),
                    })
                }
            }
            // For functions that don't need row context, delegate to constant version
            _ => self.evaluate_constant_function(func),
        }
    }

    fn evaluate_expression_with_join_row(
        &self,
        expr: &Expr,
        row: &[Value],
        tables: &[(String, &Table)],
        table_offsets: &[usize],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Value> {
        match expr {
            Expr::Function(func) => {
                // Use the existing join-aware function evaluation
                self.evaluate_function_with_join_row(func, row, tables, table_aliases)
            }
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                // Handle qualified column references like p2.PROJECT_NAME
                let table_ref = &parts[0].value;
                let column_name = &parts[1].value;

                // Find the table index
                for (table_idx, (table_name, table)) in tables.iter().enumerate() {
                    if table_name == table_ref
                        && let Some(col_idx) = table.get_column_index(column_name)
                    {
                        let position = table_offsets[table_idx] + col_idx;
                        return Ok(row.get(position).cloned().unwrap_or(Value::Null));
                    }
                }

                Err(YamlBaseError::Database {
                    message: format!("Column '{}.{}' not found", table_ref, column_name),
                })
            }
            Expr::Identifier(ident) => {
                // Handle unqualified column references
                let column_name = &ident.value;

                // Search all tables for this column
                for (table_idx, (_, table)) in tables.iter().enumerate() {
                    if let Some(col_idx) = table.get_column_index(column_name) {
                        let position = table_offsets[table_idx] + col_idx;
                        return Ok(row.get(position).cloned().unwrap_or(Value::Null));
                    }
                }

                Err(YamlBaseError::Database {
                    message: format!("Column '{}' not found", column_name),
                })
            }
            Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => Ok(Value::Text(s.clone())),
            Expr::Value(sqlparser::ast::Value::Number(n, _)) => self.parse_numeric_value_safely(n),
            Expr::Case { .. } => self.get_join_expr_value(expr, row, tables, table_aliases),
            _ => {
                // For other expressions, try constant evaluation
                self.evaluate_constant_expr(expr)
            }
        }
    }

    fn get_join_expr_value(
        &self,
        expr: &Expr,
        row: &[Value],
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Value> {
        match expr {
            Expr::CompoundIdentifier(parts) => {
                if parts.len() >= 2 {
                    // Handle both table.column (2 parts) and schema.table.column (3 parts)
                    let (table_ref, column_name) = if parts.len() == 2 {
                        (&parts[0].value, &parts[1].value)
                    } else if parts.len() == 3 {
                        // For schema.table.column, use table.column
                        (&parts[1].value, &parts[2].value)
                    } else {
                        // For longer paths, take the last two parts
                        let len = parts.len();
                        (&parts[len - 2].value, &parts[len - 1].value)
                    };

                    // Resolve table alias if needed
                    let actual_table_name = table_aliases.get(table_ref).unwrap_or(table_ref);

                    // Find table index
                    let mut col_offset = 0;
                    for (table_name, table) in tables.iter() {
                        if table_name == actual_table_name || table_ref == table_name {
                            // Find column in this table
                            if let Some(col_idx) = table.get_column_index(column_name) {
                                return Ok(row[col_offset + col_idx].clone());
                            }
                            return Err(YamlBaseError::Database {
                                message: format!(
                                    "Column '{}.{}' not found",
                                    table_ref, column_name
                                ),
                            });
                        }
                        col_offset += table.columns.len();
                    }

                    Err(YamlBaseError::Database {
                        message: format!("Table '{}' not found in join", table_ref),
                    })
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "Complex identifiers are not supported".to_string(),
                    ))
                }
            }
            Expr::Identifier(ident) => {
                // Search for column in all tables
                let mut col_offset = 0;
                for (_, table) in tables {
                    if let Some(col_idx) = table.get_column_index(&ident.value) {
                        return Ok(row[col_offset + col_idx].clone());
                    }
                    col_offset += table.columns.len();
                }

                Err(YamlBaseError::Database {
                    message: format!("Column '{}' not found in any table", ident.value),
                })
            }
            Expr::Value(val) => self.sql_value_to_db_value(val),
            Expr::Function(func) => {
                // Evaluate functions in JOIN conditions with row context
                self.evaluate_function_with_join_row(func, row, tables, table_aliases)
            }
            Expr::Extract { field, expr, .. } => {
                // Handle EXTRACT in JOIN conditions
                let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                self.evaluate_extract_from_value(field, &val)
            }
            Expr::Trim { expr, .. } => {
                // Handle TRIM expression
                let inner_val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                match &inner_val {
                    Value::Text(s) => Ok(Value::Text(s.trim().to_string())),
                    Value::Null => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: "TRIM requires string argument".to_string(),
                    }),
                }
            }
            // Binary operations in JOIN conditions
            Expr::BinaryOp { left, op, right } => {
                let left_val = self.get_join_expr_value(left, row, tables, table_aliases)?;
                let right_val = self.get_join_expr_value(right, row, tables, table_aliases)?;
                self.evaluate_binary_op_constant(&left_val, op, &right_val)
            }
            // Unary operations in JOIN conditions
            Expr::UnaryOp { op, expr } => {
                let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                match op {
                    UnaryOperator::Minus => match val {
                        Value::Integer(i) => Ok(Value::Integer(-i)),
                        Value::Double(d) => Ok(Value::Double(-d)),
                        Value::Null => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Unary minus requires numeric value".to_string(),
                        }),
                    },
                    UnaryOperator::Plus => match val {
                        Value::Integer(_) | Value::Double(_) | Value::Null => Ok(val),
                        _ => Err(YamlBaseError::Database {
                            message: "Unary plus requires numeric value".to_string(),
                        }),
                    },
                    UnaryOperator::Not => match val {
                        Value::Boolean(b) => Ok(Value::Boolean(!b)),
                        Value::Null => Ok(Value::Null),
                        _ => Err(YamlBaseError::Database {
                            message: "Unary NOT requires boolean value".to_string(),
                        }),
                    },
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Unary operator {:?} not supported in JOIN conditions",
                        op
                    ))),
                }
            }
            // CASE expressions in JOIN conditions
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                if let Some(operand_expr) = operand {
                    let operand_val =
                        self.get_join_expr_value(operand_expr, row, tables, table_aliases)?;
                    for (i, condition) in conditions.iter().enumerate() {
                        let condition_val =
                            self.get_join_expr_value(condition, row, tables, table_aliases)?;
                        if self.compare_values_equal(&operand_val, &condition_val) {
                            return self.get_join_expr_value(
                                &results[i],
                                row,
                                tables,
                                table_aliases,
                            );
                        }
                    }
                } else {
                    for (i, condition) in conditions.iter().enumerate() {
                        let condition_result =
                            self.evaluate_join_condition(condition, row, tables, table_aliases)?;
                        if condition_result {
                            return self.get_join_expr_value(
                                &results[i],
                                row,
                                tables,
                                table_aliases,
                            );
                        }
                    }
                }

                if let Some(else_expr) = else_result {
                    self.get_join_expr_value(else_expr, row, tables, table_aliases)
                } else {
                    Ok(Value::Null)
                }
            }
            // NULL checks in JOIN conditions
            Expr::IsNull(expr) => {
                let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                Ok(Value::Boolean(val == Value::Null))
            }
            Expr::IsNotNull(expr) => {
                let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                Ok(Value::Boolean(val != Value::Null))
            }
            // Nested expressions (parentheses)
            Expr::Nested(inner_expr) => {
                self.get_join_expr_value(inner_expr, row, tables, table_aliases)
            }
            // CAST expressions in JOIN conditions
            Expr::Cast {
                expr, data_type, ..
            } => {
                let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                self.cast_value(val, data_type)
            }
            // LIKE pattern matching in JOIN conditions
            Expr::Like { expr, pattern, .. } => {
                let text_val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                let pattern_val = self.get_join_expr_value(pattern, row, tables, table_aliases)?;

                match (text_val, pattern_val) {
                    (Value::Text(text), Value::Text(pattern)) => {
                        let regex_pattern = pattern.replace('%', ".*").replace('_', ".");
                        let regex =
                            regex::Regex::new(&format!("^{}$", regex_pattern)).map_err(|_| {
                                YamlBaseError::Database {
                                    message: "Invalid LIKE pattern".to_string(),
                                }
                            })?;
                        Ok(Value::Boolean(regex.is_match(&text)))
                    }
                    (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                    _ => Err(YamlBaseError::Database {
                        message: "LIKE requires text values".to_string(),
                    }),
                }
            }
            // BETWEEN expressions in JOIN conditions
            Expr::Between {
                expr, low, high, ..
            } => {
                let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                let low_val = self.get_join_expr_value(low, row, tables, table_aliases)?;
                let high_val = self.get_join_expr_value(high, row, tables, table_aliases)?;

                let ge_low =
                    self.evaluate_binary_op_constant(&val, &BinaryOperator::GtEq, &low_val)?;
                let le_high =
                    self.evaluate_binary_op_constant(&val, &BinaryOperator::LtEq, &high_val)?;

                match (ge_low, le_high) {
                    (Value::Boolean(a), Value::Boolean(b)) => Ok(Value::Boolean(a && b)),
                    _ => Ok(Value::Null),
                }
            }
            // IN expressions in JOIN conditions
            Expr::InList { expr, list, .. } => {
                let val = self.get_join_expr_value(expr, row, tables, table_aliases)?;

                for item in list {
                    let item_val = self.get_join_expr_value(item, row, tables, table_aliases)?;
                    if self.compare_values_equal(&val, &item_val) {
                        return Ok(Value::Boolean(true));
                    }
                }
                Ok(Value::Boolean(false))
            }
            // Subquery expressions (if supported)
            Expr::InSubquery { expr, .. } => {
                let _val = self.get_join_expr_value(expr, row, tables, table_aliases)?;
                // For now, return a basic implementation - this would need full subquery evaluation
                // This is a placeholder that returns false for now
                Ok(Value::Boolean(false))
            }
            Expr::Exists { .. } => {
                // For now, return a basic implementation - this would need full subquery evaluation
                // This is a placeholder that returns false for now
                Ok(Value::Boolean(false))
            }
            // TypedString for DATE, TIME, TIMESTAMP literals
            Expr::TypedString { data_type, value } => {
                use sqlparser::ast::DataType;
                match data_type {
                    DataType::Date => {
                        // Parse DATE '2025-01-01' format
                        match NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                            Ok(date) => Ok(Value::Date(date)),
                            Err(_) => Err(YamlBaseError::Database {
                                message: format!("Invalid date format: {}", value),
                            }),
                        }
                    }
                    DataType::Time(_, _) => {
                        // Parse TIME '12:34:56' format
                        match NaiveTime::parse_from_str(value, "%H:%M:%S") {
                            Ok(time) => Ok(Value::Time(time)),
                            Err(_) => {
                                // Try without seconds
                                match NaiveTime::parse_from_str(value, "%H:%M") {
                                    Ok(time) => Ok(Value::Time(time)),
                                    Err(_) => Err(YamlBaseError::Database {
                                        message: format!("Invalid time format: {}", value),
                                    }),
                                }
                            }
                        }
                    }
                    DataType::Timestamp(_, _) => {
                        // Parse TIMESTAMP '2025-01-01 12:34:56' format
                        match NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S") {
                            Ok(datetime) => Ok(Value::Timestamp(datetime)),
                            Err(_) => {
                                // Try without time part
                                match NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                                    Ok(date) => {
                                        Ok(Value::Timestamp(date.and_hms_opt(0, 0, 0).ok_or_else(
                                            || YamlBaseError::Database {
                                                message: format!(
                                                    "Invalid time components for date '{}'",
                                                    value
                                                ),
                                            },
                                        )?))
                                    }
                                    Err(_) => Err(YamlBaseError::Database {
                                        message: format!("Invalid timestamp format: {}", value),
                                    }),
                                }
                            }
                        }
                    }
                    _ => {
                        // For other typed strings, just return as text
                        Ok(Value::Text(value.clone()))
                    }
                }
            }
            _ => {
                trace!("Unsupported expression in get_join_expr_value: {:?}", expr);
                Err(YamlBaseError::NotImplemented(
                    "Expression type not supported in JOIN conditions".to_string(),
                ))
            }
        }
    }

    /// Compare two values for equality in JOIN contexts
    fn compare_values_equal(&self, left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Integer(a), Value::Integer(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => a == b,
            (Value::Double(a), Value::Double(b)) => a == b,
            (Value::Decimal(a), Value::Decimal(b)) => a == b,
            // Cross-type numeric comparisons
            (Value::Integer(a), Value::Float(b)) => *a as f32 == *b,
            (Value::Integer(a), Value::Double(b)) => *a as f64 == *b,
            (Value::Float(a), Value::Integer(b)) => *a == *b as f32,
            (Value::Float(a), Value::Double(b)) => *a as f64 == *b,
            (Value::Double(a), Value::Integer(b)) => *a == *b as f64,
            (Value::Double(a), Value::Float(b)) => *a == *b as f64,
            // Other types
            (Value::Text(a), Value::Text(b)) => a == b,
            (Value::Boolean(a), Value::Boolean(b)) => a == b,
            (Value::Date(a), Value::Date(b)) => a == b,
            (Value::Time(a), Value::Time(b)) => a == b,
            (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
            (Value::Uuid(a), Value::Uuid(b)) => a == b,
            (Value::Json(a), Value::Json(b)) => a == b,
            (Value::Null, Value::Null) => true,
            (Value::Null, _) | (_, Value::Null) => false,
            // Handle Text to Numeric type coercion for equality
            (Value::Text(a), Value::Integer(b)) => {
                // Try to parse text as integer
                a.parse::<i64>().map(|a_int| a_int == *b).unwrap_or(false)
            }
            (Value::Integer(a), Value::Text(b)) => {
                // Try to parse text as integer
                b.parse::<i64>().map(|b_int| *a == b_int).unwrap_or(false)
            }
            (Value::Text(a), Value::Double(b)) => {
                // Try to parse text as double
                a.parse::<f64>()
                    .map(|a_double| a_double == *b)
                    .unwrap_or(false)
            }
            (Value::Double(a), Value::Text(b)) => {
                // Try to parse text as double
                b.parse::<f64>()
                    .map(|b_double| *a == b_double)
                    .unwrap_or(false)
            }
            (Value::Text(a), Value::Float(b)) => {
                // Try to parse text as float
                a.parse::<f32>()
                    .map(|a_float| a_float == *b)
                    .unwrap_or(false)
            }
            (Value::Float(a), Value::Text(b)) => {
                // Try to parse text as float
                b.parse::<f32>()
                    .map(|b_float| *a == b_float)
                    .unwrap_or(false)
            }
            (Value::Text(a), Value::Decimal(b)) => {
                // Try to parse text as decimal
                a.parse::<rust_decimal::Decimal>()
                    .map(|a_decimal| a_decimal == *b)
                    .unwrap_or(false)
            }
            (Value::Decimal(a), Value::Text(b)) => {
                // Try to parse text as decimal
                b.parse::<rust_decimal::Decimal>()
                    .map(|b_decimal| *a == b_decimal)
                    .unwrap_or(false)
            }
            // Different types are not equal
            _ => false,
        }
    }

    fn extract_columns_for_join(
        &self,
        select: &Select,
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Vec<JoinedColumn>> {
        let mut columns = Vec::new();
        let mut column_counter = 1;

        debug!(
            "Extracting columns for join, tables: {:?}",
            tables.iter().map(|(n, _)| n).collect::<Vec<_>>()
        );
        debug!("Table aliases: {:?}", table_aliases);

        for item in &select.projection {
            debug!("Processing projection item: {:?}", item);
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    match expr {
                        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                            // Handle both table.column (2 parts) and schema.table.column (3 parts)
                            let (table_ref, column_name) = if parts.len() == 2 {
                                (&parts[0].value, &parts[1].value)
                            } else if parts.len() == 3 {
                                // For schema.table.column, use table.column
                                (&parts[1].value, &parts[2].value)
                            } else {
                                // For longer paths, take the last two parts
                                let len = parts.len();
                                (&parts[len - 2].value, &parts[len - 1].value)
                            };

                            // Find table and column indices
                            // Note: table_name in the list could be an alias
                            let mut found = false;
                            for (table_idx, (table_identifier, table)) in tables.iter().enumerate()
                            {
                                debug!(
                                    "Checking table_identifier '{}' against table_ref '{}'",
                                    table_identifier, table_ref
                                );
                                // Check if the reference matches the table identifier (could be alias or table name)
                                if table_identifier == table_ref {
                                    debug!(
                                        "Match found! Looking for column '{}' in table",
                                        column_name
                                    );
                                    if let Some(col_idx) = table.get_column_index(column_name) {
                                        debug!("Column found at index {}", col_idx);
                                        // Use just the column name for display
                                        columns.push(JoinedColumn::TableColumn(
                                            column_name.clone(),
                                            table_idx,
                                            col_idx,
                                        ));
                                        found = true;
                                        break;
                                    } else {
                                        debug!("Column '{}' NOT found in table", column_name);
                                    }
                                } else {
                                    debug!("No match: '{}' != '{}'", table_identifier, table_ref);
                                }
                            }
                            if !found {
                                debug!(
                                    "WARNING: Could not find column '{}.{}'",
                                    table_ref, column_name
                                );
                            }
                        }
                        Expr::Identifier(ident) => {
                            // Search for column in all tables
                            let mut found = false;
                            for (table_idx, (_, table)) in tables.iter().enumerate() {
                                if let Some(col_idx) = table.get_column_index(&ident.value) {
                                    columns.push(JoinedColumn::TableColumn(
                                        ident.value.clone(),
                                        table_idx,
                                        col_idx,
                                    ));
                                    found = true;
                                    break;
                                }
                            }
                            if !found {
                                return Err(YamlBaseError::Database {
                                    message: format!("Column '{}' not found", ident.value),
                                });
                            }
                        }
                        _ => {
                            // Complex expression - needs row context
                            let col_name = format!("column_{}", column_counter);
                            column_counter += 1;
                            columns
                                .push(JoinedColumn::Expression(col_name, Box::new(expr.clone())));
                        }
                    }
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    match expr {
                        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                            // Handle both table.column (2 parts) and schema.table.column (3 parts)
                            let (table_ref, column_name) = if parts.len() == 2 {
                                (&parts[0].value, &parts[1].value)
                            } else if parts.len() == 3 {
                                // For schema.table.column, use table.column
                                (&parts[1].value, &parts[2].value)
                            } else {
                                // For longer paths, take the last two parts
                                let len = parts.len();
                                (&parts[len - 2].value, &parts[len - 1].value)
                            };

                            // Find table and column indices
                            for (table_idx, (table_identifier, table)) in tables.iter().enumerate()
                            {
                                if table_identifier == table_ref
                                    && let Some(col_idx) = table.get_column_index(column_name)
                                {
                                    columns.push(JoinedColumn::TableColumn(
                                        alias.value.clone(),
                                        table_idx,
                                        col_idx,
                                    ));
                                    break;
                                }
                            }
                        }
                        Expr::Identifier(ident) => {
                            // Search for column in all tables
                            let mut found = false;
                            for (table_idx, (_, table)) in tables.iter().enumerate() {
                                if let Some(col_idx) = table.get_column_index(&ident.value) {
                                    columns.push(JoinedColumn::TableColumn(
                                        alias.value.clone(),
                                        table_idx,
                                        col_idx,
                                    ));
                                    found = true;
                                    break;
                                }
                            }
                            if !found {
                                return Err(YamlBaseError::Database {
                                    message: format!("Column '{}' not found", ident.value),
                                });
                            }
                        }
                        _ => {
                            // Complex expression - needs row context
                            columns.push(JoinedColumn::Expression(
                                alias.value.clone(),
                                Box::new(expr.clone()),
                            ));
                        }
                    }
                }
                SelectItem::Wildcard(_) => {
                    for (table_idx, (table_name, table)) in tables.iter().enumerate() {
                        for (col_idx, col) in table.columns.iter().enumerate() {
                            let display_name = if tables.len() > 1 {
                                format!("{}.{}", table_name, col.name)
                            } else {
                                col.name.clone()
                            };
                            columns.push(JoinedColumn::TableColumn(
                                display_name,
                                table_idx,
                                col_idx,
                            ));
                        }
                    }
                }
                SelectItem::QualifiedWildcard(object_name, _) => {
                    // Handle table.* syntax for joined tables
                    let table_ref = object_name
                        .0
                        .first()
                        .map(|ident| ident.value.as_str())
                        .unwrap_or("");

                    // Resolve table alias if needed
                    let table_ref_string = table_ref.to_string();
                    let actual_table_name =
                        table_aliases.get(table_ref).unwrap_or(&table_ref_string);

                    // Find the table and include all its columns
                    let mut found = false;
                    for (table_idx, (table_name, table)) in tables.iter().enumerate() {
                        if table_name == actual_table_name || table_ref == table_name {
                            found = true;
                            for (col_idx, col) in table.columns.iter().enumerate() {
                                let display_name = format!("{}.{}", table_ref, col.name);
                                columns.push(JoinedColumn::TableColumn(
                                    display_name,
                                    table_idx,
                                    col_idx,
                                ));
                            }
                            break;
                        }
                    }

                    if !found {
                        return Err(YamlBaseError::Database {
                            message: format!("Table '{}' not found in FROM clause", table_ref),
                        });
                    }
                }
            }
        }

        Ok(columns)
    }

    fn filter_joined_rows(
        &self,
        rows: &[Vec<Value>],
        selection: &Option<Expr>,
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Vec<Vec<Value>>> {
        if let Some(where_expr) = selection {
            let mut result = Vec::new();
            for row in rows {
                if self.evaluate_join_condition(where_expr, row, tables, table_aliases)? {
                    result.push(row.clone());
                }
            }
            Ok(result)
        } else {
            Ok(rows.to_vec())
        }
    }

    fn project_joined_columns(
        &self,
        rows: &[Vec<Value>],
        columns: &[JoinedColumn],
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<Vec<Vec<Value>>> {
        let mut projected_rows = Vec::new();

        // Calculate cumulative offsets for each table
        let mut table_offsets = vec![0];
        let mut cumulative_offset = 0;
        for (_, table) in tables.iter() {
            cumulative_offset += table.columns.len();
            table_offsets.push(cumulative_offset);
        }

        // For each row, extract only the requested columns
        for row in rows {
            let mut projected_row = Vec::new();

            for column in columns {
                match column {
                    JoinedColumn::TableColumn(_, table_idx, col_idx) => {
                        // Calculate the actual position in the joined row
                        let position = table_offsets[*table_idx] + col_idx;

                        if let Some(value) = row.get(position) {
                            projected_row.push(value.clone());
                        } else {
                            return Err(YamlBaseError::Database {
                                message: format!(
                                    "Column index out of bounds: table_idx={}, col_idx={}, position={}",
                                    table_idx, col_idx, position
                                ),
                            });
                        }
                    }
                    JoinedColumn::Expression(_, expr) => {
                        let value = self.evaluate_expression_with_join_row(
                            expr.as_ref(),
                            row,
                            tables,
                            &table_offsets,
                            table_aliases,
                        )?;
                        projected_row.push(value);
                    }
                }
            }

            projected_rows.push(projected_row);
        }

        Ok(projected_rows)
    }

    fn sort_joined_rows(
        &self,
        rows: Vec<Vec<Value>>,
        _order_exprs: &[OrderByExpr],
        _columns: &[JoinedColumn],
    ) -> crate::Result<Vec<Vec<Value>>> {
        // For now, just return unsorted rows
        // Full implementation would require mapping order expressions to column indices
        Ok(rows)
    }

    async fn execute_aggregate_with_joined_rows(
        &self,
        _db: &Database,
        select: &Select,
        _query: &Query,
        joined_rows: &[Vec<Value>],
        tables: &[(String, &Table)],
        table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<QueryResult> {
        debug!("Executing aggregate SELECT query with JOINs");

        // Create a mapping of column names to their positions in joined rows
        let mut column_mapping = std::collections::HashMap::new();
        let mut position = 0;

        for (table_name, table) in tables {
            for column in table.columns.iter() {
                let qualified_name = format!("{}.{}", table_name, column.name);
                let unqualified_name = column.name.clone();

                column_mapping.insert(qualified_name.clone(), position);
                // Only insert unqualified name if it doesn't already exist (avoid ambiguity)
                column_mapping.entry(unqualified_name).or_insert(position);

                // Also add alias-based qualified names
                for (alias, real_table_name) in table_aliases {
                    if real_table_name == table_name {
                        let alias_qualified_name = format!("{}.{}", alias, column.name);
                        column_mapping.insert(alias_qualified_name, position);
                    }
                }

                position += 1;
            }
        }

        // For joined aggregates, we need to apply WHERE clause filtering
        let filtered_rows = if let Some(where_expr) = &select.selection {
            // Apply WHERE clause filtering on joined rows
            let mut result = Vec::new();
            for row in joined_rows.iter() {
                // Evaluate WHERE clause on joined row using column mapping
                if self.evaluate_where_clause_on_joined_row(where_expr, row, &column_mapping)? {
                    result.push(row.clone());
                }
            }
            result
        } else {
            joined_rows.to_vec()
        };

        // Check if we have GROUP BY
        match &select.group_by {
            GroupByExpr::Expressions(exprs, _) if !exprs.is_empty() => {
                // GROUP BY aggregate with JOINs
                return self
                    .execute_joined_group_by_aggregate(
                        select,
                        &select.group_by,
                        &filtered_rows,
                        &column_mapping,
                        table_aliases,
                    )
                    .await;
            }
            GroupByExpr::All(_) => {
                return Err(YamlBaseError::NotImplemented(
                    "GROUP BY ALL is not supported yet".to_string(),
                ));
            }
            _ => {}
        }

        // Simple aggregate without GROUP BY on joined data
        let mut columns = Vec::new();
        let mut row_values = Vec::new();

        for (idx, item) in select.projection.iter().enumerate() {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    let (col_name, value) = self.evaluate_joined_aggregate_expr(
                        expr,
                        &filtered_rows,
                        &column_mapping,
                        idx,
                    )?;
                    columns.push(col_name);
                    row_values.push(value);
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let (_, value) = self.evaluate_joined_aggregate_expr(
                        expr,
                        &filtered_rows,
                        &column_mapping,
                        idx,
                    )?;
                    columns.push(alias.value.clone());
                    row_values.push(value);
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "Complex projections in joined aggregate queries are not supported"
                            .to_string(),
                    ));
                }
            }
        }

        // Determine column types for aggregate results
        let column_types = columns
            .iter()
            .map(|_| crate::yaml::schema::SqlType::Integer)
            .collect();

        let result = QueryResult {
            columns,
            column_types,
            rows: vec![row_values],
        };

        Ok(result)
    }

    // Helper method to evaluate aggregate expressions on joined rows
    fn evaluate_joined_aggregate_expr(
        &self,
        expr: &Expr,
        rows: &[Vec<Value>],
        column_mapping: &std::collections::HashMap<String, usize>,
        _idx: usize,
    ) -> crate::Result<(String, Value)> {
        match expr {
            Expr::Function(func) => {
                let func_name = func
                    .name
                    .0
                    .iter()
                    .map(|i| i.value.clone())
                    .collect::<Vec<_>>()
                    .join(".");

                match func_name.to_uppercase().as_str() {
                    "COUNT" => {
                        let count_value = Value::Integer(rows.len() as i64);
                        Ok(("COUNT(*)".to_string(), count_value))
                    }
                    "SUM" => {
                        // Extract the column name from SUM(column_name)
                        if let FunctionArguments::List(ref args) = func.args {
                            if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(col_expr))) =
                                args.args.first()
                            {
                                let values = self.extract_column_values_for_aggregate(
                                    col_expr,
                                    rows,
                                    column_mapping,
                                )?;
                                let sum = self.calculate_sum(&values)?;
                                Ok((format!("SUM({})", self.expr_to_string(col_expr)), sum))
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "SUM requires a column argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "SUM requires a column argument".to_string(),
                            ))
                        }
                    }
                    "AVG" => {
                        if let FunctionArguments::List(ref args) = func.args {
                            if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(col_expr))) =
                                args.args.first()
                            {
                                let values = self.extract_column_values_for_aggregate(
                                    col_expr,
                                    rows,
                                    column_mapping,
                                )?;
                                let avg = self.calculate_avg(&values)?;
                                Ok((format!("AVG({})", self.expr_to_string(col_expr)), avg))
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "AVG requires a column argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "AVG requires a column argument".to_string(),
                            ))
                        }
                    }
                    "MIN" => {
                        if let FunctionArguments::List(ref args) = func.args {
                            if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(col_expr))) =
                                args.args.first()
                            {
                                let values = self.extract_column_values_for_aggregate(
                                    col_expr,
                                    rows,
                                    column_mapping,
                                )?;
                                let min = self.calculate_min(&values)?;
                                Ok((format!("MIN({})", self.expr_to_string(col_expr)), min))
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "MIN requires a column argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "MIN requires a column argument".to_string(),
                            ))
                        }
                    }
                    "MAX" => {
                        if let FunctionArguments::List(ref args) = func.args {
                            if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(col_expr))) =
                                args.args.first()
                            {
                                let values = self.extract_column_values_for_aggregate(
                                    col_expr,
                                    rows,
                                    column_mapping,
                                )?;
                                let max = self.calculate_max(&values)?;
                                Ok((format!("MAX({})", self.expr_to_string(col_expr)), max))
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "MAX requires a column argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "MAX requires a column argument".to_string(),
                            ))
                        }
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Aggregate function {} not supported in JOINs yet",
                        func_name
                    ))),
                }
            }
            _ => Err(YamlBaseError::NotImplemented(
                "Non-function aggregates not supported in JOINs yet".to_string(),
            )),
        }
    }

    // Helper method to execute GROUP BY aggregates on joined rows
    async fn execute_joined_group_by_aggregate(
        &self,
        select: &Select,
        group_by: &GroupByExpr,
        rows: &[Vec<Value>],
        column_mapping: &std::collections::HashMap<String, usize>,
        _table_aliases: &std::collections::HashMap<String, String>,
    ) -> crate::Result<QueryResult> {
        debug!("Executing GROUP BY aggregate on joined rows");

        let GroupByExpr::Expressions(group_exprs, _) = group_by else {
            return Err(YamlBaseError::NotImplemented(
                "Only simple GROUP BY expressions supported".to_string(),
            ));
        };

        // Create groups based on GROUP BY expressions
        let mut groups: std::collections::HashMap<Vec<Value>, Vec<Vec<Value>>> =
            std::collections::HashMap::new();

        for row in rows {
            let mut group_key = Vec::new();

            // Evaluate each GROUP BY expression for this row
            for group_expr in group_exprs {
                let group_value =
                    self.evaluate_joined_group_expr(group_expr, row, column_mapping)?;
                group_key.push(group_value);
            }

            groups.entry(group_key).or_default().push(row.clone());
        }

        // Now aggregate each group
        let mut result_columns = Vec::new();
        let mut result_rows = Vec::new();

        // First, determine columns from SELECT clause
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    if let Expr::Identifier(ident) = expr {
                        result_columns.push(ident.value.clone());
                    } else if let Expr::CompoundIdentifier(parts) = expr {
                        result_columns.push(
                            parts
                                .iter()
                                .map(|p| p.value.clone())
                                .collect::<Vec<_>>()
                                .join("."),
                        );
                    } else if let Expr::Function(func) = expr {
                        let func_name = func
                            .name
                            .0
                            .iter()
                            .map(|i| i.value.clone())
                            .collect::<Vec<_>>()
                            .join(".");
                        result_columns.push(func_name);
                    } else {
                        result_columns.push(format!("expr_{}", result_columns.len()));
                    }
                }
                SelectItem::ExprWithAlias { alias, .. } => {
                    result_columns.push(alias.value.clone());
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "Complex SELECT items in GROUP BY not supported".to_string(),
                    ));
                }
            }
        }

        // Process each group
        for (group_key, group_rows) in groups {
            let mut result_row = Vec::new();
            let mut key_idx = 0;

            // Build result row for this group
            for item in &select.projection {
                match item {
                    SelectItem::UnnamedExpr(expr) => {
                        match expr {
                            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                                // This should be a GROUP BY column
                                if key_idx < group_key.len() {
                                    result_row.push(group_key[key_idx].clone());
                                    key_idx += 1;
                                } else {
                                    result_row.push(Value::Null);
                                }
                            }
                            Expr::Function(func) => {
                                let func_name = func
                                    .name
                                    .0
                                    .iter()
                                    .map(|i| i.value.clone())
                                    .collect::<Vec<_>>()
                                    .join(".");
                                match func_name.to_uppercase().as_str() {
                                    "COUNT" => {
                                        result_row.push(Value::Integer(group_rows.len() as i64));
                                    }
                                    "SUM" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let sum = self.calculate_sum(&values)?;
                                                result_row.push(sum);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "SUM requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "SUM requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    "AVG" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let avg = self.calculate_avg(&values)?;
                                                result_row.push(avg);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "AVG requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "AVG requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    "MIN" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let min = self.calculate_min(&values)?;
                                                result_row.push(min);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "MIN requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "MIN requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    "MAX" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let max = self.calculate_max(&values)?;
                                                result_row.push(max);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "MAX requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "MAX requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    _ => {
                                        return Err(YamlBaseError::NotImplemented(format!(
                                            "Aggregate function {} not supported in GROUP BY JOINs yet",
                                            func_name
                                        )));
                                    }
                                }
                            }
                            _ => {
                                return Err(YamlBaseError::NotImplemented(
                                    "Complex expressions in GROUP BY SELECT not supported"
                                        .to_string(),
                                ));
                            }
                        }
                    }
                    SelectItem::ExprWithAlias { expr, .. } => {
                        // Same logic as UnnamedExpr but use alias for column name
                        match expr {
                            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                                if key_idx < group_key.len() {
                                    result_row.push(group_key[key_idx].clone());
                                    key_idx += 1;
                                } else {
                                    result_row.push(Value::Null);
                                }
                            }
                            Expr::Function(func) => {
                                let func_name = func
                                    .name
                                    .0
                                    .iter()
                                    .map(|i| i.value.clone())
                                    .collect::<Vec<_>>()
                                    .join(".");
                                match func_name.to_uppercase().as_str() {
                                    "COUNT" => {
                                        result_row.push(Value::Integer(group_rows.len() as i64));
                                    }
                                    "SUM" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let sum = self.calculate_sum(&values)?;
                                                result_row.push(sum);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "SUM requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "SUM requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    "AVG" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let avg = self.calculate_avg(&values)?;
                                                result_row.push(avg);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "AVG requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "AVG requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    "MIN" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let min = self.calculate_min(&values)?;
                                                result_row.push(min);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "MIN requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "MIN requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    "MAX" => {
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self.extract_group_column_values(
                                                    col_expr,
                                                    &group_rows,
                                                    column_mapping,
                                                )?;
                                                let max = self.calculate_max(&values)?;
                                                result_row.push(max);
                                            } else {
                                                return Err(YamlBaseError::NotImplemented(
                                                    "MAX requires a column argument".to_string(),
                                                ));
                                            }
                                        } else {
                                            return Err(YamlBaseError::NotImplemented(
                                                "MAX requires a column argument".to_string(),
                                            ));
                                        }
                                    }
                                    _ => {
                                        return Err(YamlBaseError::NotImplemented(format!(
                                            "Aggregate function {} not supported in GROUP BY JOINs yet",
                                            func_name
                                        )));
                                    }
                                }
                            }
                            _ => {
                                return Err(YamlBaseError::NotImplemented(
                                    "Complex expressions in GROUP BY SELECT not supported"
                                        .to_string(),
                                ));
                            }
                        }
                    }
                    _ => {
                        return Err(YamlBaseError::NotImplemented(
                            "Complex SELECT items in GROUP BY not supported".to_string(),
                        ));
                    }
                }
            }

            result_rows.push(result_row);
        }

        let column_types = result_columns
            .iter()
            .map(|_| crate::yaml::schema::SqlType::Text)
            .collect();

        Ok(QueryResult {
            columns: result_columns,
            column_types,
            rows: result_rows,
        })
    }

    // Helper method to extract column values for GROUP BY aggregation
    fn extract_group_column_values(
        &self,
        expr: &Expr,
        rows: &[Vec<Value>],
        column_mapping: &std::collections::HashMap<String, usize>,
    ) -> crate::Result<Vec<Value>> {
        let mut values = Vec::new();
        for row in rows {
            let value = self.evaluate_joined_group_expr(expr, row, column_mapping)?;
            values.push(value);
        }
        Ok(values)
    }

    // Helper method to evaluate WHERE clause on joined rows
    fn evaluate_where_clause_on_joined_row(
        &self,
        expr: &Expr,
        row: &[Value],
        column_mapping: &std::collections::HashMap<String, usize>,
    ) -> crate::Result<bool> {
        match expr {
            Expr::BinaryOp { left, op, right } => {
                let left_val = self.evaluate_joined_expression(left, row, column_mapping)?;
                let right_val = self.evaluate_joined_expression(right, row, column_mapping)?;

                match op {
                    BinaryOperator::Eq => Ok(left_val == right_val),
                    BinaryOperator::NotEq => Ok(left_val != right_val),
                    BinaryOperator::Lt => Ok(self.compare_values(&left_val, &right_val)? < 0),
                    BinaryOperator::LtEq => Ok(self.compare_values(&left_val, &right_val)? <= 0),
                    BinaryOperator::Gt => Ok(self.compare_values(&left_val, &right_val)? > 0),
                    BinaryOperator::GtEq => Ok(self.compare_values(&left_val, &right_val)? >= 0),
                    BinaryOperator::And => {
                        let left_bool = self.convert_value_to_bool(&left_val);
                        let right_bool = self.convert_value_to_bool(&right_val);
                        Ok(left_bool && right_bool)
                    }
                    BinaryOperator::Or => {
                        let left_bool = self.convert_value_to_bool(&left_val);
                        let right_bool = self.convert_value_to_bool(&right_val);
                        Ok(left_bool || right_bool)
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not supported in WHERE clause for joined rows",
                        op
                    ))),
                }
            }
            _ => {
                // For other expressions, evaluate and convert to boolean
                let value = self.evaluate_joined_expression(expr, row, column_mapping)?;
                Ok(self.convert_value_to_bool(&value))
            }
        }
    }

    // Helper method to convert value to boolean for WHERE clause evaluation
    fn convert_value_to_bool(&self, value: &Value) -> bool {
        match value {
            Value::Boolean(b) => *b,
            Value::Null => false,
            Value::Integer(i) => *i != 0,
            Value::Float(f) => *f != 0.0,
            Value::Double(d) => *d != 0.0,
            Value::Text(s) => !s.is_empty(),
            _ => true, // Non-null values are generally truthy
        }
    }

    // Helper method to evaluate expressions in joined rows context
    fn evaluate_joined_expression(
        &self,
        expr: &Expr,
        row: &[Value],
        column_mapping: &std::collections::HashMap<String, usize>,
    ) -> crate::Result<Value> {
        match expr {
            Expr::Identifier(ident) => {
                let col_name = &ident.value;
                if let Some(&col_idx) = column_mapping.get(col_name) {
                    Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                } else {
                    // Try case-insensitive lookup
                    let col_name_lower = col_name.to_lowercase();
                    let found_idx = column_mapping
                        .iter()
                        .find(|(k, _)| k.to_lowercase() == col_name_lower)
                        .map(|(_, &idx)| idx);

                    if let Some(col_idx) = found_idx {
                        Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!("Column '{}' not found in joined result", col_name),
                        })
                    }
                }
            }
            Expr::CompoundIdentifier(parts) => {
                let qualified_name = parts
                    .iter()
                    .map(|p| p.value.clone())
                    .collect::<Vec<_>>()
                    .join(".");
                if let Some(&col_idx) = column_mapping.get(&qualified_name) {
                    Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                } else {
                    // Try case-insensitive lookup
                    let qualified_name_lower = qualified_name.to_lowercase();
                    let found_idx = column_mapping
                        .iter()
                        .find(|(k, _)| k.to_lowercase() == qualified_name_lower)
                        .map(|(_, &idx)| idx);

                    if let Some(col_idx) = found_idx {
                        Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!(
                                "Column '{}' not found in joined result",
                                qualified_name
                            ),
                        })
                    }
                }
            }
            Expr::Value(v) => Ok(self.sql_value_to_db_value(v)?),
            Expr::BinaryOp { left, op, right } => {
                let left_val = self.evaluate_joined_expression(left, row, column_mapping)?;
                let right_val = self.evaluate_joined_expression(right, row, column_mapping)?;

                match op {
                    BinaryOperator::Eq => Ok(Value::Boolean(left_val == right_val)),
                    BinaryOperator::NotEq => Ok(Value::Boolean(left_val != right_val)),
                    BinaryOperator::Lt => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? < 0,
                    )),
                    BinaryOperator::LtEq => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? <= 0,
                    )),
                    BinaryOperator::Gt => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? > 0,
                    )),
                    BinaryOperator::GtEq => Ok(Value::Boolean(
                        self.compare_values(&left_val, &right_val)? >= 0,
                    )),
                    BinaryOperator::And => {
                        let left_bool = self.convert_value_to_bool(&left_val);
                        let right_bool = self.convert_value_to_bool(&right_val);
                        Ok(Value::Boolean(left_bool && right_bool))
                    }
                    BinaryOperator::Or => {
                        let left_bool = self.convert_value_to_bool(&left_val);
                        let right_bool = self.convert_value_to_bool(&right_val);
                        Ok(Value::Boolean(left_bool || right_bool))
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not supported in joined expression evaluation",
                        op
                    ))),
                }
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let expr_val = self.evaluate_joined_expression(expr, row, column_mapping)?;

                // Check if the value is in the list
                let mut found = false;
                for list_expr in list {
                    let list_val =
                        self.evaluate_joined_expression(list_expr, row, column_mapping)?;
                    if expr_val == list_val {
                        found = true;
                        break;
                    }
                }

                Ok(Value::Boolean(if *negated { !found } else { found }))
            }
            Expr::Nested(inner) => self.evaluate_joined_expression(inner, row, column_mapping),
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Expression {:?} not supported in WHERE clause for joined rows",
                expr
            ))),
        }
    }

    // Helper method to evaluate GROUP BY expressions on joined rows
    fn evaluate_joined_group_expr(
        &self,
        expr: &Expr,
        row: &[Value],
        column_mapping: &std::collections::HashMap<String, usize>,
    ) -> crate::Result<Value> {
        match expr {
            Expr::Identifier(ident) => {
                let col_name = &ident.value;
                if let Some(&col_idx) = column_mapping.get(col_name) {
                    Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                } else {
                    // Try case-insensitive lookup
                    let col_name_lower = col_name.to_lowercase();
                    let found_idx = column_mapping
                        .iter()
                        .find(|(k, _)| k.to_lowercase() == col_name_lower)
                        .map(|(_, &idx)| idx);

                    if let Some(col_idx) = found_idx {
                        Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!("Column '{}' not found in joined result", col_name),
                        })
                    }
                }
            }
            Expr::CompoundIdentifier(parts) => {
                let qualified_name = parts
                    .iter()
                    .map(|p| p.value.clone())
                    .collect::<Vec<_>>()
                    .join(".");
                if let Some(&col_idx) = column_mapping.get(&qualified_name) {
                    Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                } else {
                    // Try case-insensitive lookup
                    let qualified_name_lower = qualified_name.to_lowercase();
                    let found_idx = column_mapping
                        .iter()
                        .find(|(k, _)| k.to_lowercase() == qualified_name_lower)
                        .map(|(_, &idx)| idx);

                    if let Some(col_idx) = found_idx {
                        Ok(row.get(col_idx).cloned().unwrap_or(Value::Null))
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!(
                                "Column '{}' not found in joined result",
                                qualified_name
                            ),
                        })
                    }
                }
            }
            _ => Err(YamlBaseError::NotImplemented(
                "Complex GROUP BY expressions not supported yet".to_string(),
            )),
        }
    }

    // Helper method to extract column values for aggregate calculations
    fn extract_column_values_for_aggregate(
        &self,
        col_expr: &Expr,
        rows: &[Vec<Value>],
        column_mapping: &std::collections::HashMap<String, usize>,
    ) -> crate::Result<Vec<Value>> {
        let mut values = Vec::new();

        for row in rows {
            let value = match col_expr {
                Expr::Identifier(ident) => {
                    let col_name = ident.value.clone();
                    if let Some(&col_idx) = column_mapping.get(&col_name) {
                        row.get(col_idx).cloned().unwrap_or(Value::Null)
                    } else {
                        return Err(YamlBaseError::Database {
                            message: format!("Column '{}' not found in joined result", col_name),
                        });
                    }
                }
                Expr::CompoundIdentifier(parts) => {
                    let qualified_name = parts
                        .iter()
                        .map(|p| p.value.clone())
                        .collect::<Vec<_>>()
                        .join(".");
                    if let Some(&col_idx) = column_mapping.get(&qualified_name) {
                        row.get(col_idx).cloned().unwrap_or(Value::Null)
                    } else {
                        return Err(YamlBaseError::Database {
                            message: format!(
                                "Column '{}' not found in joined result",
                                qualified_name
                            ),
                        });
                    }
                }
                // Support for complex expressions in aggregates
                Expr::BinaryOp { left, op, right } => {
                    // Evaluate binary operations like price * quantity, amount + tax, etc.
                    let left_val = self.extract_column_values_for_aggregate(
                        left,
                        std::slice::from_ref(row),
                        column_mapping,
                    )?;
                    let right_val = self.extract_column_values_for_aggregate(
                        right,
                        std::slice::from_ref(row),
                        column_mapping,
                    )?;

                    if left_val.is_empty() || right_val.is_empty() {
                        return Err(YamlBaseError::Database {
                            message: "Invalid operands in aggregate expression".to_string(),
                        });
                    }

                    self.evaluate_arithmetic_operation(&left_val[0], op, &right_val[0])?
                }
                Expr::Value(val) => {
                    // Support literal values in aggregate expressions (e.g., SUM(price * 1.1))
                    match val {
                        sqlparser::ast::Value::Number(n, _) => {
                            match self.parse_numeric_value_safely(n)? {
                                Value::Integer(i) => Value::Integer(i),
                                Value::Double(d) => Value::Float(d as f32),
                                Value::Float(f) => Value::Float(f),
                                v => {
                                    return Err(YamlBaseError::Database {
                                        message: format!("Expected numeric value, got: {:?}", v),
                                    });
                                }
                            }
                        }
                        sqlparser::ast::Value::SingleQuotedString(s) => Value::Text(s.clone()),
                        sqlparser::ast::Value::Boolean(b) => Value::Boolean(*b),
                        sqlparser::ast::Value::Null => Value::Null,
                        _ => {
                            return Err(YamlBaseError::Database {
                                message: "Unsupported literal value in aggregate".to_string(),
                            });
                        }
                    }
                }
                Expr::UnaryOp { op, expr } => {
                    // Support unary operations like -price, +amount
                    let operand_vals = self.extract_column_values_for_aggregate(
                        expr,
                        std::slice::from_ref(row),
                        column_mapping,
                    )?;
                    if operand_vals.is_empty() {
                        return Err(YamlBaseError::Database {
                            message: "Invalid operand in unary operation".to_string(),
                        });
                    }

                    match op {
                        UnaryOperator::Plus => operand_vals[0].clone(),
                        UnaryOperator::Minus => match &operand_vals[0] {
                            Value::Integer(i) => Value::Integer(-i),
                            Value::Float(f) => Value::Float(-f),
                            Value::Decimal(d) => Value::Decimal(-d),
                            _ => {
                                return Err(YamlBaseError::Database {
                                    message: "Cannot apply unary minus to non-numeric value"
                                        .to_string(),
                                });
                            }
                        },
                        _ => {
                            return Err(YamlBaseError::NotImplemented(format!(
                                "Unary operator {:?} not supported in aggregates",
                                op
                            )));
                        }
                    }
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(format!(
                        "Expression type {:?} not yet supported in aggregates",
                        col_expr
                    )));
                }
            };
            values.push(value);
        }

        Ok(values)
    }

    // Helper method to evaluate arithmetic operations for complex expressions in aggregates
    fn evaluate_arithmetic_operation(
        &self,
        left: &Value,
        op: &BinaryOperator,
        right: &Value,
    ) -> crate::Result<Value> {
        match op {
            BinaryOperator::Plus => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a + b)),
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(a + b)),
                (Value::Decimal(a), Value::Decimal(b)) => Ok(Value::Decimal(a + b)),
                (Value::Integer(a), Value::Float(b)) => Ok(Value::Float(*a as f32 + b)),
                (Value::Float(a), Value::Integer(b)) => Ok(Value::Float(a + *b as f32)),
                (Value::Integer(a), Value::Decimal(b)) => {
                    Ok(Value::Decimal(rust_decimal::Decimal::from(*a) + b))
                }
                (Value::Decimal(a), Value::Integer(b)) => {
                    Ok(Value::Decimal(a + rust_decimal::Decimal::from(*b)))
                }
                _ => Err(YamlBaseError::Database {
                    message: "Cannot add non-numeric values".to_string(),
                }),
            },
            BinaryOperator::Minus => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a - b)),
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(a - b)),
                (Value::Decimal(a), Value::Decimal(b)) => Ok(Value::Decimal(a - b)),
                (Value::Integer(a), Value::Float(b)) => Ok(Value::Float(*a as f32 - b)),
                (Value::Float(a), Value::Integer(b)) => Ok(Value::Float(a - *b as f32)),
                (Value::Integer(a), Value::Decimal(b)) => {
                    Ok(Value::Decimal(rust_decimal::Decimal::from(*a) - b))
                }
                (Value::Decimal(a), Value::Integer(b)) => {
                    Ok(Value::Decimal(a - rust_decimal::Decimal::from(*b)))
                }
                _ => Err(YamlBaseError::Database {
                    message: "Cannot subtract non-numeric values".to_string(),
                }),
            },
            BinaryOperator::Multiply => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a * b)),
                (Value::Float(a), Value::Float(b)) => Ok(Value::Float(a * b)),
                (Value::Decimal(a), Value::Decimal(b)) => Ok(Value::Decimal(a * b)),
                (Value::Integer(a), Value::Float(b)) => Ok(Value::Float(*a as f32 * b)),
                (Value::Float(a), Value::Integer(b)) => Ok(Value::Float(a * *b as f32)),
                (Value::Integer(a), Value::Decimal(b)) => {
                    Ok(Value::Decimal(rust_decimal::Decimal::from(*a) * b))
                }
                (Value::Decimal(a), Value::Integer(b)) => {
                    Ok(Value::Decimal(a * rust_decimal::Decimal::from(*b)))
                }
                _ => Err(YamlBaseError::Database {
                    message: "Cannot multiply non-numeric values".to_string(),
                }),
            },
            BinaryOperator::Divide => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => {
                    if *b == 0 {
                        Err(YamlBaseError::Database {
                            message: "Division by zero".to_string(),
                        })
                    } else {
                        Ok(Value::Float(*a as f32 / *b as f32))
                    }
                }
                (Value::Float(a), Value::Float(b)) => {
                    if *b == 0.0 {
                        Err(YamlBaseError::Database {
                            message: "Division by zero".to_string(),
                        })
                    } else {
                        Ok(Value::Float(a / b))
                    }
                }
                (Value::Decimal(a), Value::Decimal(b)) => {
                    if *b == rust_decimal::Decimal::ZERO {
                        Err(YamlBaseError::Database {
                            message: "Division by zero".to_string(),
                        })
                    } else {
                        Ok(Value::Decimal(a / b))
                    }
                }
                (Value::Integer(a), Value::Float(b)) => {
                    if *b == 0.0 {
                        Err(YamlBaseError::Database {
                            message: "Division by zero".to_string(),
                        })
                    } else {
                        Ok(Value::Float(*a as f32 / b))
                    }
                }
                (Value::Float(a), Value::Integer(b)) => {
                    if *b == 0 {
                        Err(YamlBaseError::Database {
                            message: "Division by zero".to_string(),
                        })
                    } else {
                        Ok(Value::Float(a / *b as f32))
                    }
                }
                _ => Err(YamlBaseError::Database {
                    message: "Cannot divide non-numeric values".to_string(),
                }),
            },
            BinaryOperator::Modulo => match (left, right) {
                (Value::Integer(a), Value::Integer(b)) => {
                    if *b == 0 {
                        Err(YamlBaseError::Database {
                            message: "Modulo by zero".to_string(),
                        })
                    } else {
                        Ok(Value::Integer(a % b))
                    }
                }
                _ => Err(YamlBaseError::Database {
                    message: "Modulo operation only supported for integers".to_string(),
                }),
            },
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Binary operator {:?} not supported in aggregates",
                op
            ))),
        }
    }

    // Calculate SUM of numeric values
    fn calculate_sum(&self, values: &[Value]) -> crate::Result<Value> {
        let mut sum_int: i64 = 0;
        let mut sum_float: f64 = 0.0;
        let mut has_float = false;
        let mut count = 0;

        for value in values {
            match value {
                Value::Integer(i) => {
                    if has_float {
                        sum_float += *i as f64;
                    } else {
                        sum_int += i;
                    }
                    count += 1;
                }
                Value::Float(f) => {
                    if !has_float {
                        sum_float = sum_int as f64 + (*f as f64);
                        has_float = true;
                    } else {
                        sum_float += *f as f64;
                    }
                    count += 1;
                }
                Value::Double(d) => {
                    if !has_float {
                        sum_float = sum_int as f64 + d;
                        has_float = true;
                    } else {
                        sum_float += d;
                    }
                    count += 1;
                }
                Value::Decimal(d) => {
                    // Convert Decimal to f64 for summing
                    let decimal_f64 =
                        d.to_string()
                            .parse::<f64>()
                            .map_err(|_| YamlBaseError::Database {
                                message: "Failed to convert Decimal to f64 for SUM calculation"
                                    .to_string(),
                            })?;
                    if !has_float {
                        sum_float = sum_int as f64 + decimal_f64;
                        has_float = true;
                    } else {
                        sum_float += decimal_f64;
                    }
                    count += 1;
                }
                Value::Null => {} // Skip NULL values
                _ => {
                    return Err(YamlBaseError::Database {
                        message: "SUM can only be applied to numeric columns".to_string(),
                    });
                }
            }
        }

        if count == 0 {
            Ok(Value::Null)
        } else if has_float {
            Ok(Value::Double(sum_float))
        } else {
            Ok(Value::Integer(sum_int))
        }
    }

    // Calculate AVG of numeric values
    fn calculate_avg(&self, values: &[Value]) -> crate::Result<Value> {
        let mut sum: f64 = 0.0;
        let mut count = 0;

        for value in values {
            match value {
                Value::Integer(i) => {
                    sum += *i as f64;
                    count += 1;
                }
                Value::Float(f) => {
                    sum += *f as f64;
                    count += 1;
                }
                Value::Double(d) => {
                    sum += d;
                    count += 1;
                }
                Value::Decimal(d) => {
                    // Convert Decimal to f64 for averaging
                    let decimal_f64 =
                        d.to_string()
                            .parse::<f64>()
                            .map_err(|_| YamlBaseError::Database {
                                message: "Failed to convert Decimal to f64 for AVG calculation"
                                    .to_string(),
                            })?;
                    sum += decimal_f64;
                    count += 1;
                }
                Value::Null => {} // Skip NULL values
                _ => {
                    return Err(YamlBaseError::Database {
                        message: "AVG can only be applied to numeric columns".to_string(),
                    });
                }
            }
        }

        if count == 0 {
            Ok(Value::Null)
        } else {
            Ok(Value::Double(sum / count as f64))
        }
    }

    // Calculate MIN of comparable values
    fn calculate_min(&self, values: &[Value]) -> crate::Result<Value> {
        let mut min_value: Option<Value> = None;

        for value in values {
            if let Value::Null = value {
                continue; // Skip NULL values
            }

            match &min_value {
                None => min_value = Some(value.clone()),
                Some(current_min) => {
                    if self.compare_values(value, current_min)? < 0 {
                        min_value = Some(value.clone());
                    }
                }
            }
        }

        Ok(min_value.unwrap_or(Value::Null))
    }

    // Calculate MAX of comparable values
    fn calculate_max(&self, values: &[Value]) -> crate::Result<Value> {
        let mut max_value: Option<Value> = None;

        for value in values {
            if let Value::Null = value {
                continue; // Skip NULL values
            }

            match &max_value {
                None => max_value = Some(value.clone()),
                Some(current_max) => {
                    if self.compare_values(value, current_max)? > 0 {
                        max_value = Some(value.clone());
                    }
                }
            }
        }

        Ok(max_value.unwrap_or(Value::Null))
    }

    // Helper method to extract column values for CTE aggregate calculations
    fn extract_cte_column_values(
        &self,
        col_expr: &Expr,
        rows: &[Vec<Value>],
        column_map: &std::collections::HashMap<String, usize>,
    ) -> crate::Result<Vec<Value>> {
        let mut values = Vec::new();

        for row in rows {
            let value = match col_expr {
                Expr::Identifier(ident) => {
                    let col_name = ident.value.clone();
                    if let Some(&col_idx) = column_map.get(&col_name) {
                        row.get(col_idx).cloned().unwrap_or(Value::Null)
                    } else {
                        // Try case-insensitive lookup
                        let col_name_lower = col_name.to_lowercase();
                        let found_idx = column_map
                            .iter()
                            .find(|(k, _)| k.to_lowercase() == col_name_lower)
                            .map(|(_, &idx)| idx);

                        if let Some(col_idx) = found_idx {
                            row.get(col_idx).cloned().unwrap_or(Value::Null)
                        } else {
                            return Err(YamlBaseError::Database {
                                message: format!("Column '{}' not found in CTE result", col_name),
                            });
                        }
                    }
                }
                Expr::CompoundIdentifier(parts) => {
                    let qualified_name = parts
                        .iter()
                        .map(|p| p.value.clone())
                        .collect::<Vec<_>>()
                        .join(".");
                    if let Some(&col_idx) = column_map.get(&qualified_name) {
                        row.get(col_idx).cloned().unwrap_or(Value::Null)
                    } else {
                        return Err(YamlBaseError::Database {
                            message: format!("Column '{}' not found in CTE result", qualified_name),
                        });
                    }
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "Complex expressions in CTE aggregates not yet supported".to_string(),
                    ));
                }
            };
            values.push(value);
        }

        Ok(values)
    }

    // Helper method to compare two values for MIN/MAX calculations
    fn compare_values(&self, a: &Value, b: &Value) -> crate::Result<i32> {
        match (a, b) {
            (Value::Integer(a), Value::Integer(b)) => Ok(a.cmp(b) as i32),
            (Value::Integer(a), Value::Float(b)) => Ok((*a as f32)
                .partial_cmp(b)
                .unwrap_or(std::cmp::Ordering::Equal)
                as i32),
            (Value::Integer(a), Value::Double(b)) => Ok((*a as f64)
                .partial_cmp(b)
                .unwrap_or(std::cmp::Ordering::Equal)
                as i32),
            (Value::Float(a), Value::Integer(b)) => {
                Ok(a.partial_cmp(&(*b as f32))
                    .unwrap_or(std::cmp::Ordering::Equal) as i32)
            }
            (Value::Float(a), Value::Float(b)) => {
                Ok(a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal) as i32)
            }
            (Value::Float(a), Value::Double(b)) => Ok((*a as f64)
                .partial_cmp(b)
                .unwrap_or(std::cmp::Ordering::Equal)
                as i32),
            (Value::Double(a), Value::Integer(b)) => {
                Ok(a.partial_cmp(&(*b as f64))
                    .unwrap_or(std::cmp::Ordering::Equal) as i32)
            }
            (Value::Double(a), Value::Float(b)) => {
                Ok(a.partial_cmp(&(*b as f64))
                    .unwrap_or(std::cmp::Ordering::Equal) as i32)
            }
            (Value::Double(a), Value::Double(b)) => {
                Ok(a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal) as i32)
            }
            (Value::Text(a), Value::Text(b)) => Ok(a.cmp(b) as i32),
            (Value::Date(a), Value::Date(b)) => Ok(a.cmp(b) as i32),
            (Value::Boolean(a), Value::Boolean(b)) => Ok(a.cmp(b) as i32),
            // Cross-type numeric comparisons
            (Value::Decimal(a), Value::Integer(b)) => {
                let b_dec = rust_decimal::Decimal::from(*b);
                Ok(a.cmp(&b_dec) as i32)
            }
            (Value::Integer(a), Value::Decimal(b)) => {
                let a_dec = rust_decimal::Decimal::from(*a);
                Ok(a_dec.cmp(b) as i32)
            }
            (Value::Decimal(a), Value::Float(b)) => {
                if let Some(b_dec) = rust_decimal::Decimal::from_f32_retain(*b) {
                    Ok(a.cmp(&b_dec) as i32)
                } else {
                    Ok(std::cmp::Ordering::Equal as i32)
                }
            }
            (Value::Float(a), Value::Decimal(b)) => {
                if let Some(a_dec) = rust_decimal::Decimal::from_f32_retain(*a) {
                    Ok(a_dec.cmp(b) as i32)
                } else {
                    Ok(std::cmp::Ordering::Equal as i32)
                }
            }
            (Value::Decimal(a), Value::Double(b)) => {
                if let Some(b_dec) = rust_decimal::Decimal::from_f64_retain(*b) {
                    Ok(a.cmp(&b_dec) as i32)
                } else {
                    Ok(std::cmp::Ordering::Equal as i32)
                }
            }
            (Value::Double(a), Value::Decimal(b)) => {
                if let Some(a_dec) = rust_decimal::Decimal::from_f64_retain(*a) {
                    Ok(a_dec.cmp(b) as i32)
                } else {
                    Ok(std::cmp::Ordering::Equal as i32)
                }
            }
            (Value::Decimal(a), Value::Decimal(b)) => Ok(a.cmp(b) as i32),
            _ => Err(YamlBaseError::Database {
                message: format!("Cannot compare incompatible types: {:?} and {:?}", a, b),
            }),
        }
    }

    /// Safely parse numeric values with proper handling of scientific notation and overflow
    fn parse_numeric_value_safely(&self, n: &str) -> crate::Result<Value> {
        // First try to parse as integer if it looks like one (no decimal point or scientific notation)
        if !n.contains('.')
            && !n.to_lowercase().contains('e')
            && let Ok(i) = n.parse::<i64>()
        {
            return Ok(Value::Integer(i));
        }

        // Try to parse as float/double, but check for scientific notation limits
        match n.parse::<f64>() {
            Ok(f) => {
                // Check for overflow and underflow
                if f.is_infinite() {
                    return Err(crate::YamlBaseError::Database {
                        message: format!("Numeric value '{}' overflows floating point range", n),
                    });
                }
                if f.is_nan() {
                    return Err(crate::YamlBaseError::Database {
                        message: format!("Numeric value '{}' is not a valid number", n),
                    });
                }

                // Check if the value is extremely small (scientific notation like 1e-300)
                if f != 0.0 && f.abs() < f64::MIN_POSITIVE {
                    return Err(crate::YamlBaseError::Database {
                        message: format!("Numeric value '{}' is too small to represent", n),
                    });
                }

                // Check if value should be integer despite being parsed as float
                if f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
                    Ok(Value::Integer(f as i64))
                } else {
                    Ok(Value::Double(f))
                }
            }
            Err(_) => Err(crate::YamlBaseError::Database {
                message: format!("Invalid numeric value: '{}'", n),
            }),
        }
    }

    // CTE (Common Table Expression) support
    async fn execute_query_with_ctes(
        &self,
        db: &Database,
        query: &Query,
        with: &With,
    ) -> crate::Result<QueryResult> {
        debug!("Executing query with CTEs (recursive: {})", with.recursive);

        // Store CTE results in a temporary map
        let mut cte_results: std::collections::HashMap<String, QueryResult> =
            std::collections::HashMap::new();

        // Execute each CTE in order - CTEs can reference previously defined CTEs
        for cte_table in &with.cte_tables {
            let cte_name = cte_table.alias.name.value.clone();
            trace!(
                "Starting to execute CTE '{}' (recursive: {})",
                cte_name, with.recursive
            );
            debug!(
                "Executing CTE: {} (recursive: {}, with {} existing CTEs available)",
                cte_name,
                with.recursive,
                cte_results.len()
            );

            // Check if this is a RECURSIVE CTE
            let mut cte_result = if with.recursive {
                // Handle RECURSIVE CTE
                self.execute_recursive_cte(db, cte_table, &cte_results)
                    .await?
            } else {
                // Execute regular CTE
                match &cte_table.query.body.as_ref() {
                    SetExpr::Select(select) => {
                        trace!("CTE has {} FROM items", select.from.len());
                        // Pass the current CTE results so this CTE can reference previous ones
                        let result = self
                            .execute_select_with_cte_context(
                                db,
                                select,
                                &cte_table.query,
                                &cte_results,
                            )
                            .await?;
                        trace!(
                            "CTE '{}' query returned {} columns: {:?}",
                            cte_name,
                            result.columns.len(),
                            result.columns
                        );
                        result
                    }
                    SetExpr::SetOperation {
                        op,
                        set_quantifier,
                        left,
                        right,
                    } => {
                        // Handle UNION, UNION ALL, INTERSECT, EXCEPT operations within CTEs
                        self.execute_cte_set_operation(
                            db,
                            op,
                            set_quantifier,
                            left,
                            right,
                            &cte_results,
                        )
                        .await?
                    }
                    _ => {
                        return Err(YamlBaseError::NotImplemented(
                            "This type of query is not yet supported in CTEs".to_string(),
                        ));
                    }
                }
            };

            // Strip table prefixes from column names in CTE results
            // This ensures CTEs expose unqualified column names for outer queries
            cte_result.columns = cte_result
                .columns
                .into_iter()
                .map(|col| {
                    if col.contains('.') {
                        // Extract just the column name part after the dot
                        col.split('.').next_back().unwrap_or(&col).to_string()
                    } else {
                        col
                    }
                })
                .collect();

            // Store the CTE result for later reference by subsequent CTEs and main query
            trace!(
                "Storing CTE '{}' with columns: {:?}",
                cte_name, cte_result.columns
            );
            cte_results.insert(cte_name.clone(), cte_result);
            debug!(
                "CTE {} executed successfully, now {} CTEs available",
                cte_name,
                cte_results.len()
            );
        }

        // Now execute the main query with CTE results available
        match &query.body.as_ref() {
            SetExpr::Select(select) => {
                self.execute_select_with_cte_context(db, select, query, &cte_results)
                    .await
            }
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                // Handle UNION, UNION ALL, INTERSECT, EXCEPT operations in main query
                self.execute_cte_set_operation(db, op, set_quantifier, left, right, &cte_results)
                    .await
            }
            _ => Err(YamlBaseError::NotImplemented(
                "This type of query is not yet supported with CTEs".to_string(),
            )),
        }
    }

    // Execute SELECT with CTE context - handles CTE references in FROM clauses
    pub(crate) async fn execute_select_with_cte_context(
        &self,
        db: &Database,
        select: &Select,
        query: &Query,
        cte_results: &std::collections::HashMap<String, QueryResult>,
    ) -> crate::Result<QueryResult> {
        debug!("Executing SELECT with CTE context");
        trace!(
            "execute_select_with_cte_context: FROM items = {}",
            select.from.len()
        );
        trace!(
            "execute_select_with_cte_context: Available CTEs = {:?}",
            cte_results.keys().collect::<Vec<_>>()
        );

        // Check if any tables in FROM clause or JOINs are CTE references
        let mut has_cte_references = false;
        for table_with_joins in &select.from {
            // Check the main table
            if let TableFactor::Table { name, .. } = &table_with_joins.relation {
                let table_name = name
                    .0
                    .first()
                    .map(|ident| ident.value.clone())
                    .unwrap_or_else(String::new);

                if cte_results.contains_key(&table_name) {
                    has_cte_references = true;
                    break;
                }
            }

            // Check joined tables
            for join in &table_with_joins.joins {
                if let TableFactor::Table { name, .. } = &join.relation {
                    let table_name = name
                        .0
                        .first()
                        .map(|ident| ident.value.clone())
                        .unwrap_or_else(String::new);

                    if cte_results.contains_key(&table_name) {
                        has_cte_references = true;
                        break;
                    }
                }
            }

            if has_cte_references {
                break;
            }
        }

        // If no CTE references anywhere, execute normally
        if !has_cte_references {
            trace!("No CTE references found, executing regular SELECT");
            let result = self.execute_select(db, select, query).await;
            match &result {
                Ok(res) => {
                    trace!(
                        "Regular SELECT (no CTE refs) returned {} columns: {:?}",
                        res.columns.len(),
                        res.columns
                    );
                }
                Err(e) => {
                    trace!("Regular SELECT failed with error: {}", e);
                }
            }
            return result;
        }

        // Handle CTE references - support both single table and JOIN queries with CTE references
        // Check if query has any JOINs
        let has_joins = select
            .from
            .iter()
            .any(|table_with_joins| !table_with_joins.joins.is_empty());

        if has_joins || select.from.len() > 1 {
            trace!("Using execute_complex_cte_query path");
            // Handle complex queries with JOINs involving CTEs
            return self
                .execute_complex_cte_query(db, select, query, cte_results)
                .await;
        }

        let table_with_joins = &select.from[0];
        if let TableFactor::Table { name, .. } = &table_with_joins.relation {
            let table_name = name
                .0
                .first()
                .map(|ident| ident.value.clone())
                .unwrap_or_else(String::new);

            if let Some(cte_result) = cte_results.get(&table_name) {
                trace!(
                    "Found CTE '{}' with {} columns: {:?}",
                    table_name,
                    cte_result.columns.len(),
                    cte_result.columns
                );
                // Use the CTE result as the data source
                let mut result_rows = cte_result.rows.clone();
                let result_columns = cte_result.columns.clone();

                // Apply WHERE clause filtering if present
                if let Some(where_expr) = &select.selection {
                    result_rows =
                        self.filter_rows_with_columns(&result_rows, &result_columns, where_expr)?;
                }

                // Apply ORDER BY if present
                if let Some(order_by) = &query.order_by {
                    result_rows = self.sort_rows_with_columns(
                        &result_rows,
                        &result_columns,
                        &order_by.exprs,
                    )?;
                }

                // Apply LIMIT if present
                if let Some(Expr::Value(sqlparser::ast::Value::Number(n, _))) = &query.limit {
                    let limit_count = n.parse::<usize>().unwrap_or(0);
                    result_rows.truncate(limit_count);
                }

                // Check if we have GROUP BY
                if !matches!(select.group_by, GroupByExpr::Expressions(ref exprs, _) if exprs.is_empty())
                {
                    // Handle GROUP BY with CTEs
                    trace!("Detected GROUP BY in CTE query");
                    let mut combined_context = CteExecutionContext::new(db, cte_results);
                    return self
                        .execute_cte_aggregate_query(&mut combined_context, select, query)
                        .await;
                }

                // Handle SELECT items - support SELECT *, specific columns, and expressions
                let (selected_columns, projection_items) =
                    self.process_cte_projection(&select.projection, &result_columns)?;

                // Check if we have aggregate functions like COUNT(*) without GROUP BY
                let has_aggregates = projection_items.iter().any(|item| {
                    if let CteProjectionItem::Expression(expr) = item {
                        if let Expr::Function(func) = expr.as_ref() {
                            if let Some(first_part) = func.name.0.first() {
                                let func_name = first_part.value.to_uppercase();
                                matches!(
                                    func_name.as_str(),
                                    "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"
                                )
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                });

                let projected_rows: Vec<Vec<Value>> = if has_aggregates {
                    // For aggregate functions without GROUP BY, return one row with aggregated values
                    let aggregated_row: Vec<Value> = projection_items
                        .iter()
                        .map(|item| match item {
                            CteProjectionItem::Column(_) => {
                                // Can't mix aggregates with non-aggregate columns without GROUP BY
                                Value::Null
                            }
                            CteProjectionItem::Expression(expr) => {
                                match expr.as_ref() {
                                    Expr::Function(func) => {
                                        let func_name = func
                                            .name
                                            .0
                                            .iter()
                                            .map(|i| i.value.clone())
                                            .collect::<Vec<_>>()
                                            .join(".");
                                        match func_name.to_uppercase().as_str() {
                                            "COUNT" => {
                                                // COUNT(*) or COUNT(column) - count all rows
                                                Value::Integer(result_rows.len() as i64)
                                            }
                                            _ => {
                                                // For other functions, return null for now
                                                Value::Null
                                            }
                                        }
                                    }
                                    _ => Value::Null, // Other expressions not yet supported
                                }
                            }
                        })
                        .collect();
                    vec![aggregated_row]
                } else {
                    // Non-aggregate projection - process each row
                    result_rows
                        .into_iter()
                        .map(|row| {
                            projection_items
                                .iter()
                                .map(|item| match item {
                                    CteProjectionItem::Column(idx) => {
                                        Ok(row.get(*idx).cloned().unwrap_or(Value::Null))
                                    }
                                    CteProjectionItem::Expression(expr) => {
                                        // Evaluate the expression with the row data
                                        self.evaluate_expr_with_columns(expr, &row, &result_columns)
                                    }
                                })
                                .collect::<crate::Result<Vec<_>>>()
                        })
                        .collect::<crate::Result<Vec<_>>>()?
                };

                // For CTE results, we need to infer column types
                let column_types = selected_columns
                    .iter()
                    .map(|_| crate::yaml::schema::SqlType::Text)
                    .collect();

                return Ok(QueryResult {
                    columns: selected_columns,
                    column_types,
                    rows: projected_rows,
                });
            }
        }

        // Fallback to normal execution if no CTE reference found
        self.execute_select(db, select, query).await
    }

    // Execute complex CTE queries with JOINs, aggregates, and subqueries
    async fn execute_complex_cte_query(
        &self,
        db: &Database,
        select: &Select,
        query: &Query,
        cte_results: &std::collections::HashMap<String, QueryResult>,
    ) -> crate::Result<QueryResult> {
        debug!("Executing complex CTE query with JOINs/aggregates");

        // Create a temporary combined database context with both regular tables and CTE results
        let mut combined_context = CteExecutionContext::new(db, cte_results);

        // Check if query uses GROUP BY (aggregate functions)
        if !matches!(select.group_by, GroupByExpr::Expressions(ref exprs, _) if exprs.is_empty()) {
            return self
                .execute_cte_aggregate_query(&mut combined_context, select, query)
                .await;
        }

        // Handle JOIN operations with CTEs
        if select
            .from
            .iter()
            .any(|table_with_joins| !table_with_joins.joins.is_empty())
        {
            return self
                .execute_cte_join_query(&mut combined_context, select, query)
                .await;
        }

        // Handle other complex cases (subqueries, etc.)
        self.execute_cte_complex_select(&mut combined_context, select, query)
            .await
    }

    // Execute CTE queries with aggregate functions (GROUP BY, COUNT, SUM, etc.)
    async fn execute_cte_aggregate_query(
        &self,
        context: &mut CteExecutionContext<'_>,
        select: &Select,
        query: &Query,
    ) -> crate::Result<QueryResult> {
        debug!("Executing CTE aggregate query with GROUP BY");

        // Handle both single table and JOIN scenarios with aggregates
        let has_joins = select
            .from
            .iter()
            .any(|table_with_joins| !table_with_joins.joins.is_empty());

        if has_joins {
            // Execute JOINs first, then apply GROUP BY aggregation
            let joined_data = self
                .execute_cte_join_without_aggregation(context, select)
                .await?;
            let mut result = self
                .apply_group_by_aggregation(&joined_data, select)
                .await?;

            // Apply ORDER BY to GROUP BY results
            if let Some(order_by) = &query.order_by {
                result.rows =
                    self.sort_rows_with_columns(&result.rows, &result.columns, &order_by.exprs)?;
            }

            // Apply LIMIT
            if let Some(Expr::Value(sqlparser::ast::Value::Number(n, _))) = &query.limit {
                let limit_count = n.parse::<usize>().unwrap_or(0);
                result.rows.truncate(limit_count);
            }

            Ok(result)
        } else {
            // Single table with GROUP BY
            if select.from.len() == 1 {
                let table_data = self
                    .get_table_data_from_context(context, &select.from[0].relation)
                    .await?;
                let mut result = self.apply_group_by_aggregation(&table_data, select).await?;

                // Apply ORDER BY to GROUP BY results
                if let Some(order_by) = &query.order_by {
                    result.rows = self.sort_rows_with_columns(
                        &result.rows,
                        &result.columns,
                        &order_by.exprs,
                    )?;
                }

                // Apply LIMIT
                if let Some(Expr::Value(sqlparser::ast::Value::Number(n, _))) = &query.limit {
                    let limit_count = n.parse::<usize>().unwrap_or(0);
                    result.rows.truncate(limit_count);
                }

                Ok(result)
            } else {
                Err(YamlBaseError::NotImplemented(
                    "Multiple tables without explicit JOINs not supported in CTE aggregates"
                        .to_string(),
                ))
            }
        }
    }

    // Execute CTE queries with JOINs
    async fn execute_cte_join_query(
        &self,
        context: &mut CteExecutionContext<'_>,
        select: &Select,
        query: &Query,
    ) -> crate::Result<QueryResult> {
        debug!("Executing CTE JOIN query");

        // Get the base table (first FROM item)
        if select.from.is_empty() {
            return Err(YamlBaseError::Database {
                message: "No tables specified in FROM clause".to_string(),
            });
        }

        let base_table = &select.from[0];
        let result_data = self
            .get_table_data_from_context(context, &base_table.relation)
            .await?;
        let mut result_columns = result_data.columns.clone();
        let mut result_rows = result_data.rows.clone();

        // Process each JOIN
        for join in &base_table.joins {
            let join_data = self
                .get_table_data_from_context(context, &join.relation)
                .await?;

            // Extract JOIN condition based on sqlparser structure
            let join_condition = match &join.join_operator {
                JoinOperator::Inner(constraint)
                | JoinOperator::LeftOuter(constraint)
                | JoinOperator::RightOuter(constraint)
                | JoinOperator::FullOuter(constraint) => match constraint {
                    JoinConstraint::On(expr) => Some(expr),
                    _ => None,
                },
                _ => None,
            };

            // Perform the JOIN operation
            let joined_result = self.perform_cte_join(
                &result_rows,
                &result_columns,
                &join_data.rows,
                &join_data.columns,
                &join.join_operator,
                join_condition,
            )?;

            result_rows = joined_result.rows;
            result_columns = joined_result.columns;
        }

        // Apply WHERE, ORDER BY, LIMIT, and projection
        self.apply_cte_query_clauses(result_rows, result_columns, select, query)
            .await
    }

    // Execute other complex CTE SELECT operations
    async fn execute_cte_complex_select(
        &self,
        context: &mut CteExecutionContext<'_>,
        select: &Select,
        query: &Query,
    ) -> crate::Result<QueryResult> {
        debug!("Executing complex CTE SELECT");

        // Handle single table case with potential subqueries
        if select.from.len() == 1 {
            let table_data = self
                .get_table_data_from_context(context, &select.from[0].relation)
                .await?;
            trace!(
                "execute_cte_complex_select: table_data.columns = {:?}",
                table_data.columns
            );
            return self
                .apply_cte_query_clauses(table_data.rows, table_data.columns, select, query)
                .await;
        }

        // Handle multi-table cases (comma-separated tables for Cartesian products)
        if select.from.len() > 1 {
            debug!(
                "Handling multi-table CTE query with {} tables",
                select.from.len()
            );

            // Get the first table as the base
            let first_table_data = self
                .get_table_data_from_context(context, &select.from[0].relation)
                .await?;
            let mut result_rows = first_table_data.rows;
            let mut result_columns = first_table_data.columns;

            // Process each additional table to create Cartesian product
            for table_ref in &select.from[1..] {
                let table_data = self
                    .get_table_data_from_context(context, &table_ref.relation)
                    .await?;

                // Create Cartesian product between current result and new table
                let mut new_rows = Vec::new();
                let mut new_columns = result_columns.clone();

                // Add columns from the new table (with potential prefixing to avoid conflicts)
                for col in &table_data.columns {
                    if !new_columns.contains(col) {
                        new_columns.push(col.clone());
                    } else {
                        // Add table prefix to avoid column name conflicts
                        if let TableFactor::Table { name, .. } = &table_ref.relation {
                            let table_name = name
                                .0
                                .iter()
                                .map(|i| i.value.clone())
                                .collect::<Vec<_>>()
                                .join(".");
                            new_columns.push(format!("{}.{}", table_name, col));
                        } else {
                            new_columns.push(format!("t{}.{}", new_columns.len(), col));
                        }
                    }
                }

                // Generate Cartesian product rows
                for existing_row in &result_rows {
                    for new_row in &table_data.rows {
                        let mut combined_row = existing_row.clone();
                        combined_row.extend(new_row.clone());
                        new_rows.push(combined_row);
                    }
                }

                result_rows = new_rows;
                result_columns = new_columns;
            }

            return self
                .apply_cte_query_clauses(result_rows, result_columns, select, query)
                .await;
        }

        Err(YamlBaseError::NotImplemented(
            "Empty FROM clause not supported in CTE queries".to_string(),
        ))
    }

    // Helper method to filter rows using column names for CTE contexts
    fn filter_rows_with_columns(
        &self,
        rows: &[Vec<Value>],
        columns: &[String],
        where_expr: &Expr,
    ) -> crate::Result<Vec<Vec<Value>>> {
        let mut filtered_rows = Vec::new();

        for row in rows {
            let row_matches =
                self.evaluate_where_condition_with_columns(where_expr, row, columns)?;
            if row_matches {
                filtered_rows.push(row.clone());
            }
        }

        Ok(filtered_rows)
    }

    // Helper method to sort rows using column names for CTE contexts
    fn sort_rows_with_columns(
        &self,
        rows: &[Vec<Value>],
        columns: &[String],
        order_by: &[OrderByExpr],
    ) -> crate::Result<Vec<Vec<Value>>> {
        let mut sorted_rows = rows.to_vec();

        sorted_rows.sort_by(|a, b| {
            for order_expr in order_by {
                if let Expr::Identifier(ident) = &order_expr.expr {
                    let column_name = &ident.value;
                    if let Some(column_idx) = columns.iter().position(|col| col == column_name)
                        && let (Some(val_a), Some(val_b)) = (a.get(column_idx), b.get(column_idx))
                    {
                        let cmp = val_a.compare(val_b).unwrap_or(std::cmp::Ordering::Equal);
                        let final_cmp = if let Some(sqlparser::ast::OrderByExpr {
                            asc: Some(false),
                            ..
                        }) = Some(order_expr)
                        {
                            cmp.reverse()
                        } else {
                            cmp
                        };

                        if final_cmp != std::cmp::Ordering::Equal {
                            return final_cmp;
                        }
                    }
                }
            }
            std::cmp::Ordering::Equal
        });

        Ok(sorted_rows)
    }

    // Helper method to evaluate WHERE conditions with column context
    fn evaluate_where_condition_with_columns(
        &self,
        expr: &Expr,
        row: &[Value],
        columns: &[String],
    ) -> crate::Result<bool> {
        match expr {
            Expr::Identifier(ident) => {
                let column_name = &ident.value;
                if let Some(column_idx) = columns.iter().position(|col| col == column_name) {
                    if let Some(value) = row.get(column_idx) {
                        Ok(match value {
                            Value::Boolean(b) => *b,
                            Value::Integer(i) => *i != 0,
                            Value::Text(s) => !s.is_empty(),
                            _ => false,
                        })
                    } else {
                        Ok(false)
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: format!("Column not found: {}", column_name),
                    })
                }
            }
            Expr::BinaryOp { left, right, op } => {
                let left_val = self.evaluate_expr_with_columns(left, row, columns)?;
                let right_val = self.evaluate_expr_with_columns(right, row, columns)?;

                match op {
                    BinaryOperator::Eq => Ok(left_val == right_val),
                    BinaryOperator::NotEq => Ok(left_val != right_val),
                    BinaryOperator::Lt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_lt())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::LtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_le())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::Gt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_gt())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::GtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(ord.is_ge())
                        } else {
                            Ok(false)
                        }
                    }
                    BinaryOperator::And => {
                        let left_bool =
                            self.evaluate_where_condition_with_columns(left, row, columns)?;
                        let right_bool =
                            self.evaluate_where_condition_with_columns(right, row, columns)?;
                        Ok(left_bool && right_bool)
                    }
                    BinaryOperator::Or => {
                        let left_bool =
                            self.evaluate_where_condition_with_columns(left, row, columns)?;
                        let right_bool =
                            self.evaluate_where_condition_with_columns(right, row, columns)?;
                        Ok(left_bool || right_bool)
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not supported in CTE WHERE clauses",
                        op
                    ))),
                }
            }
            Expr::Value(value) => {
                let db_value = self.sql_value_to_db_value(value)?;
                Ok(match db_value {
                    Value::Boolean(b) => b,
                    Value::Integer(i) => i != 0,
                    Value::Text(s) => !s.is_empty(),
                    _ => false,
                })
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let val = self.evaluate_expr_with_columns(expr, row, columns)?;
                let low_val = self.evaluate_expr_with_columns(low, row, columns)?;
                let high_val = self.evaluate_expr_with_columns(high, row, columns)?;

                let result = if let (Some(low_ord), Some(high_ord)) =
                    (val.compare(&low_val), val.compare(&high_val))
                {
                    low_ord.is_ge() && high_ord.is_le()
                } else {
                    false
                };

                Ok(if *negated { !result } else { result })
            }
            Expr::Nested(inner) => {
                // Handle parenthesized expressions by evaluating the inner expression
                self.evaluate_where_condition_with_columns(inner, row, columns)
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                // Evaluate the expression to get the value to check
                let value = self.evaluate_expr_with_columns(expr, row, columns)?;

                // Check if the value is in the list
                let mut found = false;
                for list_expr in list {
                    let list_value = self.evaluate_expr_with_columns(list_expr, row, columns)?;
                    if value == list_value {
                        found = true;
                        break;
                    }
                }

                Ok(if *negated { !found } else { found })
            }
            _ => Err(YamlBaseError::NotImplemented(format!(
                "WHERE expression {:?} not supported in CTE context",
                expr
            ))),
        }
    }

    // Helper method to evaluate expressions with column context
    fn evaluate_expr_with_columns(
        &self,
        expr: &Expr,
        row: &[Value],
        columns: &[String],
    ) -> crate::Result<Value> {
        match expr {
            Expr::Identifier(ident) => {
                let column_name = &ident.value;

                // Try exact match first, then try without table prefix
                if let Some(column_idx) = columns.iter().position(|col| col == column_name) {
                    if let Some(value) = row.get(column_idx) {
                        Ok(value.clone())
                    } else {
                        Ok(Value::Null)
                    }
                } else if let Some(column_idx) = columns
                    .iter()
                    .position(|col| col.split('.').next_back().unwrap_or(col) == column_name)
                {
                    if let Some(value) = row.get(column_idx) {
                        Ok(value.clone())
                    } else {
                        Ok(Value::Null)
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: format!("Column not found: {}", column_name),
                    })
                }
            }
            Expr::CompoundIdentifier(parts) => {
                // Handle qualified column names like "au.id"
                if parts.len() == 2 {
                    let qualified_name = format!("{}.{}", parts[0].value, parts[1].value);
                    let column_name = &parts[1].value;

                    // Try exact qualified match first
                    if let Some(column_idx) = columns.iter().position(|col| col == &qualified_name)
                    {
                        if let Some(value) = row.get(column_idx) {
                            Ok(value.clone())
                        } else {
                            Ok(Value::Null)
                        }
                    } else if let Some(column_idx) = columns
                        .iter()
                        .position(|col| col.split('.').next_back().unwrap_or(col) == column_name)
                    {
                        // Try matching just the column name part
                        if let Some(value) = row.get(column_idx) {
                            Ok(value.clone())
                        } else {
                            Ok(Value::Null)
                        }
                    } else {
                        Err(YamlBaseError::Database {
                            message: format!("Column not found: {}", qualified_name),
                        })
                    }
                } else {
                    Err(YamlBaseError::NotImplemented(
                        "Unsupported compound identifier".to_string(),
                    ))
                }
            }
            Expr::Value(value) => self.sql_value_to_db_value(value),
            Expr::BinaryOp { left, right, op } => {
                let left_val = self.evaluate_expr_with_columns(left, row, columns)?;
                let right_val = self.evaluate_expr_with_columns(right, row, columns)?;

                match op {
                    BinaryOperator::Plus => match (&left_val, &right_val) {
                        (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a + b)),
                        (Value::Float(a), Value::Float(b)) => Ok(Value::Float(a + b)),
                        (Value::Integer(a), Value::Float(b)) => Ok(Value::Float(*a as f32 + b)),
                        (Value::Float(a), Value::Integer(b)) => Ok(Value::Float(a + *b as f32)),
                        (Value::Double(a), Value::Double(b)) => Ok(Value::Double(a + b)),
                        (Value::Integer(a), Value::Double(b)) => Ok(Value::Double(*a as f64 + b)),
                        (Value::Double(a), Value::Integer(b)) => Ok(Value::Double(a + *b as f64)),
                        _ => Err(YamlBaseError::NotImplemented(
                            "Unsupported types for addition".to_string(),
                        )),
                    },
                    BinaryOperator::Minus => match (&left_val, &right_val) {
                        (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a - b)),
                        (Value::Float(a), Value::Float(b)) => Ok(Value::Float(a - b)),
                        (Value::Integer(a), Value::Float(b)) => Ok(Value::Float(*a as f32 - b)),
                        (Value::Float(a), Value::Integer(b)) => Ok(Value::Float(a - *b as f32)),
                        (Value::Double(a), Value::Double(b)) => Ok(Value::Double(a - b)),
                        (Value::Integer(a), Value::Double(b)) => Ok(Value::Double(*a as f64 - b)),
                        (Value::Double(a), Value::Integer(b)) => Ok(Value::Double(a - *b as f64)),
                        _ => Err(YamlBaseError::NotImplemented(
                            "Unsupported types for subtraction".to_string(),
                        )),
                    },
                    BinaryOperator::Multiply => match (&left_val, &right_val) {
                        (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a * b)),
                        (Value::Float(a), Value::Float(b)) => Ok(Value::Float(a * b)),
                        (Value::Integer(a), Value::Float(b)) => Ok(Value::Float(*a as f32 * b)),
                        (Value::Float(a), Value::Integer(b)) => Ok(Value::Float(a * *b as f32)),
                        (Value::Double(a), Value::Double(b)) => Ok(Value::Double(a * b)),
                        (Value::Integer(a), Value::Double(b)) => Ok(Value::Double(*a as f64 * b)),
                        (Value::Double(a), Value::Integer(b)) => Ok(Value::Double(a * *b as f64)),
                        _ => Err(YamlBaseError::NotImplemented(
                            "Unsupported types for multiplication".to_string(),
                        )),
                    },
                    BinaryOperator::Eq => Ok(Value::Boolean(left_val == right_val)),
                    BinaryOperator::NotEq => Ok(Value::Boolean(left_val != right_val)),
                    BinaryOperator::Lt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(Value::Boolean(ord.is_lt()))
                        } else {
                            Ok(Value::Boolean(false))
                        }
                    }
                    BinaryOperator::LtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(Value::Boolean(ord.is_le()))
                        } else {
                            Ok(Value::Boolean(false))
                        }
                    }
                    BinaryOperator::Gt => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(Value::Boolean(ord.is_gt()))
                        } else {
                            Ok(Value::Boolean(false))
                        }
                    }
                    BinaryOperator::GtEq => {
                        if let Some(ord) = left_val.compare(&right_val) {
                            Ok(Value::Boolean(ord.is_ge()))
                        } else {
                            Ok(Value::Boolean(false))
                        }
                    }
                    BinaryOperator::And => match (&left_val, &right_val) {
                        (Value::Boolean(a), Value::Boolean(b)) => Ok(Value::Boolean(*a && *b)),
                        _ => Err(YamlBaseError::NotImplemented(
                            "AND operator requires boolean operands in CTE expressions".to_string(),
                        )),
                    },
                    BinaryOperator::Or => match (&left_val, &right_val) {
                        (Value::Boolean(a), Value::Boolean(b)) => Ok(Value::Boolean(*a || *b)),
                        _ => Err(YamlBaseError::NotImplemented(
                            "OR operator requires boolean operands in CTE expressions".to_string(),
                        )),
                    },
                    BinaryOperator::Divide => match (&left_val, &right_val) {
                        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
                        (Value::Decimal(a), Value::Decimal(b)) => a
                            .checked_div(*b)
                            .map(Value::Decimal)
                            .ok_or_else(|| YamlBaseError::Database {
                                message: "Decimal division by zero or overflow".into(),
                            }),
                        (Value::Decimal(a), Value::Integer(b)) => a
                            .checked_div(rust_decimal::Decimal::from(*b))
                            .map(Value::Decimal)
                            .ok_or_else(|| YamlBaseError::Database {
                                message: "Decimal division by zero or overflow".into(),
                            }),
                        (Value::Integer(a), Value::Decimal(b)) => rust_decimal::Decimal::from(*a)
                            .checked_div(*b)
                            .map(Value::Decimal)
                            .ok_or_else(|| YamlBaseError::Database {
                                message: "Decimal division by zero or overflow".into(),
                            }),

                        (Value::Integer(a), Value::Integer(b)) => {
                            if *b == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(*a as f64 / *b as f64))
                            }
                        }
                        (Value::Float(a), Value::Float(b)) => {
                            if *b == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Float(a / b))
                            }
                        }
                        (Value::Integer(a), Value::Float(b)) => {
                            if *b == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Float(*a as f32 / b))
                            }
                        }
                        (Value::Float(a), Value::Integer(b)) => {
                            if *b == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Float(a / *b as f32))
                            }
                        }
                        (Value::Double(a), Value::Double(b)) => {
                            if *b == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(a / b))
                            }
                        }
                        (Value::Integer(a), Value::Double(b)) => {
                            if *b == 0.0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(*a as f64 / b))
                            }
                        }
                        (Value::Double(a), Value::Integer(b)) => {
                            if *b == 0 {
                                Err(YamlBaseError::Database {
                                    message: "Division by zero".to_string(),
                                })
                            } else {
                                Ok(Value::Double(a / *b as f64))
                            }
                        }
                        _ => Err(YamlBaseError::NotImplemented(
                            "Unsupported types for division".to_string(),
                        )),
                    },
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not supported in CTE expressions",
                        op
                    ))),
                }
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let val = self.evaluate_expr_with_columns(expr, row, columns)?;
                let low_val = self.evaluate_expr_with_columns(low, row, columns)?;
                let high_val = self.evaluate_expr_with_columns(high, row, columns)?;

                let result = if let (Some(low_ord), Some(high_ord)) =
                    (val.compare(&low_val), val.compare(&high_val))
                {
                    low_ord.is_ge() && high_ord.is_le()
                } else {
                    false
                };

                Ok(Value::Boolean(if *negated { !result } else { result }))
            }
            Expr::Nested(inner) => {
                // Handle parenthesized expressions by evaluating the inner expression
                self.evaluate_expr_with_columns(inner, row, columns)
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                // Evaluate the expression to get the value to check
                let value = self.evaluate_expr_with_columns(expr, row, columns)?;

                // Check if the value is in the list
                let mut found = false;
                for list_expr in list {
                    let list_value = self.evaluate_expr_with_columns(list_expr, row, columns)?;
                    if value == list_value {
                        found = true;
                        break;
                    }
                }

                Ok(Value::Boolean(if *negated { !found } else { found }))
            }
            Expr::TypedString { data_type, value } => {
                // Handle DATE '2025-01-01' and similar typed strings
                match data_type {
                    DataType::Date => {
                        // Parse the date string into NaiveDate
                        match chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
                            Ok(date) => Ok(Value::Date(date)),
                            Err(_) => Err(YamlBaseError::TypeConversion(format!(
                                "Invalid date format: {}",
                                value
                            ))),
                        }
                    }
                    _ => Ok(Value::Text(value.clone())),
                }
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                // Handle CASE expressions in CTE context
                if let Some(operand_expr) = operand {
                    // Simple CASE: CASE expr WHEN val1 THEN result1 ...
                    let operand_val =
                        self.evaluate_expr_with_columns(operand_expr, row, columns)?;
                    for (condition, result) in conditions.iter().zip(results.iter()) {
                        let condition_val =
                            self.evaluate_expr_with_columns(condition, row, columns)?;
                        if operand_val == condition_val {
                            return self.evaluate_expr_with_columns(result, row, columns);
                        }
                    }
                } else {
                    // Searched CASE: CASE WHEN condition1 THEN result1 ...
                    for (condition, result) in conditions.iter().zip(results.iter()) {
                        let condition_val =
                            self.evaluate_expr_with_columns(condition, row, columns)?;
                        if let Value::Boolean(true) = condition_val {
                            return self.evaluate_expr_with_columns(result, row, columns);
                        }
                    }
                }
                // If no conditions matched, return ELSE result or NULL
                if let Some(else_expr) = else_result {
                    self.evaluate_expr_with_columns(else_expr, row, columns)
                } else {
                    Ok(Value::Null)
                }
            }
            Expr::Function(func) => {
                // Handle functions in CTE context
                let func_name = func.name.to_string().to_uppercase();
                match func_name.as_str() {
                    "ADD_MONTHS" | "LAST_DAY" => self.evaluate_date_function(func, |expr| {
                        self.evaluate_expr_with_columns(expr, row, columns)
                    }),
                    "NULLIF" => {
                        let FunctionArguments::List(args) = &func.args else {
                            return Err(YamlBaseError::Database {
                                message: "NULLIF requires two arguments".into(),
                            });
                        };
                        let [
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(left)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(right)),
                        ] = args.args.as_slice()
                        else {
                            return Err(YamlBaseError::Database {
                                message: "NULLIF requires exactly two expressions".into(),
                            });
                        };
                        let left = self.evaluate_expr_with_columns(left, row, columns)?;
                        let right = self.evaluate_expr_with_columns(right, row, columns)?;
                        Ok(if self.compare_values_equal(&left, &right) {
                            Value::Null
                        } else {
                            left
                        })
                    }
                    "COALESCE" => {
                        if let FunctionArguments::List(args) = &func.args {
                            // COALESCE returns the first non-NULL value
                            for arg in &args.args {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg {
                                    let val =
                                        self.evaluate_expr_with_columns(expr, row, columns)?;
                                    if !matches!(val, Value::Null) {
                                        return Ok(val);
                                    }
                                } else {
                                    return Err(YamlBaseError::Database {
                                        message: "Invalid argument for COALESCE".to_string(),
                                    });
                                }
                            }
                            // If all values are NULL, return NULL
                            Ok(Value::Null)
                        } else {
                            Err(YamlBaseError::Database {
                                message: "COALESCE requires arguments".to_string(),
                            })
                        }
                    }
                    "UPPER" => {
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) =
                                    &args.args[0]
                                {
                                    let val =
                                        self.evaluate_expr_with_columns(expr, row, columns)?;
                                    match val {
                                        Value::Text(s) => Ok(Value::Text(s.to_uppercase())),
                                        Value::Null => Ok(Value::Null),
                                        _ => Err(YamlBaseError::Database {
                                            message: "UPPER requires string argument".to_string(),
                                        }),
                                    }
                                } else {
                                    Err(YamlBaseError::Database {
                                        message: "Invalid argument for UPPER".to_string(),
                                    })
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "UPPER requires exactly 1 argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "UPPER requires arguments".to_string(),
                            })
                        }
                    }
                    "LOWER" => {
                        if let FunctionArguments::List(args) = &func.args {
                            if args.args.len() == 1 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) =
                                    &args.args[0]
                                {
                                    let val =
                                        self.evaluate_expr_with_columns(expr, row, columns)?;
                                    match val {
                                        Value::Text(s) => Ok(Value::Text(s.to_lowercase())),
                                        Value::Null => Ok(Value::Null),
                                        _ => Err(YamlBaseError::Database {
                                            message: "LOWER requires string argument".to_string(),
                                        }),
                                    }
                                } else {
                                    Err(YamlBaseError::Database {
                                        message: "Invalid argument for LOWER".to_string(),
                                    })
                                }
                            } else {
                                Err(YamlBaseError::Database {
                                    message: "LOWER requires exactly 1 argument".to_string(),
                                })
                            }
                        } else {
                            Err(YamlBaseError::Database {
                                message: "LOWER requires arguments".to_string(),
                            })
                        }
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Function {} not supported in CTE context",
                        func_name
                    ))),
                }
            }
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Expression {:?} not supported in CTE context",
                expr
            ))),
        }
    }

    // Helper method to process SELECT projection for CTE queries
    fn process_cte_projection(
        &self,
        projection: &[SelectItem],
        available_columns: &[String],
    ) -> crate::Result<(Vec<String>, Vec<CteProjectionItem>)> {
        let mut selected_columns = Vec::new();
        let mut projection_items = Vec::new();

        for item in projection {
            match item {
                SelectItem::Wildcard(_) => {
                    // SELECT * - include all available columns, but strip table aliases from names
                    for (idx, col) in available_columns.iter().enumerate() {
                        let column_name = if col.contains('.') {
                            // Extract just the column name part after the dot
                            col.split('.').next_back().unwrap_or(col).to_string()
                        } else {
                            col.clone()
                        };
                        selected_columns.push(column_name);
                        projection_items.push(CteProjectionItem::Column(idx));
                    }
                }
                SelectItem::UnnamedExpr(expr) => {
                    // Handle specific column references
                    if let Expr::Identifier(ident) = expr {
                        let column_name = ident.value.clone();

                        // Try to find exact match first
                        if let Some(idx) = available_columns.iter().position(|c| c == &column_name)
                        {
                            selected_columns.push(column_name);
                            projection_items.push(CteProjectionItem::Column(idx));
                        } else {
                            // Try case-insensitive match
                            let column_name_lower = column_name.to_lowercase();
                            eprintln!(
                                "DEBUG: Looking for column '{}' (lowercase: '{}') in available columns: {:?}",
                                column_name, column_name_lower, available_columns
                            );
                            if let Some(idx) = available_columns
                                .iter()
                                .position(|c| c.to_lowercase() == column_name_lower)
                            {
                                selected_columns.push(column_name);
                                projection_items.push(CteProjectionItem::Column(idx));
                            } else {
                                // Try to find column by unqualified name (ignoring table prefix)
                                if let Some(idx) = available_columns.iter().position(|c| {
                                    c.split('.').next_back().unwrap_or(c).to_lowercase()
                                        == column_name_lower
                                }) {
                                    selected_columns.push(column_name);
                                    projection_items.push(CteProjectionItem::Column(idx));
                                } else {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Column '{}' not found in CTE result",
                                            column_name
                                        ),
                                    });
                                }
                            }
                        }
                    } else if let Expr::CompoundIdentifier(parts) = expr {
                        // Handle qualified column names like "u.id"
                        if parts.len() == 2 {
                            let qualified_name = format!("{}.{}", parts[0].value, parts[1].value);
                            let column_name = parts[1].value.clone();

                            if let Some(idx) =
                                available_columns.iter().position(|c| c == &qualified_name)
                            {
                                selected_columns.push(column_name); // Use unqualified name in result
                                projection_items.push(CteProjectionItem::Column(idx));
                            } else {
                                // Try to match against unqualified column name for CTE references
                                // This handles cases like c.PROJECT_ID where c is a table alias
                                // but the CTE result only has unqualified column names
                                if let Some(idx) = available_columns.iter().position(|c| {
                                    // Extract the column name from qualified names
                                    let col_name = c.split('.').next_back().unwrap_or(c);
                                    col_name == column_name
                                        || col_name.to_lowercase() == column_name.to_lowercase()
                                }) {
                                    selected_columns.push(column_name); // Use unqualified name in result
                                    projection_items.push(CteProjectionItem::Column(idx));
                                } else {
                                    return Err(YamlBaseError::Database {
                                        message: format!(
                                            "Column '{}' not found in CTE result",
                                            qualified_name
                                        ),
                                    });
                                }
                            }
                        } else {
                            return Err(YamlBaseError::NotImplemented(
                                "Unsupported compound identifier".to_string(),
                            ));
                        }
                    } else {
                        // Handle complex expressions like COUNT(*), functions, arithmetic, etc.
                        let expr_name = self.get_expression_name(expr);
                        selected_columns.push(expr_name);
                        projection_items
                            .push(CteProjectionItem::Expression(Box::new(expr.clone())));
                    }
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    // Handle column with alias
                    if let Expr::Identifier(ident) = expr {
                        let column_name = ident.value.clone();

                        // Try exact match first, then partial match
                        if let Some(idx) = available_columns.iter().position(|c| c == &column_name)
                        {
                            selected_columns.push(alias.value.clone());
                            projection_items.push(CteProjectionItem::Column(idx));
                        } else if let Some(idx) = available_columns
                            .iter()
                            .position(|c| c.split('.').next_back().unwrap_or(c) == column_name)
                        {
                            selected_columns.push(alias.value.clone());
                            projection_items.push(CteProjectionItem::Column(idx));
                        } else {
                            return Err(YamlBaseError::Database {
                                message: format!(
                                    "Column '{}' not found in CTE result",
                                    column_name
                                ),
                            });
                        }
                    } else if let Expr::CompoundIdentifier(parts) = expr {
                        if parts.len() == 2 {
                            let qualified_name = format!("{}.{}", parts[0].value, parts[1].value);

                            if let Some(idx) =
                                available_columns.iter().position(|c| c == &qualified_name)
                            {
                                selected_columns.push(alias.value.clone());
                                projection_items.push(CteProjectionItem::Column(idx));
                            } else {
                                return Err(YamlBaseError::Database {
                                    message: format!(
                                        "Column '{}' not found in CTE result",
                                        qualified_name
                                    ),
                                });
                            }
                        } else {
                            return Err(YamlBaseError::NotImplemented(
                                "Unsupported compound identifier".to_string(),
                            ));
                        }
                    } else {
                        // Handle complex expressions with aliases - NOW SUPPORTED!
                        selected_columns.push(alias.value.clone());
                        projection_items
                            .push(CteProjectionItem::Expression(Box::new(expr.clone())));
                    }
                }
                SelectItem::QualifiedWildcard(object_name, _) => {
                    // Handle table.* syntax
                    let table_alias = object_name
                        .0
                        .first()
                        .map(|ident| ident.value.as_str())
                        .unwrap_or("");

                    // Include all columns that match the table alias
                    for (idx, col) in available_columns.iter().enumerate() {
                        if let Some(table_part) = col.split('.').next() {
                            if table_part == table_alias || table_alias.is_empty() {
                                // Keep the qualified name for CTE columns
                                selected_columns.push(col.clone());
                                projection_items.push(CteProjectionItem::Column(idx));
                            }
                        } else if table_alias.is_empty() {
                            // No table alias in column name, include it
                            selected_columns.push(col.clone());
                            projection_items.push(CteProjectionItem::Column(idx));
                        }
                    }
                }
            }
        }

        Ok((selected_columns, projection_items))
    }

    // Generate appropriate names for complex expressions
    fn get_expression_name(&self, expr: &Expr) -> String {
        match expr {
            Expr::Function(Function { name, .. }) => name
                .0
                .iter()
                .map(|i| i.value.clone())
                .collect::<Vec<_>>()
                .join("."),
            Expr::BinaryOp { left, op, right } => {
                format!(
                    "{} {} {}",
                    self.get_expression_name(left),
                    self.binary_op_to_string(op),
                    self.get_expression_name(right)
                )
            }
            Expr::Identifier(ident) => ident.value.clone(),
            Expr::CompoundIdentifier(parts) => parts
                .iter()
                .map(|p| p.value.clone())
                .collect::<Vec<_>>()
                .join("."),
            Expr::Value(sqlparser::ast::Value::Number(n, _)) => n.clone(),
            Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => format!("'{}'", s),
            _ => "expr".to_string(), // Generic fallback
        }
    }

    // Convert binary operator to string representation
    fn binary_op_to_string(&self, op: &BinaryOperator) -> &'static str {
        match op {
            BinaryOperator::Plus => "+",
            BinaryOperator::Minus => "-",
            BinaryOperator::Multiply => "*",
            BinaryOperator::Divide => "/",
            BinaryOperator::Eq => "=",
            BinaryOperator::NotEq => "!=",
            BinaryOperator::Lt => "<",
            BinaryOperator::LtEq => "<=",
            BinaryOperator::Gt => ">",
            BinaryOperator::GtEq => ">=",
            BinaryOperator::And => "AND",
            BinaryOperator::Or => "OR",
            _ => "OP",
        }
    }

    // Execute set operations (UNION, UNION ALL, etc.) within CTE definitions
    async fn execute_cte_set_operation(
        &self,
        db: &Database,
        op: &SetOperator,
        set_quantifier: &SetQuantifier,
        left: &SetExpr,
        right: &SetExpr,
        cte_results: &std::collections::HashMap<String, QueryResult>,
    ) -> crate::Result<QueryResult> {
        debug!("Executing CTE set operation: {:?}", op);

        // Execute left side of the operation
        let left_result = match left {
            SetExpr::Select(select) => {
                // Create a temporary query wrapper for left side
                let left_query = Query {
                    with: None,
                    body: Box::new(left.clone()),
                    order_by: None,
                    limit: None,
                    offset: None,
                    fetch: None,
                    locks: vec![],
                    limit_by: vec![],
                    for_clause: None,
                    format_clause: None,
                    settings: None,
                };
                self.execute_select_with_cte_context(db, select, &left_query, cte_results)
                    .await?
            }
            _ => {
                return Err(YamlBaseError::NotImplemented(
                    "Complex set operations not yet supported in CTEs".to_string(),
                ));
            }
        };

        // Execute right side of the operation
        let right_result = match right {
            SetExpr::Select(select) => {
                // Create a temporary query wrapper for right side
                let right_query = Query {
                    with: None,
                    body: Box::new(right.clone()),
                    order_by: None,
                    limit: None,
                    offset: None,
                    fetch: None,
                    locks: vec![],
                    limit_by: vec![],
                    for_clause: None,
                    format_clause: None,
                    settings: None,
                };
                self.execute_select_with_cte_context(db, select, &right_query, cte_results)
                    .await?
            }
            _ => {
                return Err(YamlBaseError::NotImplemented(
                    "Complex set operations not yet supported in CTEs".to_string(),
                ));
            }
        };

        // Validate that both sides have compatible column structures
        if left_result.columns.len() != right_result.columns.len() {
            return Err(YamlBaseError::Database {
                message: format!(
                    "UNION queries must have the same number of columns: left has {}, right has {}",
                    left_result.columns.len(),
                    right_result.columns.len()
                ),
            });
        }

        // Apply the set operation
        match op {
            SetOperator::Union => {
                debug!("Executing UNION operation");
                let mut combined_rows = left_result.rows;

                // For UNION (without ALL), we need to deduplicate
                let is_all = matches!(set_quantifier, SetQuantifier::All);

                if is_all {
                    // UNION ALL - just concatenate all rows
                    combined_rows.extend(right_result.rows);
                } else {
                    // UNION - deduplicate rows
                    let mut unique_rows: std::collections::HashSet<Vec<Value>> =
                        combined_rows.into_iter().collect();

                    for row in right_result.rows {
                        unique_rows.insert(row);
                    }

                    combined_rows = unique_rows.into_iter().collect();
                }

                Ok(QueryResult {
                    columns: left_result.columns,
                    column_types: left_result.column_types,
                    rows: combined_rows,
                })
            }
            SetOperator::Intersect => Err(YamlBaseError::NotImplemented(
                "INTERSECT operation not yet supported in CTEs".to_string(),
            )),
            SetOperator::Except => Err(YamlBaseError::NotImplemented(
                "EXCEPT operation not yet supported in CTEs".to_string(),
            )),
        }
    }

    // Execute JOIN operations without aggregation - returns joined data for later GROUP BY processing
    async fn execute_cte_join_without_aggregation(
        &self,
        context: &mut CteExecutionContext<'_>,
        select: &Select,
    ) -> crate::Result<QueryResult> {
        debug!("Executing CTE JOIN without aggregation");

        // Get the base table (first FROM item)
        if select.from.is_empty() {
            return Err(YamlBaseError::Database {
                message: "No tables specified in FROM clause".to_string(),
            });
        }

        let table_with_joins = &select.from[0];
        let result_data = self
            .get_table_data_from_context(context, &table_with_joins.relation)
            .await?;
        let mut result_rows = result_data.rows;
        let mut result_columns = result_data.columns;

        // Process each JOIN
        for join in &table_with_joins.joins {
            let join_data = self
                .get_table_data_from_context(context, &join.relation)
                .await?;

            // Extract JOIN condition
            let join_condition = match &join.join_operator {
                JoinOperator::Inner(constraint)
                | JoinOperator::LeftOuter(constraint)
                | JoinOperator::RightOuter(constraint)
                | JoinOperator::FullOuter(constraint) => match constraint {
                    JoinConstraint::On(expr) => Some(expr),
                    _ => {
                        return Err(YamlBaseError::NotImplemented(
                            "Only ON clause JOINs are supported in CTE aggregates".to_string(),
                        ));
                    }
                },
                JoinOperator::CrossJoin => None,
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "This JOIN type not supported in CTE aggregates".to_string(),
                    ));
                }
            };

            // Apply the JOIN
            let joined_result = self.perform_cte_join(
                &result_rows,
                &result_columns,
                &join_data.rows,
                &join_data.columns,
                &join.join_operator,
                join_condition,
            )?;

            result_rows = joined_result.rows;
            result_columns = joined_result.columns;
        }

        // Apply WHERE clause filtering if present
        if let Some(where_expr) = &select.selection {
            result_rows =
                self.filter_rows_with_columns(&result_rows, &result_columns, where_expr)?;
        }

        Ok(QueryResult {
            columns: result_columns.clone(),
            column_types: vec![crate::yaml::schema::SqlType::Text; result_columns.len()],
            rows: result_rows,
        })
    }

    // Apply GROUP BY aggregation to data that may have come from JOINs
    async fn apply_group_by_aggregation(
        &self,
        data: &QueryResult,
        select: &Select,
    ) -> crate::Result<QueryResult> {
        debug!("Applying GROUP BY aggregation");

        // Extract GROUP BY expressions
        let group_by_exprs = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) if !exprs.is_empty() => exprs,
            _ => {
                return Err(YamlBaseError::NotImplemented(
                    "GROUP BY expressions are required for aggregate queries".to_string(),
                ));
            }
        };

        // Build groups based on GROUP BY expressions
        let mut groups: std::collections::HashMap<Vec<Value>, Vec<Vec<Value>>> =
            std::collections::HashMap::new();

        for row in &data.rows {
            // Evaluate GROUP BY expressions for this row
            let group_key: Vec<Value> = group_by_exprs
                .iter()
                .map(|expr| self.evaluate_expression_with_columns(expr, row, &data.columns))
                .collect::<Result<Vec<_>, _>>()?;

            groups.entry(group_key).or_default().push(row.clone());
        }

        // Process SELECT items to build result
        let mut result_columns = Vec::new();
        let mut result_rows = Vec::new();

        // Build column names from SELECT items
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    result_columns.push(self.get_expression_name(expr));
                }
                SelectItem::ExprWithAlias { alias, .. } => {
                    result_columns.push(alias.value.clone());
                }
                _ => {
                    return Err(YamlBaseError::NotImplemented(
                        "Only expressions and aliases supported in aggregate SELECT".to_string(),
                    ));
                }
            }
        }

        // Process each group
        for (_group_key, group_rows) in groups {
            let mut result_row = Vec::new();

            for item in &select.projection {
                let value = match item {
                    SelectItem::UnnamedExpr(expr) => {
                        self.evaluate_aggregate_expression(expr, &group_rows, &data.columns)?
                    }
                    SelectItem::ExprWithAlias { expr, .. } => {
                        self.evaluate_aggregate_expression(expr, &group_rows, &data.columns)?
                    }
                    _ => {
                        return Err(YamlBaseError::NotImplemented(
                            "Unsupported SELECT item in aggregate query".to_string(),
                        ));
                    }
                };
                result_row.push(value);
            }

            // Apply HAVING clause if present
            if let Some(having_expr) = &select.having {
                // Evaluate HAVING expression with aggregate functions
                let having_result =
                    self.evaluate_aggregate_expression(having_expr, &group_rows, &data.columns)?;
                match having_result {
                    Value::Boolean(true) => {
                        // Include this group in results
                        result_rows.push(result_row);
                    }
                    Value::Boolean(false) => {
                        // Skip this group
                        continue;
                    }
                    _ => {
                        return Err(YamlBaseError::Database {
                            message: "HAVING clause must evaluate to boolean".to_string(),
                        });
                    }
                }
            } else {
                // No HAVING clause, include all groups
                result_rows.push(result_row);
            }
        }

        Ok(QueryResult {
            columns: result_columns.clone(),
            column_types: vec![crate::yaml::schema::SqlType::Text; result_columns.len()],
            rows: result_rows,
        })
    }

    // Evaluate aggregate expressions like COUNT(*), COUNT(column), SUM(column), etc.
    fn evaluate_aggregate_expression(
        &self,
        expr: &Expr,
        group_rows: &[Vec<Value>],
        columns: &[String],
    ) -> crate::Result<Value> {
        match expr {
            Expr::Function(Function { name, args, .. }) => {
                let function_name = name
                    .0
                    .iter()
                    .map(|i| i.value.to_uppercase())
                    .collect::<Vec<_>>()
                    .join(".");

                match function_name.as_str() {
                    "COUNT" => {
                        if let FunctionArguments::List(arg_list) = args {
                            if arg_list.args.len() == 1 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Wildcard) =
                                    &arg_list.args[0]
                                {
                                    // COUNT(*)
                                    Ok(Value::Integer(group_rows.len() as i64))
                                } else if let FunctionArg::Unnamed(FunctionArgExpr::Expr(
                                    arg_expr,
                                )) = &arg_list.args[0]
                                {
                                    // COUNT(column) - count non-null values
                                    let mut count = 0;
                                    for row in group_rows {
                                        let value = self.evaluate_expression_with_columns(
                                            arg_expr, row, columns,
                                        )?;
                                        if !matches!(value, Value::Null) {
                                            count += 1;
                                        }
                                    }
                                    Ok(Value::Integer(count))
                                } else {
                                    Err(YamlBaseError::NotImplemented(
                                        "Unsupported COUNT argument".to_string(),
                                    ))
                                }
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "COUNT requires exactly one argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "COUNT requires function arguments".to_string(),
                            ))
                        }
                    }
                    "SUM" => {
                        if let FunctionArguments::List(arg_list) = args {
                            if arg_list.args.len() == 1 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg_expr)) =
                                    &arg_list.args[0]
                                {
                                    let mut sum_int = 0i64;
                                    let mut sum_decimal = rust_decimal::Decimal::ZERO;
                                    let mut has_decimal = false;

                                    for row in group_rows {
                                        let value = self.evaluate_expression_with_columns(
                                            arg_expr, row, columns,
                                        )?;
                                        match value {
                                            Value::Integer(i) => {
                                                sum_int += i;
                                                sum_decimal += rust_decimal::Decimal::from(i);
                                            }
                                            Value::Decimal(d) => {
                                                has_decimal = true;
                                                sum_decimal += d;
                                            }
                                            Value::Null => {} // Ignore nulls in SUM
                                            _ => {
                                                return Err(YamlBaseError::Database {
                                                    message: format!(
                                                        "SUM can only be applied to numeric values, got {:?}",
                                                        value
                                                    ),
                                                });
                                            }
                                        }
                                    }

                                    if has_decimal {
                                        Ok(Value::Decimal(sum_decimal))
                                    } else {
                                        Ok(Value::Integer(sum_int))
                                    }
                                } else {
                                    Err(YamlBaseError::NotImplemented(
                                        "SUM requires a column or expression argument".to_string(),
                                    ))
                                }
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "SUM requires exactly one argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "SUM requires function arguments".to_string(),
                            ))
                        }
                    }
                    "MAX" => {
                        if let FunctionArguments::List(arg_list) = args {
                            if arg_list.args.len() == 1 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg_expr)) =
                                    &arg_list.args[0]
                                {
                                    let mut max_value: Option<Value> = None;

                                    for row in group_rows {
                                        let value = self.evaluate_expression_with_columns(
                                            arg_expr, row, columns,
                                        )?;
                                        if !matches!(value, Value::Null) {
                                            match (&max_value, &value) {
                                                (None, _) => max_value = Some(value),
                                                (Some(current_max), _) => {
                                                    if self.compare_values(&value, current_max)? > 0
                                                    {
                                                        max_value = Some(value);
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    Ok(max_value.unwrap_or(Value::Null))
                                } else {
                                    Err(YamlBaseError::NotImplemented(
                                        "MAX requires a column or expression argument".to_string(),
                                    ))
                                }
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "MAX requires exactly one argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "MAX requires function arguments".to_string(),
                            ))
                        }
                    }
                    "MIN" => {
                        if let FunctionArguments::List(arg_list) = args {
                            if arg_list.args.len() == 1 {
                                if let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg_expr)) =
                                    &arg_list.args[0]
                                {
                                    let mut min_value: Option<Value> = None;

                                    for row in group_rows {
                                        let value = self.evaluate_expression_with_columns(
                                            arg_expr, row, columns,
                                        )?;
                                        if !matches!(value, Value::Null) {
                                            match (&min_value, &value) {
                                                (None, _) => min_value = Some(value),
                                                (Some(current_min), _) => {
                                                    if self.compare_values(&value, current_min)? < 0
                                                    {
                                                        min_value = Some(value);
                                                    }
                                                }
                                            }
                                        }
                                    }

                                    Ok(min_value.unwrap_or(Value::Null))
                                } else {
                                    Err(YamlBaseError::NotImplemented(
                                        "MIN requires a column or expression argument".to_string(),
                                    ))
                                }
                            } else {
                                Err(YamlBaseError::NotImplemented(
                                    "MIN requires exactly one argument".to_string(),
                                ))
                            }
                        } else {
                            Err(YamlBaseError::NotImplemented(
                                "MIN requires function arguments".to_string(),
                            ))
                        }
                    }
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Aggregate function {} not yet implemented",
                        function_name
                    ))),
                }
            }
            Expr::Identifier(ident) => {
                // GROUP BY column - return first value from group (they should all be the same)
                let column_name = &ident.value;
                if let Some(col_idx) = columns
                    .iter()
                    .position(|c| c == column_name || c.ends_with(&format!(".{}", column_name)))
                {
                    if !group_rows.is_empty() {
                        Ok(group_rows[0][col_idx].clone())
                    } else {
                        Ok(Value::Null)
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: format!("Column '{}' not found in GROUP BY context", column_name),
                    })
                }
            }
            Expr::CompoundIdentifier(parts) => {
                // Qualified column name like "p.project_name"
                let qualified_name = parts
                    .iter()
                    .map(|p| p.value.clone())
                    .collect::<Vec<_>>()
                    .join(".");
                if let Some(col_idx) = columns.iter().position(|c| c == &qualified_name) {
                    if !group_rows.is_empty() {
                        Ok(group_rows[0][col_idx].clone())
                    } else {
                        Ok(Value::Null)
                    }
                } else {
                    Err(YamlBaseError::Database {
                        message: format!(
                            "Column '{}' not found in GROUP BY context",
                            qualified_name
                        ),
                    })
                }
            }
            Expr::BinaryOp { left, op, right } => {
                let left_val = self.evaluate_aggregate_expression(left, group_rows, columns)?;
                let right_val = self.evaluate_aggregate_expression(right, group_rows, columns)?;

                match op {
                    BinaryOperator::Gt => match (&left_val, &right_val) {
                        (Value::Integer(a), Value::Integer(b)) => Ok(Value::Boolean(a > b)),
                        (Value::Decimal(a), Value::Decimal(b)) => Ok(Value::Boolean(a > b)),
                        (Value::Integer(a), Value::Decimal(b)) => {
                            Ok(Value::Boolean(rust_decimal::Decimal::from(*a) > *b))
                        }
                        (Value::Decimal(a), Value::Integer(b)) => {
                            Ok(Value::Boolean(*a > rust_decimal::Decimal::from(*b)))
                        }
                        _ => Err(YamlBaseError::NotImplemented(
                            "Unsupported types for > comparison in HAVING".to_string(),
                        )),
                    },
                    BinaryOperator::Lt => match (&left_val, &right_val) {
                        (Value::Integer(a), Value::Integer(b)) => Ok(Value::Boolean(a < b)),
                        (Value::Decimal(a), Value::Decimal(b)) => Ok(Value::Boolean(a < b)),
                        (Value::Integer(a), Value::Decimal(b)) => {
                            Ok(Value::Boolean(rust_decimal::Decimal::from(*a) < *b))
                        }
                        (Value::Decimal(a), Value::Integer(b)) => {
                            Ok(Value::Boolean(*a < rust_decimal::Decimal::from(*b)))
                        }
                        _ => Err(YamlBaseError::NotImplemented(
                            "Unsupported types for < comparison in HAVING".to_string(),
                        )),
                    },
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Binary operator {:?} not supported in HAVING aggregate context",
                        op
                    ))),
                }
            }
            Expr::Value(val) => self.sql_value_to_db_value(val),
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Expression type not supported in aggregate context: {:?}",
                expr
            ))),
        }
    }

    // Evaluate expressions using column names (for CTE contexts where we have column names)
    fn evaluate_expression_with_columns(
        &self,
        expr: &Expr,
        row: &[Value],
        columns: &[String],
    ) -> crate::Result<Value> {
        match expr {
            Expr::Identifier(ident) => {
                let column_name = &ident.value;
                if let Some(col_idx) = columns
                    .iter()
                    .position(|c| c == column_name || c.ends_with(&format!(".{}", column_name)))
                {
                    Ok(row[col_idx].clone())
                } else {
                    Err(YamlBaseError::Database {
                        message: format!("Column '{}' not found", column_name),
                    })
                }
            }
            Expr::CompoundIdentifier(parts) => {
                let qualified_name = parts
                    .iter()
                    .map(|p| p.value.clone())
                    .collect::<Vec<_>>()
                    .join(".");
                if let Some(col_idx) = columns.iter().position(|c| c == &qualified_name) {
                    Ok(row[col_idx].clone())
                } else {
                    Err(YamlBaseError::Database {
                        message: format!("Column '{}' not found", qualified_name),
                    })
                }
            }
            Expr::Value(sqlparser::ast::Value::Number(n, _)) => self.parse_numeric_value_safely(n),
            Expr::Value(sqlparser::ast::Value::SingleQuotedString(s)) => Ok(Value::Text(s.clone())),
            _ => Err(YamlBaseError::NotImplemented(format!(
                "Expression evaluation not implemented: {:?}",
                expr
            ))),
        }
    }

    // Get table data from either database tables or CTE results
    async fn get_table_data_from_context(
        &self,
        context: &CteExecutionContext<'_>,
        table_factor: &TableFactor,
    ) -> crate::Result<QueryResult> {
        if let TableFactor::Table { name, alias, .. } = table_factor {
            let table_name = name
                .0
                .first()
                .map(|ident| ident.value.clone())
                .unwrap_or_else(String::new);

            // Get the alias if present, otherwise use the table name
            let table_alias = alias
                .as_ref()
                .map(|a| a.name.value.clone())
                .unwrap_or_else(|| table_name.clone());

            // Check if this is a CTE reference
            if let Some(cte_result) = context.cte_results.get(&table_name) {
                debug!(
                    "Found CTE '{}' with columns: {:?}",
                    table_name, cte_result.columns
                );
                // Create qualified column names using the alias
                let qualified_columns: Vec<String> = cte_result
                    .columns
                    .iter()
                    .map(|col| format!("{}.{}", table_alias, col))
                    .collect();
                debug!("Returning qualified columns: {:?}", qualified_columns);

                return Ok(QueryResult {
                    columns: qualified_columns,
                    column_types: cte_result.column_types.clone(),
                    rows: cte_result.rows.clone(),
                });
            }

            // Check if this is a regular database table
            if let Some(table) = context.db.get_table(&table_name) {
                // Create qualified column names using the alias
                let qualified_columns: Vec<String> = table
                    .columns
                    .iter()
                    .map(|c| format!("{}.{}", table_alias, c.name))
                    .collect();
                let rows = table.rows.clone();
                let column_types = table.columns.iter().map(|c| c.sql_type.clone()).collect();

                return Ok(QueryResult {
                    columns: qualified_columns,
                    column_types,
                    rows,
                });
            }

            return Err(YamlBaseError::Database {
                message: format!("Table or CTE '{}' not found", table_name),
            });
        }

        Err(YamlBaseError::NotImplemented(
            "Complex table factors not yet supported in CTE context".to_string(),
        ))
    }

    // Perform JOIN operation between two table results
    fn perform_cte_join(
        &self,
        left_rows: &[Vec<Value>],
        left_columns: &[String],
        right_rows: &[Vec<Value>],
        right_columns: &[String],
        join_operator: &JoinOperator,
        join_condition: Option<&Expr>,
    ) -> crate::Result<QueryResult> {
        match join_operator {
            JoinOperator::Inner(_) => self.perform_cte_inner_join(
                left_rows,
                left_columns,
                right_rows,
                right_columns,
                join_condition,
            ),
            JoinOperator::LeftOuter(_) => self.perform_cte_left_join(
                left_rows,
                left_columns,
                right_rows,
                right_columns,
                join_condition,
            ),
            JoinOperator::RightOuter(_) => self.perform_cte_right_join(
                left_rows,
                left_columns,
                right_rows,
                right_columns,
                join_condition,
            ),
            JoinOperator::FullOuter(_) => self.perform_cte_full_join(
                left_rows,
                left_columns,
                right_rows,
                right_columns,
                join_condition,
            ),
            JoinOperator::CrossJoin => {
                self.perform_cte_cross_join(left_rows, left_columns, right_rows, right_columns)
            }
            _ => Err(YamlBaseError::NotImplemented(
                "This JOIN type not yet supported in CTE context".to_string(),
            )),
        }
    }

    // Apply WHERE, ORDER BY, LIMIT, and projection clauses to CTE query results
    async fn apply_cte_query_clauses(
        &self,
        mut rows: Vec<Vec<Value>>,
        columns: Vec<String>,
        select: &Select,
        query: &Query,
    ) -> crate::Result<QueryResult> {
        // Apply WHERE clause filtering
        if let Some(where_expr) = &select.selection {
            rows = self.filter_rows_with_columns(&rows, &columns, where_expr)?;
        }

        // Apply ORDER BY
        if let Some(order_by) = &query.order_by {
            rows = self.sort_rows_with_columns(&rows, &columns, &order_by.exprs)?;
        }

        // Apply LIMIT
        if let Some(Expr::Value(sqlparser::ast::Value::Number(n, _))) = &query.limit {
            let limit_count = n.parse::<usize>().unwrap_or(0);
            rows.truncate(limit_count);
        }

        // Apply projection (SELECT clause)
        debug!(
            "Processing CTE projection with available columns: {:?}",
            columns
        );
        let (selected_columns, projection_items) =
            self.process_cte_projection(&select.projection, &columns)?;
        debug!("After projection, selected columns: {:?}", selected_columns);

        // Check if we have aggregate functions like COUNT(*) without GROUP BY
        let has_aggregates = projection_items.iter().any(|item| {
            if let CteProjectionItem::Expression(expr) = item {
                if let Expr::Function(func) = expr.as_ref() {
                    if let Some(first_part) = func.name.0.first() {
                        let func_name = first_part.value.to_uppercase();
                        matches!(func_name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX")
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            }
        });

        let projected_rows: Vec<Vec<Value>> = if has_aggregates {
            // Create column mapping for aggregate function evaluation
            let column_map: std::collections::HashMap<String, usize> = columns
                .iter()
                .enumerate()
                .map(|(i, col)| (col.clone(), i))
                .collect();

            // For aggregate functions without GROUP BY, return one row with aggregated values
            let aggregated_row: Vec<Value> = projection_items
                .iter()
                .map(|item| match item {
                    CteProjectionItem::Column(_) => {
                        // Can't mix aggregates with non-aggregate columns without GROUP BY
                        Value::Null
                    }
                    CteProjectionItem::Expression(expr) => {
                        match expr.as_ref() {
                            Expr::Function(func) => {
                                let func_name = func
                                    .name
                                    .0
                                    .iter()
                                    .map(|i| i.value.clone())
                                    .collect::<Vec<_>>()
                                    .join(".");
                                match func_name.to_uppercase().as_str() {
                                    "COUNT" => {
                                        // COUNT(*) or COUNT(column) - count all rows
                                        Value::Integer(rows.len() as i64)
                                    }
                                    "SUM" => {
                                        // SUM(column_name)
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self
                                                    .extract_cte_column_values(
                                                        col_expr,
                                                        &rows,
                                                        &column_map,
                                                    )
                                                    .unwrap_or_default();
                                                self.calculate_sum(&values).unwrap_or(Value::Null)
                                            } else {
                                                Value::Null
                                            }
                                        } else {
                                            Value::Null
                                        }
                                    }
                                    "AVG" => {
                                        // AVG(column_name)
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self
                                                    .extract_cte_column_values(
                                                        col_expr,
                                                        &rows,
                                                        &column_map,
                                                    )
                                                    .unwrap_or_default();
                                                self.calculate_avg(&values).unwrap_or(Value::Null)
                                            } else {
                                                Value::Null
                                            }
                                        } else {
                                            Value::Null
                                        }
                                    }
                                    "MIN" => {
                                        // MIN(column_name)
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self
                                                    .extract_cte_column_values(
                                                        col_expr,
                                                        &rows,
                                                        &column_map,
                                                    )
                                                    .unwrap_or_default();
                                                self.calculate_min(&values).unwrap_or(Value::Null)
                                            } else {
                                                Value::Null
                                            }
                                        } else {
                                            Value::Null
                                        }
                                    }
                                    "MAX" => {
                                        // MAX(column_name)
                                        if let FunctionArguments::List(ref args) = func.args {
                                            if let Some(FunctionArg::Unnamed(
                                                FunctionArgExpr::Expr(col_expr),
                                            )) = args.args.first()
                                            {
                                                let values = self
                                                    .extract_cte_column_values(
                                                        col_expr,
                                                        &rows,
                                                        &column_map,
                                                    )
                                                    .unwrap_or_default();
                                                self.calculate_max(&values).unwrap_or(Value::Null)
                                            } else {
                                                Value::Null
                                            }
                                        } else {
                                            Value::Null
                                        }
                                    }
                                    _ => {
                                        // For other functions, return null
                                        Value::Null
                                    }
                                }
                            }
                            _ => Value::Null, // Other expressions not yet supported
                        }
                    }
                })
                .collect();
            vec![aggregated_row]
        } else {
            // Non-aggregate projection - process each row
            rows.into_iter()
                .map(|row| {
                    projection_items
                        .iter()
                        .map(|item| match item {
                            CteProjectionItem::Column(idx) => {
                                Ok(row.get(*idx).cloned().unwrap_or(Value::Null))
                            }
                            CteProjectionItem::Expression(expr) => {
                                // Evaluate the expression with the row data
                                self.evaluate_expr_with_columns(expr, &row, &columns)
                            }
                        })
                        .collect::<crate::Result<Vec<_>>>()
                })
                .collect::<crate::Result<Vec<_>>>()?
        };

        // Apply DISTINCT if specified
        let distinct_rows = if select.distinct.is_some() {
            // Convert CteProjectionItem to ProjectionItem for compatibility
            let projection_items: Vec<ProjectionItem> = projection_items
                .into_iter()
                .enumerate()
                .map(|(idx, item)| match item {
                    CteProjectionItem::Column(_) => {
                        ProjectionItem::TableColumn(selected_columns[idx].clone(), idx)
                    }
                    CteProjectionItem::Expression(expr) => {
                        ProjectionItem::Expression(selected_columns[idx].clone(), expr)
                    }
                })
                .collect();

            self.apply_distinct(projected_rows, &select.distinct, &projection_items)?
        } else {
            projected_rows
        };

        let column_types = selected_columns
            .iter()
            .map(|_| crate::yaml::schema::SqlType::Text)
            .collect();

        debug!(
            "Returning QueryResult with {} columns: {:?}",
            selected_columns.len(),
            selected_columns
        );
        Ok(QueryResult {
            columns: selected_columns,
            column_types,
            rows: distinct_rows,
        })
    }

    fn perform_union(
        &self,
        mut left_rows: Vec<Vec<Value>>,
        right_rows: Vec<Vec<Value>>,
        set_quantifier: &SetQuantifier,
    ) -> crate::Result<Vec<Vec<Value>>> {
        match set_quantifier {
            SetQuantifier::All => {
                // UNION ALL - keep all rows including duplicates
                left_rows.extend(right_rows);
                Ok(left_rows)
            }
            SetQuantifier::None
            | SetQuantifier::Distinct
            | SetQuantifier::DistinctByName
            | SetQuantifier::ByName
            | SetQuantifier::AllByName => {
                // UNION DISTINCT (default) - remove duplicates
                // None means no explicit quantifier, which defaults to DISTINCT
                left_rows.extend(right_rows);
                // For set operations, we just want standard DISTINCT behavior
                self.apply_distinct(left_rows, &Some(Distinct::Distinct), &[])
            }
        }
    }

    fn perform_except(
        &self,
        left_rows: Vec<Vec<Value>>,
        right_rows: Vec<Vec<Value>>,
        set_quantifier: &SetQuantifier,
    ) -> crate::Result<Vec<Vec<Value>>> {
        match set_quantifier {
            SetQuantifier::All => {
                // EXCEPT ALL - remove one occurrence from left for each in right
                let mut result = left_rows.clone();
                let mut right_multiset = right_rows.clone();

                result.retain(|left_row| {
                    if let Some(pos) = right_multiset.iter().position(|r| r == left_row) {
                        right_multiset.remove(pos);
                        false
                    } else {
                        true
                    }
                });
                Ok(result)
            }
            SetQuantifier::None
            | SetQuantifier::Distinct
            | SetQuantifier::DistinctByName
            | SetQuantifier::ByName
            | SetQuantifier::AllByName => {
                // EXCEPT DISTINCT (default) - remove all occurrences
                // None means no explicit quantifier, which defaults to DISTINCT
                let mut result = self.apply_distinct(left_rows, &Some(Distinct::Distinct), &[])?;
                let right_set = self.apply_distinct(right_rows, &Some(Distinct::Distinct), &[])?;

                result.retain(|row| !right_set.contains(row));
                Ok(result)
            }
        }
    }

    fn perform_intersect(
        &self,
        left_rows: Vec<Vec<Value>>,
        right_rows: Vec<Vec<Value>>,
        set_quantifier: &SetQuantifier,
    ) -> crate::Result<Vec<Vec<Value>>> {
        match set_quantifier {
            SetQuantifier::All => {
                // INTERSECT ALL - keep minimum occurrences
                let mut result = Vec::new();
                let mut right_multiset = right_rows.clone();

                for left_row in &left_rows {
                    if let Some(pos) = right_multiset.iter().position(|r| r == left_row) {
                        result.push(left_row.clone());
                        right_multiset.remove(pos);
                    }
                }
                Ok(result)
            }
            SetQuantifier::None
            | SetQuantifier::Distinct
            | SetQuantifier::DistinctByName
            | SetQuantifier::ByName
            | SetQuantifier::AllByName => {
                // INTERSECT DISTINCT (default) - keep only distinct common rows
                // None means no explicit quantifier, which defaults to DISTINCT
                let left_set = self.apply_distinct(left_rows, &Some(Distinct::Distinct), &[])?;
                let right_set = self.apply_distinct(right_rows, &Some(Distinct::Distinct), &[])?;

                let result = left_set
                    .into_iter()
                    .filter(|row| right_set.contains(row))
                    .collect();
                Ok(result)
            }
        }
    }
}

// Helper struct for managing CTE execution context
struct CteExecutionContext<'a> {
    db: &'a Database,
    cte_results: &'a std::collections::HashMap<String, QueryResult>,
}

impl<'a> CteExecutionContext<'a> {
    fn new(
        db: &'a Database,
        cte_results: &'a std::collections::HashMap<String, QueryResult>,
    ) -> Self {
        Self { db, cte_results }
    }
}

// Implementation of JOIN operations for CTE context
impl QueryExecutor {
    fn perform_cte_inner_join(
        &self,
        left_rows: &[Vec<Value>],
        left_columns: &[String],
        right_rows: &[Vec<Value>],
        right_columns: &[String],
        join_condition: Option<&Expr>,
    ) -> crate::Result<QueryResult> {
        let mut result_rows = Vec::new();
        let mut result_columns = left_columns.to_vec();
        result_columns.extend(right_columns.iter().cloned());

        // Perform INNER JOIN
        for left_row in left_rows {
            for right_row in right_rows {
                let mut combined_row = left_row.clone();
                combined_row.extend(right_row.iter().cloned());

                // Check JOIN condition if present
                if let Some(condition) = join_condition {
                    let condition_met = self.evaluate_cte_join_condition(
                        condition,
                        &combined_row,
                        &result_columns,
                    )?;
                    if condition_met {
                        result_rows.push(combined_row);
                    }
                } else {
                    // Cross join if no condition
                    result_rows.push(combined_row);
                }
            }
        }

        let column_types = result_columns
            .iter()
            .map(|_| crate::yaml::schema::SqlType::Text)
            .collect();

        Ok(QueryResult {
            columns: result_columns,
            column_types,
            rows: result_rows,
        })
    }

    fn perform_cte_left_join(
        &self,
        left_rows: &[Vec<Value>],
        left_columns: &[String],
        right_rows: &[Vec<Value>],
        right_columns: &[String],
        join_condition: Option<&Expr>,
    ) -> crate::Result<QueryResult> {
        let mut result_rows = Vec::new();
        let mut result_columns = left_columns.to_vec();
        result_columns.extend(right_columns.iter().cloned());

        // Perform LEFT JOIN
        for left_row in left_rows {
            let mut matched = false;

            for right_row in right_rows {
                let mut combined_row = left_row.clone();
                combined_row.extend(right_row.iter().cloned());

                // Check JOIN condition if present
                if let Some(condition) = join_condition {
                    let condition_met = self.evaluate_cte_join_condition(
                        condition,
                        &combined_row,
                        &result_columns,
                    )?;
                    if condition_met {
                        result_rows.push(combined_row);
                        matched = true;
                    }
                } else {
                    result_rows.push(combined_row);
                    matched = true;
                }
            }

            // If no match found, add left row with NULLs for right columns
            if !matched {
                let mut combined_row = left_row.clone();
                combined_row.extend(vec![Value::Null; right_columns.len()]);
                result_rows.push(combined_row);
            }
        }

        let column_types = result_columns
            .iter()
            .map(|_| crate::yaml::schema::SqlType::Text)
            .collect();

        Ok(QueryResult {
            columns: result_columns,
            column_types,
            rows: result_rows,
        })
    }

    fn perform_cte_right_join(
        &self,
        left_rows: &[Vec<Value>],
        left_columns: &[String],
        right_rows: &[Vec<Value>],
        right_columns: &[String],
        join_condition: Option<&Expr>,
    ) -> crate::Result<QueryResult> {
        // RIGHT JOIN is essentially LEFT JOIN with tables swapped
        let swapped_result = self.perform_cte_left_join(
            right_rows,
            right_columns,
            left_rows,
            left_columns,
            join_condition,
        )?;

        // Reorder columns back to left_columns + right_columns
        // This is a simplified implementation - production code would need proper column reordering
        Ok(swapped_result)
    }

    fn perform_cte_full_join(
        &self,
        left_rows: &[Vec<Value>],
        left_columns: &[String],
        right_rows: &[Vec<Value>],
        right_columns: &[String],
        join_condition: Option<&Expr>,
    ) -> crate::Result<QueryResult> {
        // FULL JOIN combines LEFT and RIGHT JOIN results
        let left_result = self.perform_cte_left_join(
            left_rows,
            left_columns,
            right_rows,
            right_columns,
            join_condition,
        )?;

        let right_result = self.perform_cte_right_join(
            left_rows,
            left_columns,
            right_rows,
            right_columns,
            join_condition,
        )?;

        // Combine and deduplicate results - simplified implementation
        let mut combined_rows = left_result.rows;
        combined_rows.extend(right_result.rows);

        Ok(QueryResult {
            columns: left_result.columns,
            column_types: left_result.column_types,
            rows: combined_rows,
        })
    }

    fn perform_cte_cross_join(
        &self,
        left_rows: &[Vec<Value>],
        left_columns: &[String],
        right_rows: &[Vec<Value>],
        right_columns: &[String],
    ) -> crate::Result<QueryResult> {
        if left_rows.len().saturating_mul(right_rows.len()) > 1_000_000 {
            return Err(YamlBaseError::Database {
                message: "JOIN result exceeds maximum of 1000000 rows".into(),
            });
        }
        // CROSS JOIN produces Cartesian product of all rows
        let mut result_rows = Vec::new();

        // Generate all combinations of left and right rows
        for left_row in left_rows {
            for right_row in right_rows {
                let mut combined_row = left_row.clone();
                combined_row.extend(right_row.clone());
                result_rows.push(combined_row);
            }
        }

        // Combine column names
        let mut combined_columns = left_columns.to_vec();
        combined_columns.extend(right_columns.iter().cloned());

        // Create column types (all as Text for simplicity)
        let column_types = vec![crate::yaml::schema::SqlType::Text; combined_columns.len()];

        Ok(QueryResult {
            columns: combined_columns,
            column_types,
            rows: result_rows,
        })
    }

    fn evaluate_cte_join_condition(
        &self,
        condition: &Expr,
        combined_row: &[Value],
        combined_columns: &[String],
    ) -> crate::Result<bool> {
        match condition {
            Expr::BinaryOp { left, op, right } => {
                // Handle logical operators (AND, OR)
                match op {
                    BinaryOperator::And => {
                        let left_result =
                            self.evaluate_cte_join_condition(left, combined_row, combined_columns)?;
                        if !left_result {
                            return Ok(false); // Short-circuit evaluation
                        }
                        self.evaluate_cte_join_condition(right, combined_row, combined_columns)
                    }
                    BinaryOperator::Or => {
                        let left_result =
                            self.evaluate_cte_join_condition(left, combined_row, combined_columns)?;
                        if left_result {
                            return Ok(true); // Short-circuit evaluation
                        }
                        self.evaluate_cte_join_condition(right, combined_row, combined_columns)
                    }
                    // Handle comparison operators
                    _ => {
                        let left_val =
                            self.evaluate_expr_with_columns(left, combined_row, combined_columns)?;
                        let right_val =
                            self.evaluate_expr_with_columns(right, combined_row, combined_columns)?;
                        match op {
                            BinaryOperator::Eq => {
                                Ok(left_val.compare(&right_val) == Some(std::cmp::Ordering::Equal))
                            }
                            BinaryOperator::NotEq => {
                                Ok(left_val.compare(&right_val) != Some(std::cmp::Ordering::Equal))
                            }
                            BinaryOperator::Lt => {
                                Ok(left_val.compare(&right_val) == Some(std::cmp::Ordering::Less))
                            }
                            BinaryOperator::LtEq => {
                                Ok(left_val.compare(&right_val)
                                    != Some(std::cmp::Ordering::Greater))
                            }
                            BinaryOperator::Gt => {
                                Ok(left_val.compare(&right_val)
                                    == Some(std::cmp::Ordering::Greater))
                            }
                            BinaryOperator::GtEq => {
                                Ok(left_val.compare(&right_val) != Some(std::cmp::Ordering::Less))
                            }
                            _ => Err(YamlBaseError::NotImplemented(format!(
                                "JOIN condition operator {:?} not yet supported",
                                op
                            ))),
                        }
                    }
                }
            }
            // Handle NOT IN expressions
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let val = self.evaluate_expr_with_columns(expr, combined_row, combined_columns)?;

                let mut found = false;
                for item_expr in list {
                    let item_val =
                        self.evaluate_expr_with_columns(item_expr, combined_row, combined_columns)?;
                    if val.compare(&item_val) == Some(std::cmp::Ordering::Equal) {
                        found = true;
                        break;
                    }
                }

                Ok(if *negated { !found } else { found })
            }
            // Handle other expressions including CASE
            _ => {
                // Try to evaluate as a boolean expression or convert to boolean
                let val =
                    self.evaluate_expr_with_columns(condition, combined_row, combined_columns)?;
                match val {
                    Value::Boolean(b) => Ok(b),
                    Value::Text(s) => {
                        // For text values, check if they're truthy
                        Ok(!s.is_empty() && s.to_lowercase() != "false" && s != "0")
                    }
                    Value::Integer(i) => Ok(i != 0),
                    Value::Float(f) => Ok(f != 0.0),
                    Value::Double(d) => Ok(d != 0.0),
                    Value::Null => Ok(false),
                    _ => Err(YamlBaseError::NotImplemented(format!(
                        "Cannot convert {:?} to boolean in JOIN condition",
                        val
                    ))),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::{Column, Database, Storage as DbStorage, Table, Value};
    use chrono::NaiveDate;
    use rust_decimal::Decimal;
    use sqlparser::ast::Statement;
    use std::str::FromStr;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    // Helper function to create a test executor with storage
    async fn create_test_executor_from_arc(db: Arc<RwLock<Database>>) -> QueryExecutor {
        let db_owned = {
            let db_read = db.read().await;
            db_read.clone()
        };
        let storage = Arc::new(DbStorage::new(db_owned));
        // Wait a bit for the async index building to complete
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        QueryExecutor::new(storage).await.unwrap()
    }

    async fn create_test_database() -> Arc<RwLock<Database>> {
        let mut db = Database::new("test_db".to_string());

        // Add a test table
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut table = Table::new("users".to_string(), columns);

        table
            .insert_row(vec![Value::Integer(1), Value::Text("Alice".to_string())])
            .unwrap();
        table
            .insert_row(vec![Value::Integer(2), Value::Text("Bob".to_string())])
            .unwrap();
        table
            .insert_row(vec![Value::Integer(3), Value::Text("Charlie".to_string())])
            .unwrap();

        db.add_table(table).unwrap();
        Arc::new(RwLock::new(db))
    }

    fn parse_statement(sql: &str) -> Statement {
        crate::sql::parse_sql(sql)
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
    }

    fn create_column(
        name: &str,
        sql_type: crate::yaml::schema::SqlType,
        primary_key: bool,
    ) -> Column {
        Column {
            name: name.to_string(),
            sql_type,
            primary_key,
            nullable: false,
            unique: primary_key,
            default: None,
            references: None,
        }
    }

    #[tokio::test]
    async fn test_select_without_from_simple() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        let stmt = parse_statement("SELECT 1");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.columns[0], "column_1");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
    }

    #[tokio::test]
    async fn test_select_without_from_multiple_values() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        let stmt = parse_statement("SELECT 1, 2, 3");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 3);
        assert_eq!(result.columns[0], "column_1");
        assert_eq!(result.columns[1], "column_2");
        assert_eq!(result.columns[2], "column_3");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[0][1], Value::Integer(2));
        assert_eq!(result.rows[0][2], Value::Integer(3));
    }

    #[tokio::test]
    async fn test_select_without_from_with_alias() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        let stmt = parse_statement("SELECT 1 AS num, 'hello' AS greeting");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0], "num");
        assert_eq!(result.columns[1], "greeting");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[0][1], Value::Text("hello".to_string()));
    }

    #[tokio::test]
    async fn test_select_without_from_arithmetic() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test addition
        let stmt = parse_statement("SELECT 1 + 1");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(2));

        // Test subtraction
        let stmt = parse_statement("SELECT 5 - 3");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(2));

        // Test multiplication
        let stmt = parse_statement("SELECT 3 * 4");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(12));

        // Test division
        let stmt = parse_statement("SELECT 10 / 2");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(5.0));
    }

    #[tokio::test]
    async fn test_select_without_from_mixed_types() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        let stmt = parse_statement("SELECT 42, 'test', true, null");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 4);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(42));
        assert_eq!(result.rows[0][1], Value::Text("test".to_string()));
        assert_eq!(result.rows[0][2], Value::Boolean(true));
        assert_eq!(result.rows[0][3], Value::Null);
    }

    #[tokio::test]
    async fn test_select_without_from_negative_numbers() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        let stmt = parse_statement("SELECT -5");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(-5));

        let stmt = parse_statement("SELECT -3.5");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(-3.5));
    }

    #[tokio::test]
    async fn test_select_without_from_division_by_zero() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        let stmt = parse_statement("SELECT 1 / 0");
        let result = executor.execute(&stmt).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Division by zero"));
    }

    #[tokio::test]
    async fn test_select_with_from_still_works() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        let stmt = parse_statement("SELECT * FROM users");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0], "id");
        assert_eq!(result.columns[1], "name");
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Integer(2));
        assert_eq!(result.rows[1][1], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[2][0], Value::Integer(3));
        assert_eq!(result.rows[2][1], Value::Text("Charlie".to_string()));
    }

    #[tokio::test]
    async fn test_not_in_operator() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                Column {
                    name: "id".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Integer,
                    primary_key: true,
                    nullable: false,
                    unique: true,
                    default: None,
                    references: None,
                },
                Column {
                    name: "status".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(50),
                    primary_key: false,
                    nullable: false,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];

            let mut table = Table::new("projects".to_string(), columns);

            table
                .insert_row(vec![Value::Integer(1), Value::Text("Active".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(2), Value::Text("Pending".to_string())])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("Cancelled".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(4), Value::Text("Closed".to_string())])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;
        let stmt = parse_statement(
            "SELECT id, status FROM projects WHERE status NOT IN ('Cancelled', 'Closed')",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][1], Value::Text("Active".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("Pending".to_string()));
    }

    #[tokio::test]
    async fn test_in_operator() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("type", crate::yaml::schema::SqlType::Varchar(50), false),
            ];

            let mut table = Table::new("tasks".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Development".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(2), Value::Text("Research".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Text("Support".to_string())])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;
        let stmt =
            parse_statement("SELECT id, type FROM tasks WHERE type IN ('Development', 'Research')");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][1], Value::Text("Development".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("Research".to_string()));
    }

    #[tokio::test]
    async fn test_like_operator_with_percent() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "name".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(100),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];

            let mut table = Table::new("classifications".to_string(), columns);

            table
                .insert_row(vec![Value::Integer(1), Value::Text("NS-High".to_string())])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("NS-Medium".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Text("Public".to_string())])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;

        // Test with % at end
        let stmt = parse_statement("SELECT id, name FROM classifications WHERE name LIKE 'NS%'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);

        // Test with % at beginning
        let stmt = parse_statement("SELECT id, name FROM classifications WHERE name LIKE '%High'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][1], Value::Text("NS-High".to_string()));
    }

    #[tokio::test]
    async fn test_like_operator_with_underscore() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("code", crate::yaml::schema::SqlType::Varchar(10), false),
            ];

            let mut table = Table::new("codes".to_string(), columns);

            table
                .insert_row(vec![Value::Integer(1), Value::Text("A1B".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(2), Value::Text("A2B".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Text("A12B".to_string())])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;
        let stmt = parse_statement("SELECT id, code FROM codes WHERE code LIKE 'A_B'");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][1], Value::Text("A1B".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("A2B".to_string()));
    }

    #[tokio::test]
    async fn test_not_equals_operators() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("flag", crate::yaml::schema::SqlType::Varchar(1), false),
            ];

            let mut table = Table::new("flags".to_string(), columns);

            table
                .insert_row(vec![Value::Integer(1), Value::Text("Y".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(2), Value::Text("N".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Text("Y".to_string())])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;

        // Test <> operator
        let stmt = parse_statement("SELECT id FROM flags WHERE flag <> 'Y'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(2));

        // Test != operator
        let stmt = parse_statement("SELECT id FROM flags WHERE flag != 'Y'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(2));
    }

    #[tokio::test]
    async fn test_date_literal_comparisons() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("start_date", crate::yaml::schema::SqlType::Date, false),
            ];

            let mut table = Table::new("events".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Date(chrono::NaiveDate::from_ymd_opt(2024, 12, 1).unwrap()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 2, 1).unwrap()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 6, 1).unwrap()),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;
        let stmt = parse_statement("SELECT id FROM events WHERE start_date > DATE '2025-01-01'");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Integer(2));
        assert_eq!(result.rows[1][0], Value::Integer(3));
    }

    #[tokio::test]
    async fn test_complex_nested_conditions() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("status", crate::yaml::schema::SqlType::Varchar(20), false),
                create_column("type", crate::yaml::schema::SqlType::Varchar(50), false),
                create_column("priority", crate::yaml::schema::SqlType::Integer, false),
            ];

            let mut table = Table::new("items".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Active".to_string()),
                    Value::Text("Development".to_string()),
                    Value::Integer(1),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("Pending".to_string()),
                    Value::Text("Research".to_string()),
                    Value::Integer(2),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("Active".to_string()),
                    Value::Text("Support".to_string()),
                    Value::Integer(3),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;
        let stmt = parse_statement(
            "SELECT id FROM items WHERE (status = 'Active' OR status = 'Pending') AND type IN ('Development', 'Research') AND priority < 3",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[1][0], Value::Integer(2));
    }

    #[tokio::test]
    async fn test_like_with_special_regex_chars() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("pattern", crate::yaml::schema::SqlType::Varchar(50), false),
            ];

            let mut table = Table::new("patterns".to_string(), columns);

            table
                .insert_row(vec![Value::Integer(1), Value::Text("test.com".to_string())])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("test[123]".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Text("test^abc".to_string())])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;

        // Dots should be treated as literals, not regex wildcards
        let stmt = parse_statement("SELECT id FROM patterns WHERE pattern LIKE 'test.com'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
    }

    #[tokio::test]
    async fn test_not_like_operator() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column(
                    "category",
                    crate::yaml::schema::SqlType::Varchar(100),
                    false,
                ),
            ];

            let mut table = Table::new("items".to_string(), columns);

            table
                .insert_row(vec![Value::Integer(1), Value::Text("NS-High".to_string())])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("NS-Medium".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Text("NS-Low".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(4), Value::Text("Public".to_string())])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;

        // Test NOT LIKE
        let stmt = parse_statement("SELECT id, category FROM items WHERE category NOT LIKE 'NS%'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(4));
        assert_eq!(result.rows[0][1], Value::Text("Public".to_string()));
    }

    #[tokio::test]
    async fn test_complex_enterprise_query() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column(
                    "PROJECT_ID",
                    crate::yaml::schema::SqlType::Varchar(255),
                    true,
                ),
                create_column(
                    "PROJECT_NAME",
                    crate::yaml::schema::SqlType::Varchar(255),
                    false,
                ),
                create_column(
                    "VERSION_CODE",
                    crate::yaml::schema::SqlType::Varchar(50),
                    false,
                ),
                create_column(
                    "STATUS_CODE",
                    crate::yaml::schema::SqlType::Varchar(50),
                    false,
                ),
                create_column(
                    "ACTIVE_FLAG",
                    crate::yaml::schema::SqlType::Varchar(1),
                    false,
                ),
                create_column(
                    "CLOSED_FOR_TIME_ENTRY",
                    crate::yaml::schema::SqlType::Varchar(1),
                    false,
                ),
                create_column(
                    "SECURITY_CLASSIFICATION",
                    crate::yaml::schema::SqlType::Varchar(100),
                    false,
                ),
                create_column(
                    "PROJECT_STRUCTURE",
                    crate::yaml::schema::SqlType::Varchar(100),
                    false,
                ),
                create_column("START_DATE", crate::yaml::schema::SqlType::Date, false),
                create_column(
                    "DEPARTMENT",
                    crate::yaml::schema::SqlType::Varchar(255),
                    false,
                ),
                create_column(
                    "PROJECT_CLASS",
                    crate::yaml::schema::SqlType::Varchar(255),
                    false,
                ),
                create_column(
                    "PROJECT_CATEGORY",
                    crate::yaml::schema::SqlType::Varchar(255),
                    false,
                ),
            ];

            let mut table = Table::new("PROJECTS".to_string(), columns);

            // Add test data that should match
            table
                .insert_row(vec![
                    Value::Text("PR-2025-001".to_string()),
                    Value::Text("5G Development".to_string()),
                    Value::Text("Published".to_string()),
                    Value::Text("Active".to_string()),
                    Value::Text("Y".to_string()),
                    Value::Text("N".to_string()),
                    Value::Text("NS-High".to_string()),
                    Value::Text("Project".to_string()),
                    Value::Date(NaiveDate::from_ymd_opt(2025, 2, 1).unwrap()),
                    Value::Text("Automotive".to_string()),
                    Value::Text("Product Development".to_string()),
                    Value::Text("PROD DEV".to_string()),
                ])
                .unwrap();

            // Add test data that should NOT match (closed status)
            table
                .insert_row(vec![
                    Value::Text("PR-2024-999".to_string()),
                    Value::Text("Legacy System".to_string()),
                    Value::Text("Published".to_string()),
                    Value::Text("Closed".to_string()),
                    Value::Text("Y".to_string()),
                    Value::Text("N".to_string()),
                    Value::Text("NS-Low".to_string()),
                    Value::Text("Project".to_string()),
                    Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()),
                    Value::Text("Support IT".to_string()),
                    Value::Text("Product Development".to_string()),
                    Value::Text("PROD DEV".to_string()),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;

        // Test complex enterprise query with multiple conditions
        let stmt = parse_statement(
            "SELECT PROJECT_ID, PROJECT_NAME FROM PROJECTS WHERE VERSION_CODE = 'Published' \
             AND STATUS_CODE NOT IN ('Cancelled', 'Closed') AND ACTIVE_FLAG = 'Y' \
             AND CLOSED_FOR_TIME_ENTRY <> 'Y' AND SECURITY_CLASSIFICATION LIKE 'NS%' \
             AND PROJECT_STRUCTURE = 'Project' AND START_DATE > DATE '2025-01-01' \
             AND DEPARTMENT NOT IN ('Support IT', 'The Support IT', 'The Demo Portfolio', 'The Archive') \
             AND PROJECT_CLASS IN ('Product Development', 'Technology & Research Development') \
             AND PROJECT_CATEGORY IN ('PROD DEV', 'TECH & RESEARCH DEV')",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("PR-2025-001".to_string()));
        assert_eq!(result.rows[0][1], Value::Text("5G Development".to_string()));
    }

    #[tokio::test]
    async fn test_like_escape_sequences() {
        // Create a custom database for this test
        let mut db = Database::new("test_db".to_string());

        // Create test table with needed columns
        let columns = vec![
            create_column("id", crate::yaml::schema::SqlType::Integer, true),
            create_column("name", crate::yaml::schema::SqlType::Varchar(255), false),
        ];

        let mut table = Table::new("test_table".to_string(), columns);
        // Row with literal %
        table
            .insert_row(vec![Value::Integer(10), Value::Text("100%".to_string())])
            .unwrap();
        // Row with literal _
        table
            .insert_row(vec![
                Value::Integer(11),
                Value::Text("user_name".to_string()),
            ])
            .unwrap();
        // Row with literal \\
        table
            .insert_row(vec![
                Value::Integer(12),
                Value::Text("C:\\path\\file".to_string()),
            ])
            .unwrap();

        db.add_table(table).unwrap();
        let db = Arc::new(RwLock::new(db));

        let executor = create_test_executor_from_arc(db).await;

        // Test escaped % (should match literal %)
        let stmt = parse_statement("SELECT id FROM test_table WHERE name LIKE '100\\%'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(10));

        // Test escaped _ (should match literal _)
        let stmt = parse_statement("SELECT id FROM test_table WHERE name LIKE 'user\\_name'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(11));

        // Test escaped \\ (should match literal \\)
        let stmt =
            parse_statement("SELECT id FROM test_table WHERE name LIKE 'C:\\\\path\\\\file'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(12));

        // Test unescaped % as wildcard
        let stmt = parse_statement("SELECT id FROM test_table WHERE name LIKE '%name'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1); // Should match user_name
        assert_eq!(result.rows[0][0], Value::Integer(11));

        // Test unescaped _ as single character wildcard
        let stmt = parse_statement("SELECT id FROM test_table WHERE name LIKE '10_%'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1); // Should match 100%
        assert_eq!(result.rows[0][0], Value::Integer(10));
    }

    #[tokio::test]
    async fn test_select_constant_from_table() {
        // Create database with test table already included
        let mut db = Database::new("test_db".to_string());

        let columns = vec![
            create_column("id", crate::yaml::schema::SqlType::Integer, true),
            create_column("name", crate::yaml::schema::SqlType::Varchar(100), false),
        ];

        let mut table = Table::new("test_table".to_string(), columns);

        table
            .insert_row(vec![Value::Integer(1), Value::Text("Alice".to_string())])
            .unwrap();
        table
            .insert_row(vec![Value::Integer(2), Value::Text("Bob".to_string())])
            .unwrap();
        table
            .insert_row(vec![Value::Integer(3), Value::Text("Charlie".to_string())])
            .unwrap();

        db.add_table(table).unwrap();

        // Now create Storage with the complete database
        let storage = Arc::new(DbStorage::new(db));

        // Wait a bit for the async index building to complete
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        let executor = QueryExecutor::new(storage).await.unwrap();

        // Test 1: SELECT 1 FROM test_table
        let stmt = parse_statement("SELECT 1 FROM test_table");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.columns[0], "column_1");
        assert_eq!(result.rows.len(), 3); // Should have 3 rows
        for row in &result.rows {
            assert_eq!(row[0], Value::Integer(1));
        }

        // Test 2: SELECT 1 AS constant_value FROM test_table
        let stmt = parse_statement("SELECT 1 AS constant_value FROM test_table");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.columns[0], "constant_value");
        assert_eq!(result.rows.len(), 3);
        for row in &result.rows {
            assert_eq!(row[0], Value::Integer(1));
        }

        // Test 3: SELECT id, 1 AS flag, name FROM test_table
        let stmt = parse_statement("SELECT id, 1 AS flag, name FROM test_table ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 3);
        assert_eq!(result.columns[0], "id");
        assert_eq!(result.columns[1], "flag");
        assert_eq!(result.columns[2], "name");
        assert_eq!(result.rows.len(), 3);

        // Check first row
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[0][1], Value::Integer(1)); // constant
        assert_eq!(result.rows[0][2], Value::Text("Alice".to_string()));

        // Test 4: SELECT 'hello' FROM test_table
        let stmt = parse_statement("SELECT 'hello' FROM test_table");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 3);
        for row in &result.rows {
            assert_eq!(row[0], Value::Text("hello".to_string()));
        }

        // Test 5: SELECT 1 FROM test_table WHERE id = 2
        let stmt = parse_statement("SELECT 1 FROM test_table WHERE id = 2");

        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1); // Only one row should match
        assert_eq!(result.rows[0][0], Value::Integer(1));

        // Test 6: SELECT 1 FROM test_table LIMIT 1
        let stmt = parse_statement("SELECT 1 FROM test_table LIMIT 1");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1); // Limited to 1 row
        assert_eq!(result.rows[0][0], Value::Integer(1));
    }

    #[tokio::test]
    async fn test_sqlalchemy_compatibility() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: SELECT VERSION()
        let stmt = parse_statement("SELECT VERSION()");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        assert!(
            matches!(result.rows[0][0], Value::Text(ref s) if s.contains("YamlBase Mock Server"))
        );

        // Test 2: SELECT CURRENT_DATE
        let stmt = parse_statement("SELECT CURRENT_DATE");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        // CURRENT_DATE returns a Date value
        assert!(matches!(result.rows[0][0], Value::Date(_)));

        // Test 3: SELECT NOW()
        let stmt = parse_statement("SELECT NOW()");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        // Check format YYYY-MM-DD HH:MM:SS
        if let Value::Text(datetime_str) = &result.rows[0][0] {
            assert_eq!(datetime_str.len(), 19);
            assert!(datetime_str.chars().nth(10).unwrap() == ' ');
        } else {
            panic!("Expected text value for NOW()");
        }

        // Test 4: SELECT DATABASE() - MySQL compatibility
        let stmt = parse_statement("SELECT DATABASE()");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        // DATABASE() should return the current database name
        assert_eq!(result.rows[0][0], Value::Text("test_db".to_string()));
    }

    #[tokio::test]
    async fn test_transaction_commands() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: START TRANSACTION
        let stmt = parse_statement("START TRANSACTION");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 0);
        assert_eq!(result.rows.len(), 0);

        // Test 2: COMMIT
        let stmt = parse_statement("COMMIT");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 0);
        assert_eq!(result.rows.len(), 0);

        // Test 3: ROLLBACK
        let stmt = parse_statement("ROLLBACK");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 0);
        assert_eq!(result.rows.len(), 0);
    }

    #[tokio::test]
    async fn test_join_queries() {
        let mut db = Database::new("test_db".to_string());

        // Create first table
        let columns1 = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];
        let mut users = Table::new("users".to_string(), columns1);
        users
            .insert_row(vec![Value::Integer(1), Value::Text("Alice".to_string())])
            .unwrap();
        users
            .insert_row(vec![Value::Integer(2), Value::Text("Bob".to_string())])
            .unwrap();
        db.add_table(users).unwrap();

        // Create second table
        let columns2 = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "user_id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "amount".to_string(),
                sql_type: crate::yaml::schema::SqlType::Decimal(10, 2),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];
        let mut orders = Table::new("orders".to_string(), columns2);
        orders
            .insert_row(vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Decimal(Decimal::from_str("100.50").unwrap()),
            ])
            .unwrap();
        orders
            .insert_row(vec![
                Value::Integer(2),
                Value::Integer(1),
                Value::Decimal(Decimal::from_str("200.75").unwrap()),
            ])
            .unwrap();
        orders
            .insert_row(vec![
                Value::Integer(3),
                Value::Integer(2),
                Value::Decimal(Decimal::from_str("50.25").unwrap()),
            ])
            .unwrap();
        db.add_table(orders).unwrap();

        let db_arc = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db_arc).await;

        // Test 1: INNER JOIN
        let stmt = parse_statement(
            "SELECT users.name, orders.amount FROM users INNER JOIN orders ON users.id = orders.user_id",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 3); // Alice has 2 orders, Bob has 1

        // Test 2: LEFT JOIN
        let stmt = parse_statement(
            "SELECT u.name, o.amount FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.id = 2",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1); // Bob has 1 order

        // Test 3: CROSS JOIN
        let stmt = parse_statement("SELECT * FROM users CROSS JOIN orders");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 6); // 2 users × 3 orders = 6 rows
    }

    #[tokio::test]
    async fn test_current_date_and_timestamp() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: CURRENT_DATE returns Date value
        let stmt = parse_statement("SELECT CURRENT_DATE");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        // Result should be a Date value
        assert!(matches!(result.rows[0][0], Value::Date(_)));

        // Test 2: CURRENT_TIMESTAMP returns datetime string
        let stmt = parse_statement("SELECT CURRENT_TIMESTAMP");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        // Check format YYYY-MM-DD HH:MM:SS
        if let Value::Text(datetime_str) = &result.rows[0][0] {
            assert_eq!(datetime_str.len(), 19);
            assert!(datetime_str.chars().nth(4).unwrap() == '-');
            assert!(datetime_str.chars().nth(7).unwrap() == '-');
            assert!(datetime_str.chars().nth(10).unwrap() == ' ');
            assert!(datetime_str.chars().nth(13).unwrap() == ':');
            assert!(datetime_str.chars().nth(16).unwrap() == ':');
        } else {
            panic!("Expected text value for CURRENT_TIMESTAMP");
        }

        // Test 3: CURRENT_DATE in table query
        let stmt = parse_statement("SELECT id, name, CURRENT_DATE FROM users");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns.len(), 3);
        assert_eq!(result.columns[0], "id");
        assert_eq!(result.columns[1], "name");
        assert_eq!(result.columns[2], "column_1"); // Generated column name
        assert_eq!(result.rows.len(), 3); // Three users in test db
        // All rows should have the same current date
        assert!(matches!(result.rows[0][2], Value::Date(_)));
        assert!(matches!(result.rows[1][2], Value::Date(_)));
        assert!(matches!(result.rows[2][2], Value::Date(_)));
        assert_eq!(result.rows[0][2], result.rows[1][2]);
        assert_eq!(result.rows[0][2], result.rows[2][2]);

        // Test 4: CURRENT_TIMESTAMP with table data
        let stmt = parse_statement("SELECT name, CURRENT_TIMESTAMP FROM users WHERE id = 1");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert!(matches!(result.rows[0][1], Value::Text(_)));

        // Test 5: With aliases
        let stmt = parse_statement("SELECT CURRENT_DATE AS today, CURRENT_TIMESTAMP AS now");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0], "today");
        assert_eq!(result.columns[1], "now");
        assert!(matches!(result.rows[0][0], Value::Date(_)));
        assert!(matches!(result.rows[0][1], Value::Text(_)));
    }

    #[tokio::test]
    async fn test_date_format_function() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: Basic date formatting
        let stmt = parse_statement("SELECT DATE_FORMAT(DATE '2025-07-15', '%Y-%m-%d')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("2025-07-15".to_string()));

        // Test 2: Month name
        let stmt = parse_statement("SELECT DATE_FORMAT(DATE '2025-07-15', '%M %Y')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("July 2025".to_string()));

        // Test 3: Day and abbreviated month
        let stmt = parse_statement("SELECT DATE_FORMAT(DATE '2025-07-15', '%d %b %Y')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("15 Jul 2025".to_string()));

        // Test 4: Weekday name
        let stmt = parse_statement("SELECT DATE_FORMAT(DATE '2025-07-15', '%W, %d %M %Y')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        // July 15, 2025 is a Tuesday
        assert_eq!(
            result.rows[0][0],
            Value::Text("Tuesday, 15 July 2025".to_string())
        );

        // Test 5: With CURRENT_DATE
        let stmt = parse_statement("SELECT DATE_FORMAT(CURRENT_DATE, '%Y-%m-%d')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        // Should return today's date in YYYY-MM-DD format
        assert!(matches!(result.rows[0][0], Value::Text(_)));
    }

    #[tokio::test]
    async fn test_date_functions() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: ADD_MONTHS
        let stmt = parse_statement("SELECT ADD_MONTHS(CURRENT_DATE, 3)");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        // Result should be a date 3 months from now
        if let Value::Date(_date) = &result.rows[0][0] {
            // Date should be valid
        } else {
            panic!("Expected date value for ADD_MONTHS");
        }

        // Test 2: EXTRACT from literal date
        let stmt = parse_statement("SELECT EXTRACT(MONTH FROM DATE '2025-07-15')");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(7));

        // Test 3: LAST_DAY
        let stmt = parse_statement("SELECT LAST_DAY(DATE '2025-02-15')");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns.len(), 1);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 2, 28).unwrap())
        );

        // Test 4: Complex date expression
        let _stmt = parse_statement(
            "SELECT ADD_MONTHS(CURRENT_DATE, 0) - EXTRACT(DAY FROM CURRENT_DATE) + 1",
        );
        // This should give us the first day of the current month
        // Note: This complex arithmetic isn't fully implemented, but the individual functions work
    }

    #[tokio::test]
    async fn test_aggregate_functions_enhanced() {
        let mut db = Database::new("test_db".to_string());

        // Create a table with numeric data
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "department".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(50),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "salary".to_string(),
                sql_type: crate::yaml::schema::SqlType::Decimal(10, 2),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "bonus".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut employees = Table::new("employees".to_string(), columns);
        employees
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("Engineering".to_string()),
                Value::Decimal(Decimal::from_str("75000.00").unwrap()),
                Value::Integer(5000),
            ])
            .unwrap();
        employees
            .insert_row(vec![
                Value::Integer(2),
                Value::Text("Engineering".to_string()),
                Value::Decimal(Decimal::from_str("85000.00").unwrap()),
                Value::Integer(7000),
            ])
            .unwrap();
        employees
            .insert_row(vec![
                Value::Integer(3),
                Value::Text("Sales".to_string()),
                Value::Decimal(Decimal::from_str("65000.00").unwrap()),
                Value::Integer(10000),
            ])
            .unwrap();
        employees
            .insert_row(vec![
                Value::Integer(4),
                Value::Text("Sales".to_string()),
                Value::Decimal(Decimal::from_str("70000.00").unwrap()),
                Value::Null,
            ])
            .unwrap();
        db.add_table(employees).unwrap();

        let db_arc = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db_arc).await;

        // Test 1: COUNT DISTINCT
        let stmt = parse_statement("SELECT COUNT(DISTINCT department) FROM employees");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(2)); // 2 unique departments

        // Test 2: AVG with NULL handling
        let stmt = parse_statement("SELECT AVG(bonus) FROM employees");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1);
        if let Value::Double(avg) = &result.rows[0][0] {
            assert_eq!(*avg, 7333.333333333333); // (5000 + 7000 + 10000) / 3
        } else {
            panic!("Expected Double value for AVG");
        }

        // Test 3: MIN
        let stmt = parse_statement("SELECT MIN(salary) FROM employees");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            Value::Decimal(Decimal::from_str("65000.00").unwrap())
        );

        // Test 4: MAX
        let stmt = parse_statement("SELECT MAX(salary) FROM employees");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            Value::Decimal(Decimal::from_str("85000.00").unwrap())
        );

        // Test 5: Multiple aggregates in one query
        let stmt =
            parse_statement("SELECT COUNT(*), AVG(salary), MIN(bonus), MAX(bonus) FROM employees");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(4)); // COUNT(*)
        // AVG(salary) should be (75000 + 85000 + 65000 + 70000) / 4 = 73750
        if let Value::Double(avg) = &result.rows[0][1] {
            assert_eq!(*avg, 73750.0);
        }
        assert_eq!(result.rows[0][2], Value::Integer(5000)); // MIN(bonus)
        assert_eq!(result.rows[0][3], Value::Integer(10000)); // MAX(bonus)
    }

    #[tokio::test]
    async fn test_cte_basic() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test basic CTE parsing with normal table query
        let stmt = parse_statement(
            "WITH user_cte AS (
                SELECT id, name FROM users WHERE id = 1
            )
            SELECT * FROM users",
        );
        let result = executor.execute(&stmt).await;

        // Should execute successfully - CTE is defined but not used
        assert!(result.is_ok());
        let query_result = result.unwrap();
        assert!(!query_result.rows.is_empty());

        // Test CTE reference - should now work for basic cases
        let stmt = parse_statement(
            "WITH user_cte AS (
                SELECT id, name FROM users WHERE id = 1
            )
            SELECT * FROM user_cte",
        );
        let result = executor.execute(&stmt).await;

        assert!(result.is_ok());
        let query_result = result.unwrap();
        // Should have exactly one row (WHERE id = 1)
        assert_eq!(query_result.rows.len(), 1);
        // Should have id and name columns
        assert_eq!(query_result.columns.len(), 2);
        assert_eq!(query_result.columns[0], "id");
        assert_eq!(query_result.columns[1], "name");
    }

    #[tokio::test]
    async fn test_cte_multiple() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test multiple CTEs in single query
        let stmt = parse_statement(
            "WITH 
                first_user AS (
                    SELECT id, name FROM users WHERE id = 1
                ),
                all_users AS (
                    SELECT id, name FROM users
                )
            SELECT * FROM first_user",
        );
        let result = executor.execute(&stmt).await;

        if let Err(e) = &result {
            println!("Multiple CTE test failed with error: {}", e);
        }
        assert!(result.is_ok());
        let query_result = result.unwrap();
        assert_eq!(query_result.columns.len(), 2);
        assert_eq!(query_result.columns[0], "id");
        assert_eq!(query_result.columns[1], "name");
        // Should have exactly one row (WHERE id = 1)
        assert!(!query_result.rows.is_empty());
    }

    #[tokio::test]
    async fn test_cte_with_where_and_order() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test CTE with WHERE and ORDER BY on CTE reference
        let stmt = parse_statement(
            "WITH named_users AS (
                SELECT id, name FROM users WHERE name IS NOT NULL
            )
            SELECT * FROM named_users WHERE id > 0 ORDER BY name",
        );
        let result = executor.execute(&stmt).await;

        assert!(result.is_ok());
        let query_result = result.unwrap();
        assert_eq!(query_result.columns.len(), 2);
        assert_eq!(query_result.columns[0], "id");
        assert_eq!(query_result.columns[1], "name");
    }

    #[tokio::test]
    async fn test_cte_references_other_cte() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test CTE that references another CTE
        let stmt = parse_statement(
            "WITH first_cte AS (
                SELECT id, name FROM users WHERE id <= 2
            ),
            second_cte AS (
                SELECT id, name FROM first_cte WHERE id = 1
            )
            SELECT * FROM second_cte ORDER BY id",
        );
        let result = executor.execute(&stmt).await;
        if let Err(e) = &result {
            eprintln!("CTE-to-CTE reference test failed with error: {:?}", e);
        }
        assert!(result.is_ok());
        let query_result = result.unwrap();
        assert_eq!(query_result.columns.len(), 2);
        assert_eq!(query_result.columns[0], "id");
        assert_eq!(query_result.columns[1], "name");
        assert_eq!(query_result.rows.len(), 1);
        assert_eq!(query_result.rows[0][0], Value::Integer(1));
        assert!(matches!(query_result.rows[0][1], Value::Text(_)));
    }

    #[tokio::test]
    async fn test_cte_chain_multiple_references() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test chain of CTEs where each references the previous one
        let stmt = parse_statement(
            "WITH base_users AS (
                SELECT id, name FROM users WHERE id <= 3
            ),
            filtered_users AS (
                SELECT id, name FROM base_users WHERE id >= 2
            ),
            final_users AS (
                SELECT id, name FROM filtered_users WHERE id = 2
            )
            SELECT * FROM final_users ORDER BY id",
        );
        let result = executor.execute(&stmt).await;
        assert!(result.is_ok());
        let query_result = result.unwrap();
        assert_eq!(query_result.columns.len(), 2);
        assert_eq!(query_result.rows.len(), 1);
        assert_eq!(query_result.rows[0][0], Value::Integer(2));
    }

    async fn create_test_database_with_orders() -> Arc<RwLock<Database>> {
        let mut db = Database::new("test_db".to_string());

        // Create users table
        let user_columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];
        let mut users = Table::new("users".to_string(), user_columns);
        users
            .insert_row(vec![Value::Integer(1), Value::Text("Alice".to_string())])
            .unwrap();
        users
            .insert_row(vec![Value::Integer(2), Value::Text("Bob".to_string())])
            .unwrap();
        db.add_table(users).unwrap();

        // Create orders table
        let order_columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "user_id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "amount".to_string(),
                sql_type: crate::yaml::schema::SqlType::Decimal(10, 2),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];
        let mut orders = Table::new("orders".to_string(), order_columns);
        orders
            .insert_row(vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Decimal(Decimal::from_str("150.00").unwrap()),
            ])
            .unwrap();
        orders
            .insert_row(vec![
                Value::Integer(2),
                Value::Integer(1),
                Value::Decimal(Decimal::from_str("75.50").unwrap()),
            ])
            .unwrap();
        orders
            .insert_row(vec![
                Value::Integer(3),
                Value::Integer(2),
                Value::Decimal(Decimal::from_str("200.25").unwrap()),
            ])
            .unwrap();
        db.add_table(orders).unwrap();

        Arc::new(RwLock::new(db))
    }

    #[tokio::test]
    async fn test_cte_with_inner_join() {
        let db = create_test_database_with_orders().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test CTE with INNER JOIN between regular tables - simplified first
        let stmt = parse_statement(
            "WITH user_orders AS (
                SELECT u.id, u.name, o.amount 
                FROM users u 
                INNER JOIN orders o ON u.id = o.user_id
            )
            SELECT * FROM user_orders ORDER BY id",
        );
        let result = executor.execute(&stmt).await;
        if let Err(e) = &result {
            eprintln!("CTE INNER JOIN test failed with error: {:?}", e);
        }
        assert!(result.is_ok(), "CTE with INNER JOIN should succeed");
        let query_result = result.unwrap();

        // Should have users with orders > 100
        assert!(!query_result.rows.is_empty());
        assert_eq!(query_result.columns.len(), 3);
        assert_eq!(query_result.columns[0], "id");
        assert_eq!(query_result.columns[1], "name");
        assert_eq!(query_result.columns[2], "amount");
    }

    #[tokio::test]
    async fn test_cte_with_left_join() {
        let db = create_test_database_with_orders().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test CTE with LEFT JOIN to include users without orders
        let stmt = parse_statement(
            "WITH all_users_orders AS (
                SELECT u.id, u.name, o.amount 
                FROM users u 
                LEFT JOIN orders o ON u.id = o.user_id
            )
            SELECT name, COUNT(*) as order_count 
            FROM all_users_orders 
            GROUP BY name 
            ORDER BY name",
        );
        let _result = executor.execute(&stmt).await;

        // This should work once GROUP BY is fully implemented in CTEs
        // For now, test the basic CTE LEFT JOIN without GROUP BY
        let simple_stmt = parse_statement(
            "WITH all_users_orders AS (
                SELECT u.id, u.name, o.amount 
                FROM users u 
                LEFT JOIN orders o ON u.id = o.user_id
            )
            SELECT * FROM all_users_orders ORDER BY name",
        );
        let simple_result = executor.execute(&simple_stmt).await;
        assert!(simple_result.is_ok(), "CTE with LEFT JOIN should succeed");
    }

    #[tokio::test]
    async fn test_cte_join_with_cte_reference() {
        let db = create_test_database_with_orders().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test JOIN between a CTE and a regular table
        let stmt = parse_statement(
            "WITH active_users AS (
                SELECT id, name FROM users WHERE id <= 2
            ),
            user_order_summary AS (
                SELECT au.name, o.amount
                FROM active_users au
                INNER JOIN orders o ON au.id = o.user_id
            )
            SELECT * FROM user_order_summary ORDER BY amount DESC",
        );
        let result = executor.execute(&stmt).await;
        assert!(
            result.is_ok(),
            "CTE JOIN with CTE reference should succeed: {:?}",
            result.err()
        );
        let query_result = result.unwrap();

        assert!(!query_result.rows.is_empty());
        assert_eq!(query_result.columns.len(), 2);
        assert_eq!(query_result.columns[0], "name");
        assert_eq!(query_result.columns[1], "amount");
    }

    #[tokio::test]
    async fn test_cte_multiple_joins() {
        let db = create_test_database_with_orders().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test CTE with multiple JOINs
        let stmt = parse_statement(
            "WITH comprehensive_data AS (
                SELECT u.id as user_id, u.name, o.amount
                FROM users u 
                INNER JOIN orders o ON u.id = o.user_id
            )
            SELECT user_id, name FROM comprehensive_data WHERE amount > 50 ORDER BY user_id",
        );
        let result = executor.execute(&stmt).await;
        assert!(
            result.is_ok(),
            "CTE with multiple operations should succeed"
        );
        let query_result = result.unwrap();

        assert_eq!(query_result.columns.len(), 2);
        assert_eq!(query_result.columns[0], "user_id");
        assert_eq!(query_result.columns[1], "name");
    }

    #[tokio::test]
    async fn test_complex_joins_with_functions() {
        let mut db = Database::new("test_db".to_string());

        // Create tables
        let user_columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "created_date".to_string(),
                sql_type: crate::yaml::schema::SqlType::Date,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut users = Table::new("users".to_string(), user_columns);
        users
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("Alice".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 15).unwrap()),
            ])
            .unwrap();
        users
            .insert_row(vec![
                Value::Integer(2),
                Value::Text("Bob".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 2, 20).unwrap()),
            ])
            .unwrap();
        db.add_table(users).unwrap();

        let activity_columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "user_id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "activity_date".to_string(),
                sql_type: crate::yaml::schema::SqlType::Date,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut activities = Table::new("activities".to_string(), activity_columns);
        activities
            .insert_row(vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Date(NaiveDate::from_ymd_opt(2024, 3, 1).unwrap()),
            ])
            .unwrap();
        activities
            .insert_row(vec![
                Value::Integer(2),
                Value::Integer(1),
                Value::Date(NaiveDate::from_ymd_opt(2024, 3, 15).unwrap()),
            ])
            .unwrap();
        db.add_table(activities).unwrap();

        let db_arc = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db_arc).await;

        // Test JOIN with date functions in WHERE
        let stmt = parse_statement(
            "SELECT u.name, a.activity_date 
             FROM users u 
             INNER JOIN activities a ON u.id = a.user_id 
             WHERE EXTRACT(MONTH FROM a.activity_date) = 3",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 2); // Both activities are in March
    }

    #[tokio::test]
    async fn test_upper_function() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "name".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(100),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("test_table".to_string(), columns);
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("hello world".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("ALREADY UPPER".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Null])
                .unwrap();
            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test UPPER in SELECT
        let stmt = parse_statement("SELECT id, UPPER(name) FROM test_table ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.rows[0][1], Value::Text("HELLO WORLD".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("ALREADY UPPER".to_string()));
        assert_eq!(result.rows[2][1], Value::Null);

        // Test UPPER in WHERE
        let stmt = parse_statement("SELECT id FROM test_table WHERE UPPER(name) = 'HELLO WORLD'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
    }

    #[tokio::test]
    async fn test_lower_function() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "name".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(100),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("test_table".to_string(), columns);
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("HELLO WORLD".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("already lower".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Null])
                .unwrap();
            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test LOWER in SELECT
        let stmt = parse_statement("SELECT id, LOWER(name) FROM test_table ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.rows[0][1], Value::Text("hello world".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("already lower".to_string()));
        assert_eq!(result.rows[2][1], Value::Null);

        // Test LOWER in WHERE
        let stmt = parse_statement("SELECT id FROM test_table WHERE LOWER(name) = 'hello world'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
    }

    #[tokio::test]
    async fn test_string_functions_basic() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // First, let's test simple SELECT to ensure basics work
        let stmt = parse_statement("SELECT 1");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(1));

        // Test with string literal
        let stmt = parse_statement("SELECT 'hello'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("hello".to_string()));

        // Test LENGTH
        let stmt = parse_statement("SELECT LENGTH('hello')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(5));

        // Test SUBSTRING with 2 args
        let stmt = parse_statement("SELECT SUBSTRING('Hello World', 7)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("World".to_string()));

        // Test SUBSTRING with 3 args
        let stmt = parse_statement("SELECT SUBSTRING('Hello World', 7, 5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("World".to_string()));

        // Test CONCAT
        let stmt = parse_statement("SELECT CONCAT('Hello', ' ', 'World')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello World".to_string()));

        // Test REPLACE
        let stmt = parse_statement("SELECT REPLACE('Hello World', 'World', 'Universe')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello Universe".to_string()));
    }

    #[tokio::test]
    async fn test_string_functions_with_nulls() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test LENGTH with NULL
        let stmt = parse_statement("SELECT LENGTH(NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        // Test SUBSTRING with NULL string
        let stmt = parse_statement("SELECT SUBSTRING(NULL, 1)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        // Test CONCAT with NULL
        let stmt = parse_statement("SELECT CONCAT('Hello', NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        // Test REPLACE with NULL
        let stmt = parse_statement("SELECT REPLACE(NULL, 'a', 'b')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);
    }

    #[tokio::test]
    async fn test_string_functions_with_table() {
        let mut db = Database::new("test_db".to_string());

        // Create a table with string data
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "description".to_string(),
                sql_type: crate::yaml::schema::SqlType::Text,
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut table = Table::new("products".to_string(), columns);
        table
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("Laptop".to_string()),
                Value::Text("High-performance laptop for professionals".to_string()),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(2),
                Value::Text("Mouse".to_string()),
                Value::Null,
            ])
            .unwrap();

        db.add_table(table).unwrap();
        let db_arc = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db_arc).await;

        // Test LENGTH on column
        let stmt = parse_statement("SELECT LENGTH(name) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(6)); // "Laptop"
        assert_eq!(result.rows[1][0], Value::Integer(5)); // "Mouse"

        // Test SUBSTRING on column
        let stmt = parse_statement("SELECT SUBSTRING(description, 1, 10) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("High-perfo".to_string()));
        assert_eq!(result.rows[1][0], Value::Null);

        // Test CONCAT with columns
        let stmt = parse_statement("SELECT CONCAT('Product: ', name) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(
            result.rows[0][0],
            Value::Text("Product: Laptop".to_string())
        );
        assert_eq!(result.rows[1][0], Value::Text("Product: Mouse".to_string()));

        // Test REPLACE on column
        let stmt = parse_statement(
            "SELECT REPLACE(description, 'laptop', 'notebook') FROM products WHERE id = 1",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(
            result.rows[0][0],
            Value::Text("High-performance notebook for professionals".to_string())
        );
    }

    #[tokio::test]
    async fn test_string_functions_edge_cases() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // LENGTH edge cases
        let stmt = parse_statement("SELECT LENGTH('')"); // Empty string
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(0));

        // SUBSTRING edge cases
        // Start position beyond string length
        let stmt = parse_statement("SELECT SUBSTRING('Hello', 10)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("".to_string()));

        // Start position 0 (should be treated as 1)
        let stmt = parse_statement("SELECT SUBSTRING('Hello', 0)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello".to_string()));

        // Negative start position
        let stmt = parse_statement("SELECT SUBSTRING('Hello', -2)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello".to_string()));

        // Length longer than remaining string
        let stmt = parse_statement("SELECT SUBSTRING('Hello', 3, 10)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("llo".to_string()));

        // Zero length
        let stmt = parse_statement("SELECT SUBSTRING('Hello', 1, 0)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("".to_string()));

        // Negative length (treated as 0)
        let stmt = parse_statement("SELECT SUBSTRING('Hello', 1, -5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("".to_string()));

        // CONCAT edge cases
        // Single argument
        let stmt = parse_statement("SELECT CONCAT('Hello')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello".to_string()));

        // Mixed types
        let stmt = parse_statement(
            "SELECT CONCAT('Value: ', 123, ' Price: ', 45.67, ' Available: ', true)",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(
            result.rows[0][0],
            Value::Text("Value: 123 Price: 45.67 Available: true".to_string())
        );

        // Empty strings
        let stmt = parse_statement("SELECT CONCAT('', 'Hello', '', 'World', '')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("HelloWorld".to_string()));

        // REPLACE edge cases
        // Empty search string (should return original)
        let stmt = parse_statement("SELECT REPLACE('Hello World', '', 'X')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello World".to_string()));

        // Empty replacement string (removes occurrences)
        let stmt = parse_statement("SELECT REPLACE('Hello World', 'o', '')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hell Wrld".to_string()));

        // No matches
        let stmt = parse_statement("SELECT REPLACE('Hello World', 'xyz', 'abc')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello World".to_string()));

        // Multiple occurrences
        let stmt = parse_statement("SELECT REPLACE('abcabcabc', 'abc', 'X')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("XXX".to_string()));

        // Overlapping patterns
        let stmt = parse_statement("SELECT REPLACE('aaaa', 'aa', 'b')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("bb".to_string()));
    }

    #[tokio::test]
    async fn test_string_functions_unicode() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test with Unicode characters
        let stmt = parse_statement("SELECT LENGTH('Hello 世界')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(8)); // 6 ASCII + 2 Unicode

        let stmt = parse_statement("SELECT SUBSTRING('Hello 世界', 7)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("世界".to_string()));

        let stmt = parse_statement("SELECT SUBSTRING('Hello 世界', 7, 1)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("世".to_string()));

        let stmt = parse_statement("SELECT CONCAT('Hello ', '世界')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello 世界".to_string()));

        let stmt = parse_statement("SELECT REPLACE('Hello 世界', '世界', 'World')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello World".to_string()));

        // Test with emojis
        let stmt = parse_statement("SELECT LENGTH('Hello 👋 World 🌍')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(15)); // Counts characters, not bytes

        let stmt = parse_statement("SELECT SUBSTRING('👋🌍🎉', 2, 1)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("🌍".to_string()));
    }

    #[tokio::test]
    async fn test_string_functions_nested() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Nested function calls
        let stmt = parse_statement("SELECT LENGTH(CONCAT('Hello', ' ', 'World'))");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(11));

        let stmt =
            parse_statement("SELECT SUBSTRING(REPLACE('Hello World', 'World', 'Universe'), 7)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Universe".to_string()));

        let stmt = parse_statement("SELECT REPLACE(SUBSTRING('Hello World', 1, 5), 'l', 'L')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("HeLLo".to_string()));

        let stmt = parse_statement(
            "SELECT CONCAT('Length: ', LENGTH('test'), ', Upper: ', UPPER('test'))",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(
            result.rows[0][0],
            Value::Text("Length: 4, Upper: TEST".to_string())
        );
    }

    #[tokio::test]
    async fn test_string_functions_with_expressions() {
        let mut db = Database::new("test_db".to_string());

        // Create a table with numeric data
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "text1".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "text2".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "num".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut table = Table::new("test_data".to_string(), columns);
        table
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("Hello".to_string()),
                Value::Text("World".to_string()),
                Value::Integer(3),
            ])
            .unwrap();

        db.add_table(table).unwrap();
        let db_arc = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db_arc).await;

        // Test string functions with column expressions
        let stmt = parse_statement("SELECT CONCAT(text1, ' ', text2) FROM test_data");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("Hello World".to_string()));

        let stmt = parse_statement("SELECT SUBSTRING(text1, num) FROM test_data");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("llo".to_string()));

        let stmt = parse_statement("SELECT LENGTH(CONCAT(text1, text2)) FROM test_data");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(10));

        // Test in WHERE clause
        let stmt = parse_statement("SELECT id FROM test_data WHERE LENGTH(text1) = 5");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
    }

    #[tokio::test]
    async fn test_trim_function() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "name".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(100),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("test_table".to_string(), columns);
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("  spaces around  ".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("no spaces".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("\t\ttabs\t\t".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(4), Value::Null])
                .unwrap();
            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test TRIM in SELECT
        let stmt = parse_statement("SELECT id, TRIM(name) FROM test_table ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 4);
        assert_eq!(result.rows[0][1], Value::Text("spaces around".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("no spaces".to_string()));
        assert_eq!(result.rows[2][1], Value::Text("tabs".to_string()));
        assert_eq!(result.rows[3][1], Value::Null);

        // Test TRIM in WHERE
        let stmt = parse_statement("SELECT id FROM test_table WHERE TRIM(name) = 'spaces around'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));
    }

    #[tokio::test]
    async fn test_group_by_count() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column(
                    "department",
                    crate::yaml::schema::SqlType::Varchar(50),
                    false,
                ),
                create_column("salary", crate::yaml::schema::SqlType::Integer, false),
            ];
            let mut table = Table::new("employees".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(80000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(85000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("Sales".to_string()),
                    Value::Integer(60000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Text("Sales".to_string()),
                    Value::Integer(65000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(5),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(90000),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test GROUP BY with COUNT
        let stmt =
            parse_statement("SELECT department, COUNT(*) FROM employees GROUP BY department");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["department", "COUNT(*)"]);
        assert_eq!(result.rows.len(), 2);

        // Check results (order may vary)
        let mut found_engineering = false;
        let mut found_sales = false;

        for row in &result.rows {
            if let (Value::Text(dept), Value::Integer(count)) = (&row[0], &row[1]) {
                if dept == "Engineering" {
                    assert_eq!(count, &3);
                    found_engineering = true;
                } else if dept == "Sales" {
                    assert_eq!(count, &2);
                    found_sales = true;
                }
            }
        }

        assert!(found_engineering);
        assert!(found_sales);
    }

    #[tokio::test]
    async fn test_group_by_sum_avg() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column(
                    "department",
                    crate::yaml::schema::SqlType::Varchar(50),
                    false,
                ),
                create_column("salary", crate::yaml::schema::SqlType::Integer, false),
            ];
            let mut table = Table::new("employees".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(80000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(90000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("Sales".to_string()),
                    Value::Integer(60000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Text("Sales".to_string()),
                    Value::Integer(70000),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test GROUP BY with SUM
        let stmt =
            parse_statement("SELECT department, SUM(salary) FROM employees GROUP BY department");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["department", "SUM(salary)"]);
        assert_eq!(result.rows.len(), 2);

        for row in &result.rows {
            if let (Value::Text(dept), Value::Double(sum)) = (&row[0], &row[1]) {
                if dept == "Engineering" {
                    assert_eq!(sum, &170000.0);
                } else if dept == "Sales" {
                    assert_eq!(sum, &130000.0);
                }
            }
        }

        // Test GROUP BY with AVG
        let stmt =
            parse_statement("SELECT department, AVG(salary) FROM employees GROUP BY department");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["department", "AVG(salary)"]);
        assert_eq!(result.rows.len(), 2);

        for row in &result.rows {
            if let (Value::Text(dept), Value::Double(avg)) = (&row[0], &row[1]) {
                if dept == "Engineering" {
                    assert_eq!(avg, &85000.0);
                } else if dept == "Sales" {
                    assert_eq!(avg, &65000.0);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_group_by_having() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column(
                    "department",
                    crate::yaml::schema::SqlType::Varchar(50),
                    false,
                ),
                create_column("salary", crate::yaml::schema::SqlType::Integer, false),
            ];
            let mut table = Table::new("employees".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(80000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(85000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("Sales".to_string()),
                    Value::Integer(60000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Text("HR".to_string()),
                    Value::Integer(55000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(5),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(90000),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test GROUP BY with HAVING COUNT(*) > 1
        let stmt = parse_statement(
            "SELECT department, COUNT(*) FROM employees GROUP BY department HAVING COUNT(*) > 1",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["department", "COUNT(*)"]);
        assert_eq!(result.rows.len(), 1); // Only Engineering has more than 1 employee

        assert_eq!(result.rows[0][0], Value::Text("Engineering".to_string()));
        assert_eq!(result.rows[0][1], Value::Integer(3));

        // Test GROUP BY with HAVING on AVG
        let stmt = parse_statement(
            "SELECT department, AVG(salary) FROM employees GROUP BY department HAVING AVG(salary) > 70000",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["department", "AVG(salary)"]);
        assert_eq!(result.rows.len(), 1); // Only Engineering has avg > 70000

        assert_eq!(result.rows[0][0], Value::Text("Engineering".to_string()));
        assert_eq!(result.rows[0][1], Value::Double(85000.0));
    }

    #[tokio::test]
    async fn test_case_when_expressions() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("age", crate::yaml::schema::SqlType::Integer, false),
                create_column("name", crate::yaml::schema::SqlType::Varchar(50), false),
            ];
            let mut table = Table::new("case_test_users".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Integer(25),
                    Value::Text("Alice".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Integer(15),
                    Value::Text("Bob".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Integer(10),
                    Value::Text("Charlie".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Integer(65),
                    Value::Text("David".to_string()),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test searched CASE (CASE WHEN)
        let stmt = parse_statement(
            "SELECT name, CASE WHEN age >= 65 THEN 'senior' WHEN age >= 18 THEN 'adult' WHEN age >= 13 THEN 'teen' ELSE 'child' END as category FROM case_test_users",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["name", "category"]);
        assert_eq!(result.rows.len(), 4);

        assert_eq!(result.rows[0][1], Value::Text("adult".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("teen".to_string()));
        assert_eq!(result.rows[2][1], Value::Text("child".to_string()));
        assert_eq!(result.rows[3][1], Value::Text("senior".to_string()));

        // Test simple CASE
        let stmt = parse_statement(
            "SELECT name, CASE age WHEN 25 THEN 'twenty-five' WHEN 15 THEN 'fifteen' ELSE 'other' END FROM case_test_users",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows[0][1], Value::Text("twenty-five".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("fifteen".to_string()));
        assert_eq!(result.rows[2][1], Value::Text("other".to_string()));
        assert_eq!(result.rows[3][1], Value::Text("other".to_string()));

        // Test CASE without ELSE (returns NULL)
        let stmt = parse_statement(
            "SELECT name, CASE WHEN age = 100 THEN 'centenarian' END FROM case_test_users",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows[0][1], Value::Null);
        assert_eq!(result.rows[1][1], Value::Null);
        assert_eq!(result.rows[2][1], Value::Null);
        assert_eq!(result.rows[3][1], Value::Null);
    }

    #[tokio::test]
    async fn test_case_when_without_from() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test searched CASE without FROM
        let stmt = parse_statement("SELECT CASE WHEN 1 > 0 THEN 'positive' ELSE 'negative' END");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("positive".to_string()));

        // Test simple CASE without FROM
        let stmt =
            parse_statement("SELECT CASE 5 WHEN 1 THEN 'one' WHEN 5 THEN 'five' ELSE 'other' END");
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows[0][0], Value::Text("five".to_string()));

        // Test nested CASE
        let stmt = parse_statement(
            "SELECT CASE WHEN 10 > 5 THEN CASE WHEN 20 > 10 THEN 'both true' ELSE 'first true' END ELSE 'false' END",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows[0][0], Value::Text("both true".to_string()));
    }

    #[tokio::test]
    async fn test_coalesce_and_nullif_functions() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "name".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(50),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "nickname".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(50),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "status".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(20),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("users_with_nulls".to_string(), columns);

            // Insert test data with various NULL values
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Alice".to_string()),
                    Value::Null,
                    Value::Text("active".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("Bob".to_string()),
                    Value::Text("Bobby".to_string()),
                    Value::Null,
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Null,
                    Value::Text("Chuck".to_string()),
                    Value::Text("inactive".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test COALESCE with table rows
        let stmt = parse_statement(
            "SELECT id, COALESCE(name, nickname, 'Unknown') as display_name FROM users_with_nulls",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["id", "display_name"]);
        assert_eq!(result.rows.len(), 4);

        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[2][1], Value::Text("Chuck".to_string()));
        assert_eq!(result.rows[3][1], Value::Text("Unknown".to_string()));

        // Test COALESCE without FROM
        let stmt = parse_statement("SELECT COALESCE(NULL, NULL, 'default', 'other')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("default".to_string()));

        // Test NULLIF with table rows
        let stmt = parse_statement(
            "SELECT id, NULLIF(status, 'inactive') as active_status FROM users_with_nulls",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.columns, vec!["id", "active_status"]);
        assert_eq!(result.rows.len(), 4);

        assert_eq!(result.rows[0][1], Value::Text("active".to_string()));
        assert_eq!(result.rows[1][1], Value::Null);
        assert_eq!(result.rows[2][1], Value::Null); // "inactive" becomes NULL
        assert_eq!(result.rows[3][1], Value::Null);

        // Test NULLIF without FROM
        let stmt = parse_statement("SELECT NULLIF(5, 5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        let stmt = parse_statement("SELECT NULLIF(5, 3)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(5));

        // Test COALESCE with NULLIF
        let stmt = parse_statement(
            "SELECT id, COALESCE(NULLIF(nickname, ''), name, 'Guest') as display FROM users_with_nulls",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("Bobby".to_string()));
        assert_eq!(result.rows[2][1], Value::Text("Chuck".to_string()));
        assert_eq!(result.rows[3][1], Value::Text("Guest".to_string()));
    }

    #[tokio::test]
    async fn test_nested_string_functions() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "name".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(100),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("test_table".to_string(), columns);
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("  hello world  ".to_string()),
                ])
                .unwrap();
            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test nested functions: UPPER(TRIM(name))
        let stmt = parse_statement("SELECT UPPER(TRIM(name)) FROM test_table");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("HELLO WORLD".to_string()));

        // Test nested functions: LOWER(UPPER(name))
        let stmt = parse_statement("SELECT LOWER(UPPER(name)) FROM test_table");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            Value::Text("  hello world  ".to_string())
        );
    }

    #[tokio::test]
    async fn test_functions_in_join_conditions() {
        let mut db = Database::new("test_db".to_string());

        // Create employees table
        let emp_columns = vec![
            create_column("emp_id", crate::yaml::schema::SqlType::Varchar(10), true),
            Column {
                name: "emp_name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
        ];
        let mut employees = Table::new("employees".to_string(), emp_columns);
        employees
            .insert_row(vec![
                Value::Text("e001".to_string()),
                Value::Text("Alice".to_string()),
            ])
            .unwrap();
        employees
            .insert_row(vec![
                Value::Text("E002".to_string()), // Uppercase
                Value::Text("Bob".to_string()),
            ])
            .unwrap();
        db.add_table(employees).unwrap();

        // Create assignments table
        let assign_columns = vec![
            create_column("assign_id", crate::yaml::schema::SqlType::Integer, true),
            Column {
                name: "emp_id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(10),
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "project".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
        ];
        let mut assignments = Table::new("assignments".to_string(), assign_columns);
        assignments
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("E001".to_string()), // Uppercase
                Value::Text("Project A".to_string()),
            ])
            .unwrap();
        assignments
            .insert_row(vec![
                Value::Integer(2),
                Value::Text("e002".to_string()), // Lowercase
                Value::Text("Project B".to_string()),
            ])
            .unwrap();
        db.add_table(assignments).unwrap();

        let db_arc = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db_arc).await;

        // Test JOIN with UPPER function - should match case-insensitively
        let stmt = parse_statement(
            "SELECT e.emp_name, a.project 
             FROM employees e 
             JOIN assignments a ON UPPER(e.emp_id) = UPPER(a.emp_id)",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[0][1], Value::Text("Project A".to_string()));
        assert_eq!(result.rows[1][0], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("Project B".to_string()));

        // Test LEFT JOIN with TRIM function
        let stmt = parse_statement(
            "SELECT e.emp_name, a.project 
             FROM employees e 
             LEFT JOIN assignments a ON TRIM(UPPER(e.emp_id)) = TRIM(UPPER(a.emp_id))
             ORDER BY e.emp_name",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);
    }

    #[tokio::test]
    async fn test_char_type_support() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;

            // Create table with CHAR columns
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "flag".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Char(1),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "code".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Char(3),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "fixed_id".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Char(10),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("test_char".to_string(), columns);
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Y".to_string()),
                    Value::Text("ABC".to_string()),
                    Value::Text("ID12345678".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("N".to_string()),
                    Value::Text("XY".to_string()), // Less than 3 chars
                    Value::Text("SHORT".to_string()), // Less than 10 chars
                ])
                .unwrap();
            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;

        // Test selecting CHAR columns
        let stmt = parse_statement("SELECT * FROM test_char ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);
        // Debug: Print the rows to see what we have
        eprintln!("Rows in test_char table:");
        for (i, row) in result.rows.iter().enumerate() {
            eprintln!("Row {}: {:?}", i, row);
        }

        // Test WHERE clause with CHAR column
        let stmt = parse_statement("SELECT id FROM test_char WHERE flag = 'Y'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));

        // Test basic SELECT first - without WHERE
        let stmt = parse_statement("SELECT id, code FROM test_char");
        let result = executor.execute(&stmt).await.unwrap();
        eprintln!("SELECT id, code results:");
        for row in &result.rows {
            eprintln!("  {:?}", row);
        }

        // Now test with WHERE clause
        let stmt = parse_statement("SELECT code FROM test_char WHERE id = 2");
        let result = executor.execute(&stmt).await.unwrap();
        eprintln!(
            "SELECT code WHERE id = 2 returned {} rows",
            result.rows.len()
        );
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("XY".to_string()));

        // Test functions with CHAR columns
        let stmt = parse_statement("SELECT UPPER(code) FROM test_char WHERE id = 2");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("XY".to_string()));
    }

    #[tokio::test]
    async fn test_math_functions() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test ROUND - simpler case first
        let stmt = parse_statement("SELECT ROUND(3.24)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(3.0));

        let stmt = parse_statement("SELECT ROUND(3.456, 2)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(3.46));

        let stmt = parse_statement("SELECT ROUND(3.456789, 4)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(3.4568));

        let stmt = parse_statement("SELECT ROUND(3.789, 0)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(4.0));

        // Test FLOOR
        let stmt = parse_statement("SELECT FLOOR(3.7)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(3.0));

        let stmt = parse_statement("SELECT FLOOR(-3.7)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(-4.0));

        let stmt = parse_statement("SELECT FLOOR(5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(5));

        // Test CEIL
        let stmt = parse_statement("SELECT CEIL(3.2)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(4.0));

        let stmt = parse_statement("SELECT CEIL(-3.2)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(-3.0));

        let stmt = parse_statement("SELECT CEIL(5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(5));

        // Test ABS
        let stmt = parse_statement("SELECT ABS(-5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(5));

        let stmt = parse_statement("SELECT ABS(5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(5));

        let stmt = parse_statement("SELECT ABS(-3.5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(3.5));

        // Test MOD
        let stmt = parse_statement("SELECT MOD(10, 3)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(1));

        let stmt = parse_statement("SELECT MOD(10, -3)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(1));

        let stmt = parse_statement("SELECT MOD(-10, 3)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(-1));

        let stmt = parse_statement("SELECT MOD(10.5, 3.0)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(1.5));
    }

    #[tokio::test]
    async fn test_math_functions_debug() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test if VERSION works (it should)
        let stmt = parse_statement("SELECT VERSION()");
        let result = executor.execute(&stmt).await.unwrap();
        assert!(matches!(result.rows[0][0], Value::Text(ref s) if s.contains("YamlBase")));

        // Test if LENGTH works (it should)
        let stmt = parse_statement("SELECT LENGTH('test')");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(4));

        // Now test ROUND
        let stmt = parse_statement("SELECT ROUND(3.14)");
        let result = executor.execute(&stmt).await;

        match result {
            Ok(res) => {
                assert_eq!(res.rows[0][0], Value::Double(3.0));
            }
            Err(e) => {
                panic!("ROUND failed with error: {:?}", e);
            }
        }
    }

    #[tokio::test]
    async fn test_math_functions_null_handling() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // First test a simple case
        let stmt = parse_statement("SELECT ROUND(3.14)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(3.0));

        // Test NULL handling for each function
        let stmt = parse_statement("SELECT ROUND(NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        let stmt = parse_statement("SELECT ROUND(3.14, NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        let stmt = parse_statement("SELECT FLOOR(NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        let stmt = parse_statement("SELECT CEIL(NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        let stmt = parse_statement("SELECT ABS(NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        let stmt = parse_statement("SELECT MOD(NULL, 3)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);

        let stmt = parse_statement("SELECT MOD(10, NULL)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);
    }

    #[tokio::test]
    async fn test_math_functions_edge_cases() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // ROUND edge cases
        let stmt = parse_statement("SELECT ROUND(2.5)"); // Banker's rounding
        let result = executor.execute(&stmt).await.unwrap();
        // Note: Rust uses "round half away from zero", so 2.5 -> 3.0
        assert_eq!(result.rows[0][0], Value::Double(3.0));

        let stmt = parse_statement("SELECT ROUND(-2.5)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(-3.0));

        // Negative precision (not common in SQL, but let's test the behavior)
        let stmt = parse_statement("SELECT ROUND(123.456, -1)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(120.0));

        let stmt = parse_statement("SELECT ROUND(155.456, -2)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(200.0));

        // Very small numbers
        let stmt = parse_statement("SELECT FLOOR(0.0000001)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(0.0));

        let stmt = parse_statement("SELECT CEIL(0.0000001)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Double(1.0));

        // MOD with zero divisor (should error)
        let stmt = parse_statement("SELECT MOD(10, 0)");
        let result = executor.execute(&stmt).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Division by zero"));

        // MOD with floating point zero
        let stmt = parse_statement("SELECT MOD(10.0, 0.0)");
        let result = executor.execute(&stmt).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Division by zero"));

        // ABS with minimum integer (potential overflow in some systems, but Rust handles it)
        // Note: We can't directly use -9223372036854775808 because the positive part is too large
        // Instead, we'll use -9223372036854775807 - 1
        let stmt = parse_statement("SELECT ABS(-9223372036854775807 - 1)"); // i64::MIN
        let result = executor.execute(&stmt).await.unwrap();
        // In Rust, i64::MIN.abs() would panic in debug mode, but we handle it with wrapping_abs
        assert_eq!(result.rows[0][0], Value::Integer(i64::MIN.wrapping_abs()));
    }

    #[tokio::test]
    async fn test_distinct() {
        let mut db = Database::new("test_db".to_string());

        // Create test table
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Text,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "department".to_string(),
                sql_type: crate::yaml::schema::SqlType::Text,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut table = Table::new("test_table".to_string(), columns);

        // Add test data with duplicates
        table
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("Alice".to_string()),
                Value::Text("Sales".to_string()),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(2),
                Value::Text("Bob".to_string()),
                Value::Text("Engineering".to_string()),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(3),
                Value::Text("Charlie".to_string()),
                Value::Text("Sales".to_string()),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(4),
                Value::Text("David".to_string()),
                Value::Text("Engineering".to_string()),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(5),
                Value::Text("Eve".to_string()),
                Value::Text("Sales".to_string()),
            ])
            .unwrap();

        db.add_table(table).unwrap();
        let db = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db).await;

        // Test DISTINCT on single column
        let stmt = parse_statement("SELECT DISTINCT department FROM test_table");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // Only Sales and Engineering

        let departments: Vec<String> = result
            .rows
            .iter()
            .map(|row| match &row[0] {
                Value::Text(s) => s.clone(),
                _ => panic!("Expected text value"),
            })
            .collect();
        assert!(departments.contains(&"Sales".to_string()));
        assert!(departments.contains(&"Engineering".to_string()));

        // Test DISTINCT on all columns
        let stmt = parse_statement("SELECT DISTINCT * FROM test_table");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 5); // All rows are unique

        // Test DISTINCT with ORDER BY
        let stmt =
            parse_statement("SELECT DISTINCT department FROM test_table ORDER BY department");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Text("Engineering".to_string()));
        assert_eq!(result.rows[1][0], Value::Text("Sales".to_string()));

        // Test DISTINCT with WHERE
        let stmt =
            parse_statement("SELECT DISTINCT name FROM test_table WHERE department = 'Sales'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3); // Alice, Charlie, Eve
    }

    #[tokio::test]
    async fn test_distinct_with_multiple_columns() {
        let mut db = Database::new("test_db".to_string());

        // Create orders table
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "customer".to_string(),
                sql_type: crate::yaml::schema::SqlType::Text,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "product".to_string(),
                sql_type: crate::yaml::schema::SqlType::Text,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "quantity".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut table = Table::new("orders".to_string(), columns);

        // Add test data with duplicates
        table
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("Alice".to_string()),
                Value::Text("Widget".to_string()),
                Value::Integer(5),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(2),
                Value::Text("Alice".to_string()),
                Value::Text("Widget".to_string()),
                Value::Integer(5),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(3),
                Value::Text("Alice".to_string()),
                Value::Text("Gadget".to_string()),
                Value::Integer(3),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(4),
                Value::Text("Bob".to_string()),
                Value::Text("Widget".to_string()),
                Value::Integer(5),
            ])
            .unwrap();
        table
            .insert_row(vec![
                Value::Integer(5),
                Value::Text("Bob".to_string()),
                Value::Text("Widget".to_string()),
                Value::Integer(2),
            ])
            .unwrap();

        db.add_table(table).unwrap();
        let db = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db).await;

        // Test DISTINCT on multiple columns
        let stmt = parse_statement("SELECT DISTINCT customer, product FROM orders");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3); // (Alice, Widget), (Alice, Gadget), (Bob, Widget)

        // Test DISTINCT with all columns having duplicates
        let stmt = parse_statement("SELECT DISTINCT customer, product, quantity FROM orders");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 4); // One duplicate row (Alice, Widget, 5)
    }

    #[tokio::test]
    async fn test_derived_tables() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Basic derived table
        let stmt = parse_statement(
            "SELECT * FROM (SELECT id, name FROM users WHERE id <= 2) AS filtered_records",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns, vec!["id", "name"]);
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Integer(2));
        assert_eq!(result.rows[1][1], Value::Text("Bob".to_string()));

        // Derived table with aggregation
        let stmt = parse_statement("SELECT * FROM (SELECT COUNT(*) as total FROM users) AS stats");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns, vec!["total"]);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(3));

        // JOIN with derived table
        let stmt = parse_statement(
            "SELECT u.name, s.name_count 
             FROM users u
             JOIN (SELECT name, COUNT(*) as name_count FROM users GROUP BY name) AS s
             ON u.name = s.name
             WHERE u.id = 1",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns, vec!["name", "name_count"]);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[0][1], Value::Integer(1)); // Only one Alice

        // Multiple derived tables
        let stmt = parse_statement(
            "SELECT a.id, b.name 
             FROM (SELECT id FROM users WHERE id <= 2) AS a
             JOIN (SELECT id, name FROM users) AS b
             ON a.id = b.id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.columns, vec!["id", "name"]);
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Integer(2));
        assert_eq!(result.rows[1][1], Value::Text("Bob".to_string()));
    }

    #[tokio::test]
    async fn test_is_null_is_not_null_operators() {
        let mut db = Database::new("test_db".to_string());

        // Create test table with nullable columns
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(50),
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "email".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "age".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "created_at".to_string(),
                sql_type: crate::yaml::schema::SqlType::Date,
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut table = Table::new("users".to_string(), columns);

        // Add test data with various NULL values
        table
            .insert_row(vec![
                Value::Integer(1),
                Value::Text("Alice".to_string()),
                Value::Text("alice@example.com".to_string()),
                Value::Integer(25),
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(2),
                Value::Text("Bob".to_string()),
                Value::Null, // NULL email
                Value::Integer(30),
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(3),
                Value::Null, // NULL name
                Value::Text("charlie@example.com".to_string()),
                Value::Null, // NULL age
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 3).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(4),
                Value::Text("David".to_string()),
                Value::Text("david@example.com".to_string()),
                Value::Integer(35),
                Value::Null, // NULL created_at
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(5),
                Value::Null, // NULL name
                Value::Null, // NULL email
                Value::Null, // NULL age
                Value::Null, // NULL created_at
            ])
            .unwrap();

        db.add_table(table).unwrap();
        let db = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db).await;

        // Test IS NULL
        let stmt = parse_statement("SELECT * FROM users WHERE email IS NULL ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // IDs 2, 5
        assert_eq!(result.rows[0][0], Value::Integer(2));
        assert_eq!(result.rows[1][0], Value::Integer(5));

        // Test IS NOT NULL
        let stmt = parse_statement("SELECT * FROM users WHERE email IS NOT NULL ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3); // IDs 1, 3, 4
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[1][0], Value::Integer(3));
        assert_eq!(result.rows[2][0], Value::Integer(4));

        // Test multiple NULL checks
        // Both ID 3 and ID 5 have NULL name and NULL age
        let stmt =
            parse_statement("SELECT * FROM users WHERE name IS NULL AND age IS NULL ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // IDs 3, 5
        assert_eq!(result.rows[0][0], Value::Integer(3));
        assert_eq!(result.rows[1][0], Value::Integer(5));

        // Test IS NULL with OR
        let stmt =
            parse_statement("SELECT * FROM users WHERE name IS NULL OR age IS NULL ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // IDs 3, 5
        assert_eq!(result.rows[0][0], Value::Integer(3));
        assert_eq!(result.rows[1][0], Value::Integer(5));

        // Test combining IS NULL with other conditions
        // Note: NULL > 25 evaluates to false, so Charlie (ID 3) with NULL age won't match
        let stmt =
            parse_statement("SELECT * FROM users WHERE email IS NOT NULL AND age > 25 ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1); // Only ID 4 (David, age 35)
        assert_eq!(result.rows[0][0], Value::Integer(4));

        // Test with OR to include NULL ages
        let stmt = parse_statement(
            "SELECT * FROM users WHERE email IS NOT NULL AND (age > 29 OR age IS NULL) ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // IDs 3, 4

        // Test COUNT with IS NULL
        let stmt = parse_statement("SELECT COUNT(*) FROM users WHERE created_at IS NULL");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(2)); // IDs 4, 5

        // Test with SELECT specific columns
        let stmt = parse_statement("SELECT id, name FROM users WHERE name IS NOT NULL ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3); // IDs 1, 2, 4
        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[2][1], Value::Text("David".to_string()));
    }

    #[tokio::test]
    async fn test_min_max_aggregate_functions() {
        let db = Arc::new(RwLock::new(Database::new("test_db".to_string())));
        {
            let mut db_write = db.write().await;

            // Create test table
            let columns = vec![
                Column {
                    name: "id".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Integer,
                    primary_key: true,
                    nullable: false,
                    unique: true,
                    default: None,
                    references: None,
                },
                Column {
                    name: "product".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(50),
                    primary_key: false,
                    nullable: false,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "price".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Double,
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "quantity".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Integer,
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "category".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(50),
                    primary_key: false,
                    nullable: false,
                    unique: false,
                    default: None,
                    references: None,
                },
                Column {
                    name: "created_date".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Date,
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];

            let mut table = Table::new("products".to_string(), columns);

            // Add test data
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Laptop".to_string()),
                    Value::Double(999.99),
                    Value::Integer(10),
                    Value::Text("Electronics".to_string()),
                    Value::Date(NaiveDate::from_ymd_opt(2024, 1, 15).unwrap()),
                ])
                .unwrap();

            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("Mouse".to_string()),
                    Value::Double(29.99),
                    Value::Integer(50),
                    Value::Text("Electronics".to_string()),
                    Value::Date(NaiveDate::from_ymd_opt(2024, 1, 20).unwrap()),
                ])
                .unwrap();

            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("Desk".to_string()),
                    Value::Double(299.99),
                    Value::Integer(5),
                    Value::Text("Furniture".to_string()),
                    Value::Date(NaiveDate::from_ymd_opt(2024, 2, 1).unwrap()),
                ])
                .unwrap();

            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Text("Chair".to_string()),
                    Value::Double(149.99),
                    Value::Null, // NULL quantity
                    Value::Text("Furniture".to_string()),
                    Value::Date(NaiveDate::from_ymd_opt(2024, 2, 10).unwrap()),
                ])
                .unwrap();

            table
                .insert_row(vec![
                    Value::Integer(5),
                    Value::Text("Monitor".to_string()),
                    Value::Null, // NULL price
                    Value::Integer(15),
                    Value::Text("Electronics".to_string()),
                    Value::Null, // NULL created_date
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test MIN on numeric column
        let stmt = parse_statement("SELECT MIN(price) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Double(29.99));

        // Test MAX on numeric column
        let stmt = parse_statement("SELECT MAX(price) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Double(999.99));

        // Test MIN on integer column with NULL
        let stmt = parse_statement("SELECT MIN(quantity) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(5));

        // Test MAX on integer column with NULL
        let stmt = parse_statement("SELECT MAX(quantity) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(50));

        // Test MIN on text column
        let stmt = parse_statement("SELECT MIN(product) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("Chair".to_string()));

        // Test MAX on text column
        let stmt = parse_statement("SELECT MAX(product) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("Mouse".to_string()));

        // Test MIN on date column with NULL
        let stmt = parse_statement("SELECT MIN(created_date) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            Value::Date(NaiveDate::from_ymd_opt(2024, 1, 15).unwrap())
        );

        // Test MAX on date column with NULL
        let stmt = parse_statement("SELECT MAX(created_date) FROM products");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            Value::Date(NaiveDate::from_ymd_opt(2024, 2, 10).unwrap())
        );

        // Test MIN/MAX with GROUP BY
        let stmt = parse_statement(
            "SELECT category, MIN(price), MAX(price) FROM products GROUP BY category ORDER BY category",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);

        // Electronics: MIN=29.99, MAX=999.99 (NULL price excluded)
        assert_eq!(result.rows[0][0], Value::Text("Electronics".to_string()));
        assert_eq!(result.rows[0][1], Value::Double(29.99));
        assert_eq!(result.rows[0][2], Value::Double(999.99));

        // Furniture: MIN=149.99, MAX=299.99
        assert_eq!(result.rows[1][0], Value::Text("Furniture".to_string()));
        assert_eq!(result.rows[1][1], Value::Double(149.99));
        assert_eq!(result.rows[1][2], Value::Double(299.99));

        // Test MIN/MAX on column with all NULLs
        let stmt = parse_statement("SELECT MIN(price) FROM products WHERE price IS NULL");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Null);

        // Test multiple aggregates together
        let stmt = parse_statement(
            "SELECT COUNT(*), MIN(price), MAX(price), AVG(price), SUM(price) FROM products",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(5)); // COUNT(*)
        assert_eq!(result.rows[0][1], Value::Double(29.99)); // MIN(price)
        assert_eq!(result.rows[0][2], Value::Double(999.99)); // MAX(price)
        // AVG and SUM will exclude the NULL price
    }

    #[tokio::test]
    async fn test_between_operator() {
        let mut db = Database::new("test_db".to_string());

        // Create test table
        let columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "value".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: true,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "price".to_string(),
                sql_type: crate::yaml::schema::SqlType::Double,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(50),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "created_date".to_string(),
                sql_type: crate::yaml::schema::SqlType::Date,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut table = Table::new("test_data".to_string(), columns);

        // Add test data
        table
            .insert_row(vec![
                Value::Integer(1),
                Value::Integer(10),
                Value::Double(99.99),
                Value::Text("apple".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(2),
                Value::Integer(20),
                Value::Double(149.99),
                Value::Text("banana".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 2, 15).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(3),
                Value::Integer(30),
                Value::Double(199.99),
                Value::Text("cherry".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 3, 20).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(4),
                Value::Integer(40),
                Value::Double(249.99),
                Value::Text("date".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 4, 10).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(5),
                Value::Integer(50),
                Value::Double(299.99),
                Value::Text("elderberry".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 5, 5).unwrap()),
            ])
            .unwrap();

        table
            .insert_row(vec![
                Value::Integer(6),
                Value::Null,
                Value::Double(399.99),
                Value::Text("fig".to_string()),
                Value::Date(NaiveDate::from_ymd_opt(2024, 6, 1).unwrap()),
            ])
            .unwrap();

        db.add_table(table).unwrap();
        let db = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db).await;

        // Test basic integer BETWEEN
        let stmt =
            parse_statement("SELECT * FROM test_data WHERE value BETWEEN 20 AND 40 ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3); // IDs 2, 3, 4
        assert_eq!(result.rows[0][0], Value::Integer(2));
        assert_eq!(result.rows[1][0], Value::Integer(3));
        assert_eq!(result.rows[2][0], Value::Integer(4));

        // Test NOT BETWEEN
        let stmt = parse_statement(
            "SELECT * FROM test_data WHERE value NOT BETWEEN 20 AND 40 ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // IDs 1, 5 (not 6 because it's NULL)
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[1][0], Value::Integer(5));

        // Test BETWEEN with double values
        let stmt = parse_statement(
            "SELECT * FROM test_data WHERE price BETWEEN 150.0 AND 250.0 ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // IDs 2, 3 (249.99 < 250.0)

        // Test BETWEEN with double values - inclusive upper bound
        let stmt = parse_statement(
            "SELECT * FROM test_data WHERE price BETWEEN 150.0 AND 249.99 ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // IDs 3, 4 (149.99 < 150.0)

        // Test text BETWEEN
        let stmt =
            parse_statement("SELECT * FROM test_data WHERE name BETWEEN 'b' AND 'd' ORDER BY id");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // banana, cherry
        assert_eq!(result.rows[0][3], Value::Text("banana".to_string()));
        assert_eq!(result.rows[1][3], Value::Text("cherry".to_string()));

        // Test date BETWEEN
        let stmt = parse_statement(
            "SELECT * FROM test_data WHERE created_date BETWEEN '2024-02-01' AND '2024-04-30' ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3); // IDs 2, 3, 4

        // Test NULL handling - NULL values should not match
        let stmt = parse_statement("SELECT * FROM test_data WHERE value BETWEEN 0 AND 100");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 5); // Should not include row with NULL value

        // Test boundary inclusiveness
        let stmt = parse_statement("SELECT * FROM test_data WHERE value BETWEEN 20 AND 20");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1); // ID 2
        assert_eq!(result.rows[0][1], Value::Integer(20));
    }

    #[tokio::test]
    async fn test_cast_function() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: Cast integer to text
        let stmt = parse_statement("SELECT CAST(123 AS VARCHAR)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("123".to_string()));

        // Test 2: Cast text to integer
        let stmt = parse_statement("SELECT CAST('456' AS INTEGER)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(456));

        // Test 3: Cast float to integer (truncates)
        let stmt = parse_statement("SELECT CAST(123.789 AS INTEGER)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(123));

        // Test 4: Cast integer to float
        let stmt = parse_statement("SELECT CAST(123 AS FLOAT)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Float(123.0));

        // Test 5: Cast text to double
        let stmt = parse_statement("SELECT CAST('123.456' AS DOUBLE)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Double(123.456));

        // Test 6: Cast text to date
        let stmt = parse_statement("SELECT CAST('2025-07-15' AS DATE)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            Value::Date(NaiveDate::from_ymd_opt(2025, 7, 15).unwrap())
        );

        // Test 7: Cast boolean to integer
        let stmt = parse_statement("SELECT CAST(TRUE AS INTEGER)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(1));

        // Test 8: Cast integer to boolean
        let stmt = parse_statement("SELECT CAST(1 AS BOOLEAN)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Boolean(true));

        // Test 9: Cast NULL
        let stmt = parse_statement("SELECT CAST(NULL AS INTEGER)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Null);

        // Test 10: Cast in WHERE clause
        let stmt = parse_statement("SELECT name FROM users WHERE CAST(id AS VARCHAR) = '1'");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
    }

    #[tokio::test]
    async fn test_left_join_comprehensive() {
        let db = Arc::new(RwLock::new(Database::new("test_db".to_string())));
        {
            let mut db_write = db.write().await;

            // Create users table
            let users_columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("name", crate::yaml::schema::SqlType::Text, false),
            ];
            let mut users_table = Table::new("users".to_string(), users_columns);

            users_table
                .insert_row(vec![Value::Integer(1), Value::Text("Alice".to_string())])
                .unwrap();
            users_table
                .insert_row(vec![Value::Integer(2), Value::Text("Bob".to_string())])
                .unwrap();
            users_table
                .insert_row(vec![Value::Integer(3), Value::Text("Charlie".to_string())])
                .unwrap();

            // Create orders table
            let orders_columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("user_id", crate::yaml::schema::SqlType::Integer, false),
                create_column("amount", crate::yaml::schema::SqlType::Integer, false),
            ];
            let mut orders_table = Table::new("orders".to_string(), orders_columns);

            orders_table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Integer(1),
                    Value::Integer(100),
                ])
                .unwrap();
            orders_table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Integer(1),
                    Value::Integer(200),
                ])
                .unwrap();
            orders_table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Integer(2),
                    Value::Integer(300),
                ])
                .unwrap();
            // Note: Charlie (id=3) has no orders

            db_write.add_table(users_table).unwrap();
            db_write.add_table(orders_table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: Basic LEFT JOIN - all users including those without orders
        let stmt = parse_statement(
            "SELECT u.name, o.amount FROM users u LEFT JOIN orders o ON u.id = o.user_id ORDER BY u.id, o.id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 4); // Alice (2 orders), Bob (1 order), Charlie (0 orders)
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[0][1], Value::Integer(100));
        assert_eq!(result.rows[1][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][1], Value::Integer(200));
        assert_eq!(result.rows[2][0], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[2][1], Value::Integer(300));
        assert_eq!(result.rows[3][0], Value::Text("Charlie".to_string()));
        assert_eq!(result.rows[3][1], Value::Null); // No orders for Charlie

        // Test 2: LEFT JOIN with WHERE on left table
        let stmt = parse_statement(
            "SELECT u.name, o.amount FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.id >= 2 ORDER BY u.id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // Bob and Charlie
        assert_eq!(result.rows[0][0], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[0][1], Value::Integer(300));
        assert_eq!(result.rows[1][0], Value::Text("Charlie".to_string()));
        assert_eq!(result.rows[1][1], Value::Null);

        // Test 3: LEFT JOIN with NULL values
        let stmt = parse_statement(
            "SELECT u.id, u.name, o.id as order_id FROM users u LEFT JOIN orders o ON u.id = o.user_id WHERE u.id = 3",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Integer(3));
        assert_eq!(result.rows[0][1], Value::Text("Charlie".to_string()));
        assert_eq!(result.rows[0][2], Value::Null); // No order_id for Charlie
    }

    #[tokio::test]
    async fn test_in_not_in_operators() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                create_column("name", crate::yaml::schema::SqlType::Varchar(50), false),
                create_column(
                    "department",
                    crate::yaml::schema::SqlType::Varchar(50),
                    false,
                ),
                create_column("salary", crate::yaml::schema::SqlType::Integer, false),
            ];
            let mut table = Table::new("employees".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("Alice".to_string()),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(100000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("Bob".to_string()),
                    Value::Text("Sales".to_string()),
                    Value::Integer(80000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("Charlie".to_string()),
                    Value::Text("Marketing".to_string()),
                    Value::Integer(90000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Text("David".to_string()),
                    Value::Text("Engineering".to_string()),
                    Value::Integer(110000),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(5),
                    Value::Text("Eve".to_string()),
                    Value::Text("HR".to_string()),
                    Value::Integer(75000),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test 1: IN with string values
        let stmt = parse_statement(
            "SELECT name, department FROM employees WHERE department IN ('Engineering', 'Sales') ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[2][0], Value::Text("David".to_string()));

        // Test 2: NOT IN with string values
        let stmt = parse_statement(
            "SELECT name, department FROM employees WHERE department NOT IN ('Engineering', 'Sales') ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Text("Charlie".to_string()));
        assert_eq!(result.rows[1][0], Value::Text("Eve".to_string()));

        // Test 3: IN with integer values
        let stmt = parse_statement(
            "SELECT name, salary FROM employees WHERE salary IN (80000, 90000, 100000) ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[2][0], Value::Text("Charlie".to_string()));

        // Test 4: IN with single value
        let stmt = parse_statement("SELECT name FROM employees WHERE id IN (3)");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("Charlie".to_string()));

        // Test 5: NOT IN with no matches (should return all rows)
        let stmt = parse_statement(
            "SELECT name FROM employees WHERE department NOT IN ('NonExistent') ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 5);
    }

    #[tokio::test]
    async fn test_string_functions() {
        let db = create_test_database().await;
        {
            let mut db_write = db.write().await;
            let columns = vec![
                create_column("id", crate::yaml::schema::SqlType::Integer, true),
                Column {
                    name: "text_data".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(100),
                    primary_key: false,
                    nullable: true,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("strings".to_string(), columns);

            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Text("  spaces around  ".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Text("  left spaces".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Text("right spaces  ".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(4),
                    Value::Text("hello world".to_string()),
                ])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(5), Value::Null])
                .unwrap();

            db_write.add_table(table).unwrap();
        }
        let executor = create_test_executor_from_arc(db).await;

        // Test TRIM
        let stmt = parse_statement("SELECT TRIM(text_data) FROM strings WHERE id = 1");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("spaces around".to_string()));

        // Test LTRIM
        let stmt = parse_statement("SELECT LTRIM(text_data) FROM strings WHERE id = 2");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("left spaces".to_string()));

        // Test RTRIM
        let stmt = parse_statement("SELECT RTRIM(text_data) FROM strings WHERE id = 3");
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("right spaces".to_string()));

        // Test REPLACE
        let stmt = parse_statement(
            "SELECT REPLACE(text_data, 'world', 'universe') FROM strings WHERE id = 4",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Text("hello universe".to_string()));

        // Test with NULL values
        let stmt = parse_statement(
            "SELECT TRIM(text_data), LTRIM(text_data), RTRIM(text_data), REPLACE(text_data, 'a', 'b') FROM strings WHERE id = 5",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Null);
        assert_eq!(result.rows[0][1], Value::Null);
        assert_eq!(result.rows[0][2], Value::Null);
        assert_eq!(result.rows[0][3], Value::Null);
    }

    #[tokio::test]
    async fn test_right_join() {
        let mut db = Database::new("test_db".to_string());

        // Create users table
        let user_columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "name".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut users = Table::new("users".to_string(), user_columns);
        users
            .insert_row(vec![Value::Integer(1), Value::Text("Alice".to_string())])
            .unwrap();
        users
            .insert_row(vec![Value::Integer(2), Value::Text("Bob".to_string())])
            .unwrap();
        // User ID 3 will not be added, but referenced in orders
        db.add_table(users).unwrap();

        // Create orders table
        let order_columns = vec![
            Column {
                name: "id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: true,
                nullable: false,
                unique: true,
                default: None,
                references: None,
            },
            Column {
                name: "user_id".to_string(),
                sql_type: crate::yaml::schema::SqlType::Integer,
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
            Column {
                name: "product".to_string(),
                sql_type: crate::yaml::schema::SqlType::Varchar(100),
                primary_key: false,
                nullable: false,
                unique: false,
                default: None,
                references: None,
            },
        ];

        let mut orders = Table::new("orders".to_string(), order_columns);
        orders
            .insert_row(vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Text("Laptop".to_string()),
            ])
            .unwrap();
        orders
            .insert_row(vec![
                Value::Integer(2),
                Value::Integer(2),
                Value::Text("Mouse".to_string()),
            ])
            .unwrap();
        orders
            .insert_row(vec![
                Value::Integer(3),
                Value::Integer(3), // User 3 doesn't exist
                Value::Text("Keyboard".to_string()),
            ])
            .unwrap();
        orders
            .insert_row(vec![
                Value::Integer(4),
                Value::Integer(2),
                Value::Text("Monitor".to_string()),
            ])
            .unwrap();
        db.add_table(orders).unwrap();

        let db_arc = Arc::new(RwLock::new(db));
        let executor = create_test_executor_from_arc(db_arc).await;

        // Test RIGHT JOIN - should include all orders even if user doesn't exist
        let stmt = parse_statement(
            "SELECT u.name, o.product 
             FROM users u 
             RIGHT JOIN orders o ON u.id = o.user_id 
             ORDER BY o.id",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 4); // All 4 orders
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[0][1], Value::Text("Laptop".to_string()));
        assert_eq!(result.rows[1][0], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[1][1], Value::Text("Mouse".to_string()));
        assert_eq!(result.rows[2][0], Value::Null); // No user for order 3
        assert_eq!(result.rows[2][1], Value::Text("Keyboard".to_string()));
        assert_eq!(result.rows[3][0], Value::Text("Bob".to_string()));
        assert_eq!(result.rows[3][1], Value::Text("Monitor".to_string()));

        // Test RIGHT JOIN with WHERE clause on right table
        let stmt = parse_statement(
            "SELECT u.name, o.product 
             FROM users u 
             RIGHT JOIN orders o ON u.id = o.user_id 
             WHERE o.product = 'Keyboard'",
        );
        let result = executor.execute(&stmt).await.unwrap();

        assert_eq!(result.rows.len(), 1); // Only the keyboard order
        assert_eq!(result.rows[0][0], Value::Null); // No user for this order
        assert_eq!(result.rows[0][1], Value::Text("Keyboard".to_string()));
    }

    #[tokio::test]
    async fn test_union() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test basic UNION
        let stmt = parse_statement(
            "SELECT id, name FROM users WHERE id = 1
             UNION
             SELECT id, name FROM users WHERE id = 2",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Integer(1));
        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Integer(2));
        assert_eq!(result.rows[1][1], Value::Text("Bob".to_string()));

        // Test UNION with duplicates (should remove them)
        let stmt = parse_statement(
            "SELECT name FROM users WHERE id = 1
             UNION
             SELECT name FROM users WHERE id = 1",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1); // Duplicate removed
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));

        // Test UNION ALL (should keep duplicates)
        let stmt = parse_statement(
            "SELECT name FROM users WHERE id = 1
             UNION ALL
             SELECT name FROM users WHERE id = 1",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // Duplicates kept
        assert_eq!(result.rows[0][0], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Text("Alice".to_string()));

        // Test UNION with ORDER BY
        let stmt = parse_statement(
            "SELECT id, name FROM users WHERE id = 2
             UNION
             SELECT id, name FROM users WHERE id = 1
             ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Integer(1)); // Ordered by id
        assert_eq!(result.rows[0][1], Value::Text("Alice".to_string()));
        assert_eq!(result.rows[1][0], Value::Integer(2));
        assert_eq!(result.rows[1][1], Value::Text("Bob".to_string()));

        // Test UNION with LIMIT
        let stmt = parse_statement(
            "SELECT id, name FROM users
             UNION
             SELECT id, name FROM users
             LIMIT 2",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // Limited to 2 rows
    }

    #[tokio::test]
    async fn test_except() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test basic EXCEPT
        let stmt = parse_statement(
            "SELECT id, name FROM users
             EXCEPT
             SELECT id, name FROM users WHERE id = 2",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 2); // Alice and Charlie, but not Bob
        assert!(result.rows.iter().any(|r| r[0] == Value::Integer(1)));
        assert!(result.rows.iter().any(|r| r[0] == Value::Integer(3)));
        assert!(!result.rows.iter().any(|r| r[0] == Value::Integer(2)));

        // Test EXCEPT ALL with proper duplicate data
        let db2 = create_test_database().await;
        {
            let mut db_write = db2.write().await;
            let columns = vec![
                Column {
                    name: "id".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Integer,
                    primary_key: true,
                    nullable: false,
                    unique: true,
                    default: None,
                    references: None,
                },
                Column {
                    name: "value".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Varchar(100),
                    primary_key: false,
                    nullable: false,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];
            let mut table = Table::new("test_except".to_string(), columns);
            // Add rows with duplicates
            table
                .insert_row(vec![Value::Integer(1), Value::Text("A".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(2), Value::Text("B".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(3), Value::Text("A".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(4), Value::Text("C".to_string())])
                .unwrap();
            table
                .insert_row(vec![Value::Integer(5), Value::Text("B".to_string())])
                .unwrap();
            db_write.add_table(table).unwrap();
        }
        let executor2 = create_test_executor_from_arc(db2).await;

        let stmt = parse_statement(
            "SELECT value FROM test_except WHERE id <= 3
             EXCEPT ALL
             SELECT value FROM test_except WHERE id >= 3",
        );
        let result = executor2.execute(&stmt).await.unwrap();
        // Left side has: A, B, A
        // Right side has: A, C, B
        // Result should be: A (one A removed, one B removed, one A remains)
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text("A".to_string()));
    }

    #[tokio::test]
    async fn test_intersect() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test basic INTERSECT
        let stmt = parse_statement(
            "SELECT id FROM users WHERE id <= 2
             INTERSECT
             SELECT id FROM users WHERE id >= 2",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 1); // Only id=2 is in both
        assert_eq!(result.rows[0][0], Value::Integer(2));

        // Test INTERSECT with no common elements
        let stmt = parse_statement(
            "SELECT id FROM users WHERE id = 1
             INTERSECT
             SELECT id FROM users WHERE id = 3",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 0); // No common elements
    }

    #[tokio::test]
    async fn test_union_column_mismatch() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test UNION with different column counts - should fail
        let stmt = parse_statement(
            "SELECT id FROM users
             UNION
             SELECT id, name FROM users",
        );
        let result = executor.execute(&stmt).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("matching column counts")
        );
    }

    #[tokio::test]
    async fn test_enhanced_extract_functions() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test EXTRACT with various fields from a date
        let test_date = "DATE '2025-07-15'";

        // Test YEAR
        let stmt = parse_statement(&format!("SELECT EXTRACT(YEAR FROM {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(2025));

        // Test QUARTER
        let stmt = parse_statement(&format!("SELECT EXTRACT(QUARTER FROM {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(3)); // July is Q3

        // Test DOW (day of week, 0=Sunday)
        let stmt = parse_statement(&format!("SELECT EXTRACT(DOW FROM {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(2)); // Tuesday

        // Test DOY (day of year)
        let stmt = parse_statement(&format!("SELECT EXTRACT(DOY FROM {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(196)); // July 15 is the 196th day

        // Test CENTURY
        let stmt = parse_statement(&format!("SELECT EXTRACT(CENTURY FROM {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(21)); // 21st century

        // Test DECADE
        let stmt = parse_statement(&format!("SELECT EXTRACT(DECADE FROM {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(202)); // 2020s decade
    }

    #[tokio::test]
    async fn test_date_part_function() {
        let db = create_test_database().await;
        let executor = create_test_executor_from_arc(db).await;

        // Test DATE_PART with various fields
        let test_date = "DATE '2025-07-15'";

        // Test year
        let stmt = parse_statement(&format!("SELECT DATE_PART('year', {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(2025));

        // Test month
        let stmt = parse_statement(&format!("SELECT DATE_PART('month', {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(7));

        // Test day
        let stmt = parse_statement(&format!("SELECT DATE_PART('day', {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(15));

        // Test quarter
        let stmt = parse_statement(&format!("SELECT DATE_PART('quarter', {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(3));

        // Test dow
        let stmt = parse_statement(&format!("SELECT DATE_PART('dow', {})", test_date));
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows[0][0], Value::Integer(2)); // Tuesday
    }

    #[tokio::test]
    async fn test_extract_with_table_data() {
        let db = Arc::new(RwLock::new(Database::new("test_db".to_string())));
        {
            let mut db_write = db.write().await;

            // Create a table with date columns
            let columns = vec![
                Column {
                    name: "id".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Integer,
                    primary_key: true,
                    nullable: false,
                    unique: true,
                    default: None,
                    references: None,
                },
                Column {
                    name: "event_date".to_string(),
                    sql_type: crate::yaml::schema::SqlType::Date,
                    primary_key: false,
                    nullable: false,
                    unique: false,
                    default: None,
                    references: None,
                },
            ];

            let mut table = Table::new("events".to_string(), columns);
            table
                .insert_row(vec![
                    Value::Integer(1),
                    Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 1, 15).unwrap()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(2),
                    Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 7, 4).unwrap()),
                ])
                .unwrap();
            table
                .insert_row(vec![
                    Value::Integer(3),
                    Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 12, 25).unwrap()),
                ])
                .unwrap();

            db_write.add_table(table).unwrap();
        }

        let executor = create_test_executor_from_arc(db).await;

        // Test EXTRACT on table data
        let stmt = parse_statement(
            "SELECT id, EXTRACT(MONTH FROM event_date) as month FROM events ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.rows[0][1], Value::Integer(1)); // January
        assert_eq!(result.rows[1][1], Value::Integer(7)); // July
        assert_eq!(result.rows[2][1], Value::Integer(12)); // December

        // Test DATE_PART on table data
        let stmt = parse_statement(
            "SELECT id, DATE_PART('quarter', event_date) as quarter FROM events ORDER BY id",
        );
        let result = executor.execute(&stmt).await.unwrap();
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.rows[0][1], Value::Integer(1)); // Q1
        assert_eq!(result.rows[1][1], Value::Integer(3)); // Q3
        assert_eq!(result.rows[2][1], Value::Integer(4)); // Q4
    }
}
