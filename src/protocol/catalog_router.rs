use crate::database::Value;
use crate::sql::executor::QueryResult;
use crate::YamlBaseError;
use sqlparser::ast::{Expr, OrderByExpr, Select, SelectItem, SetExpr, Statement, TableFactor};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use super::postgres_catalog::PostgresCatalog;
use super::postgres_information_schema::PostgresInformationSchema;

/// Represents a schema in the catalog system
#[derive(Debug, Clone, PartialEq)]
pub enum CatalogSchema {
    PgCatalog,
    InformationSchema,
    Public,
    User(String),
}

impl CatalogSchema {
    fn from_name(name: &str) -> Self {
        match name.to_lowercase().as_str() {
            "pg_catalog" => CatalogSchema::PgCatalog,
            "information_schema" => CatalogSchema::InformationSchema,
            "public" => CatalogSchema::Public,
            other => CatalogSchema::User(other.to_string()),
        }
    }
}

/// Routes catalog queries to appropriate handlers
pub struct CatalogRouter {
    pg_catalog: PostgresCatalog,
    information_schema: PostgresInformationSchema,
}

impl CatalogRouter {
    pub fn new(pg_catalog: PostgresCatalog, information_schema: PostgresInformationSchema) -> Self {
        Self {
            pg_catalog,
            information_schema,
        }
    }

    /// Check if a query is a catalog query and route it appropriately
    pub fn route_query(&self, query: &str) -> crate::Result<Option<QueryResult>> {
        // Parse the SQL to extract schema and table information
        let dialect = PostgreSqlDialect {};
        let statements = Parser::parse_sql(&dialect, query)
            .map_err(YamlBaseError::SqlParse)?;

        if statements.is_empty() {
            return Ok(None);
        }

        // We only handle SELECT statements for catalog queries
        let statement = &statements[0];
        if let Statement::Query(query) = statement {
            if let SetExpr::Select(select) = &*query.body {
                let order_by_exprs = query.order_by.iter()
                    .flat_map(|ob| ob.exprs.iter())
                    .cloned()
                    .collect::<Vec<_>>();
                return self.handle_select(select, query.limit.as_ref(), &order_by_exprs);
            }
        }

        Ok(None)
    }

    fn handle_select(&self, select: &Select, limit: Option<&Expr>, order_by: &[OrderByExpr]) -> crate::Result<Option<QueryResult>> {
        // Extract table information from FROM clause
        for table_with_joins in &select.from {
            if let Some((schema, table)) = Self::extract_schema_table(&table_with_joins.relation) {
                // Check if this is a catalog schema
                match schema {
                    CatalogSchema::PgCatalog => {
                        return self.handle_pg_catalog_query(
                            &table,
                            &select.projection,
                            select.selection.as_ref(),
                            limit,
                            order_by
                        );
                    }
                    CatalogSchema::InformationSchema => {
                        return self.handle_information_schema_query(
                            &table,
                            &select.projection,
                            select.selection.as_ref(),
                            limit,
                            order_by
                        );
                    }
                    _ => {
                        // Not a catalog query
                        return Ok(None);
                    }
                }
            }
        }

        Ok(None)
    }

    fn extract_schema_table(table_factor: &TableFactor) -> Option<(CatalogSchema, String)> {
        match table_factor {
            TableFactor::Table { name, .. } => {
                let parts: Vec<&str> = name.0.iter().map(|ident| ident.value.as_str()).collect();
                
                match parts.len() {
                    1 => {
                        // Just table name - check if it's a known catalog table
                        let table_lower = parts[0].to_lowercase();
                        if table_lower.starts_with("pg_") {
                            Some((CatalogSchema::PgCatalog, parts[0].to_string()))
                        } else {
                            None
                        }
                    }
                    2 => {
                        // schema.table format
                        Some((CatalogSchema::from_name(parts[0]), parts[1].to_string()))
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn handle_pg_catalog_query(
        &self,
        table: &str,
        projection: &[SelectItem],
        where_clause: Option<&Expr>,
        limit: Option<&Expr>,
        order_by: &[OrderByExpr],
    ) -> crate::Result<Option<QueryResult>> {
        let table_lower = table.to_lowercase();
        
        // Get the base result from the catalog
        let mut result = match table_lower.as_str() {
            "pg_type" => self.pg_catalog.query_pg_type(None),
            "pg_class" => self.pg_catalog.query_pg_class(None),
            "pg_attribute" => self.pg_catalog.query_pg_attribute(None),
            "pg_namespace" => self.pg_catalog.query_pg_namespace(),
            "pg_database" => self.pg_catalog.query_pg_database(),
            "pg_proc" => self.pg_catalog.query_pg_proc(),
            "pg_index" => self.pg_catalog.query_pg_index(),
            "pg_constraint" => self.pg_catalog.query_pg_constraint(),
            "pg_settings" => self.pg_catalog.query_pg_settings(),
            "pg_description" => self.pg_catalog.query_pg_description(),
            "pg_roles" | "pg_user" => self.pg_catalog.query_pg_roles(),
            "pg_am" => self.pg_catalog.query_pg_am(),
            "pg_operator" => self.pg_catalog.query_pg_operator(),
            "pg_cast" => self.pg_catalog.query_pg_cast(),
            "pg_enum" => self.pg_catalog.query_pg_enum(),
            "pg_range" => self.pg_catalog.query_pg_range(),
            "pg_trigger" => self.pg_catalog.query_pg_trigger(),
            "pg_depend" => self.pg_catalog.query_pg_depend(),
            "pg_aggregate" => self.pg_catalog.query_pg_aggregate(),
            "pg_sequence" => self.pg_catalog.query_pg_sequence(),
            "pg_stat_user_tables" => self.pg_catalog.query_pg_stat_user_tables(),
            "pg_tables" => self.pg_catalog.query_pg_tables(),
            "pg_statio_user_tables" => self.pg_catalog.query_pg_statio_user_tables(),
            _ => return Ok(None),
        };

        // Apply WHERE clause filtering
        if let Some(where_expr) = where_clause {
            result = self.apply_where_clause(result, where_expr)?;
        }

        // Apply projection (column selection)
        result = self.apply_projection(result, projection)?;

        // Apply ORDER BY
        if !order_by.is_empty() {
            result = self.apply_order_by(result, order_by)?;
        }

        // Apply LIMIT
        if let Some(limit_expr) = limit {
            result = self.apply_limit(result, limit_expr)?;
        }

        Ok(Some(result))
    }

    fn handle_information_schema_query(
        &self,
        table: &str,
        projection: &[SelectItem],
        where_clause: Option<&Expr>,
        limit: Option<&Expr>,
        order_by: &[OrderByExpr],
    ) -> crate::Result<Option<QueryResult>> {
        let table_lower = table.to_lowercase();
        
        // Get the base result from the information schema
        let mut result = match table_lower.as_str() {
            "tables" => self.information_schema.query_tables(None),
            "columns" => self.information_schema.query_columns(None),
            "schemata" => self.information_schema.query_schemata(None),
            "table_constraints" => self.information_schema.query_table_constraints(),
            "key_column_usage" => self.information_schema.query_key_column_usage(),
            "referential_constraints" => self.information_schema.query_referential_constraints(),
            "check_constraints" => self.information_schema.query_check_constraints(),
            "routines" => self.information_schema.query_routines(),
            "parameters" => self.information_schema.query_parameters(),
            "views" => self.information_schema.query_views(),
            "sequences" => self.information_schema.query_sequences(),
            _ => return Ok(None),
        };

        // Apply WHERE clause filtering
        if let Some(where_expr) = where_clause {
            result = self.apply_where_clause(result, where_expr)?;
        }

        // Apply projection
        result = self.apply_projection(result, projection)?;

        // Apply ORDER BY
        if !order_by.is_empty() {
            result = self.apply_order_by(result, order_by)?;
        }

        // Apply LIMIT
        if let Some(limit_expr) = limit {
            result = self.apply_limit(result, limit_expr)?;
        }

        Ok(Some(result))
    }

    fn apply_where_clause(&self, mut result: QueryResult, where_expr: &Expr) -> crate::Result<QueryResult> {
        // Filter rows based on WHERE conditions
        let filtered_rows = result.rows.into_iter()
            .filter(|row| self.evaluate_where_condition(row, where_expr, &result.columns))
            .collect();
        
        result.rows = filtered_rows;
        Ok(result)
    }

    fn evaluate_where_condition(&self, row: &[Value], expr: &Expr, columns: &[String]) -> bool {
        match expr {
            Expr::BinaryOp { left, op, right } => {
                self.evaluate_binary_op(row, left, op, right, columns)
            }
            Expr::InList { expr, list, negated } => {
                self.evaluate_in_list(row, expr, list, *negated, columns)
            }
            Expr::IsNull(expr) => {
                self.evaluate_is_null(row, expr, columns, false)
            }
            Expr::IsNotNull(expr) => {
                self.evaluate_is_null(row, expr, columns, true)
            }
            Expr::Like { expr, pattern, negated, .. } => {
                self.evaluate_like(row, expr, pattern, columns, *negated)
            }
            _ => true, // Unknown expressions pass through
        }
    }

    fn evaluate_binary_op(
        &self,
        row: &[Value],
        left: &Expr,
        op: &sqlparser::ast::BinaryOperator,
        right: &Expr,
        columns: &[String],
    ) -> bool {
        use sqlparser::ast::BinaryOperator;

        let left_val = self.get_expr_value(row, left, columns);
        let right_val = self.get_expr_value(row, right, columns);

        match (left_val, right_val) {
            (Some(lv), Some(rv)) => {
                match op {
                    BinaryOperator::Eq => lv == rv,
                    BinaryOperator::NotEq => lv != rv,
                    BinaryOperator::Lt => self.compare_values(&lv, &rv) == Some(std::cmp::Ordering::Less),
                    BinaryOperator::LtEq => matches!(self.compare_values(&lv, &rv), Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)),
                    BinaryOperator::Gt => self.compare_values(&lv, &rv) == Some(std::cmp::Ordering::Greater),
                    BinaryOperator::GtEq => matches!(self.compare_values(&lv, &rv), Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)),
                    BinaryOperator::And => {
                        self.evaluate_where_condition(row, left, columns) &&
                        self.evaluate_where_condition(row, right, columns)
                    }
                    BinaryOperator::Or => {
                        self.evaluate_where_condition(row, left, columns) ||
                        self.evaluate_where_condition(row, right, columns)
                    }
                    _ => true,
                }
            }
            _ => false,
        }
    }

    fn evaluate_in_list(&self, row: &[Value], expr: &Expr, list: &[Expr], negated: bool, columns: &[String]) -> bool {
        if let Some(val) = self.get_expr_value(row, expr, columns) {
            let in_list = list.iter().any(|item| {
                self.get_expr_value(row, item, columns) == Some(val.clone())
            });
            if negated { !in_list } else { in_list }
        } else {
            false
        }
    }

    fn evaluate_is_null(&self, row: &[Value], expr: &Expr, columns: &[String], is_not: bool) -> bool {
        let val = self.get_expr_value(row, expr, columns);
        let is_null = val.is_none() || matches!(val, Some(Value::Null));
        if is_not { !is_null } else { is_null }
    }

    fn evaluate_like(&self, row: &[Value], expr: &Expr, pattern: &Expr, columns: &[String], negated: bool) -> bool {
        let val = self.get_expr_value(row, expr, columns);
        let pat = self.get_expr_value(row, pattern, columns);

        match (val, pat) {
            (Some(Value::Text(s)), Some(Value::Text(p))) => {
                // Simple LIKE implementation (convert % to .* for regex)
                let regex_pattern = p.replace('%', ".*").replace('_', ".");
                let matches = regex::Regex::new(&format!("^{}$", regex_pattern))
                    .map(|re| re.is_match(&s))
                    .unwrap_or(false);
                
                if negated {
                    !matches
                } else {
                    matches
                }
            }
            _ => false,
        }
    }

    fn get_expr_value(&self, row: &[Value], expr: &Expr, columns: &[String]) -> Option<Value> {
        match expr {
            Expr::Identifier(ident) => {
                let col_name = ident.value.to_lowercase();
                columns.iter().position(|c| c.to_lowercase() == col_name)
                    .and_then(|idx| row.get(idx).cloned())
            }
            Expr::CompoundIdentifier(parts) => {
                // Handle compound identifiers like pg_catalog.pg_namespace.nspname
                // Use the last part as the column name
                let col_name = parts.last().map(|i| i.value.to_lowercase()).unwrap_or_default();
                columns.iter().position(|c| c.to_lowercase() == col_name)
                    .and_then(|idx| row.get(idx).cloned())
            }
            Expr::Value(v) => {
                use sqlparser::ast::Value as SqlValue;
                match v {
                    SqlValue::SingleQuotedString(s) => Some(Value::Text(s.clone())),
                    SqlValue::Number(n, _) => {
                        if let Ok(i) = n.parse::<i32>() {
                            Some(Value::Integer(i as i64))
                        } else if let Ok(f) = n.parse::<f64>() {
                            Some(Value::Float(f as f32))
                        } else {
                            None
                        }
                    }
                    SqlValue::Boolean(b) => Some(Value::Boolean(*b)),
                    SqlValue::Null => Some(Value::Null),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn compare_values(&self, left: &Value, right: &Value) -> Option<std::cmp::Ordering> {
        match (left, right) {
            (Value::Integer(l), Value::Integer(r)) => Some(l.cmp(r)),
            (Value::Float(l), Value::Float(r)) => l.partial_cmp(r),
            (Value::Text(l), Value::Text(r)) => Some(l.cmp(r)),
            (Value::Boolean(l), Value::Boolean(r)) => Some(l.cmp(r)),
            _ => None,
        }
    }

    fn apply_projection(&self, result: QueryResult, projection: &[SelectItem]) -> crate::Result<QueryResult> {
        // Handle SELECT * - return all columns
        if projection.len() == 1 {
            if let SelectItem::Wildcard(_) = &projection[0] {
                return Ok(result);
            }
        }

        // Extract requested columns
        let mut selected_columns = Vec::new();
        let mut selected_indices = Vec::new();
        let mut selected_types = Vec::new();

        for item in projection {
            match item {
                SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                    let col_name = ident.value.to_lowercase();
                    if let Some(idx) = result.columns.iter().position(|c| c.to_lowercase() == col_name) {
                        selected_columns.push(result.columns[idx].clone());
                        selected_indices.push(idx);
                        selected_types.push(result.column_types[idx].clone());
                    }
                }
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                    // Handle compound identifiers like pg_catalog.pg_namespace.nspname
                    // Use the last part as the column name
                    let col_name = parts.last().map(|i| i.value.to_lowercase()).unwrap_or_default();
                    if let Some(idx) = result.columns.iter().position(|c| c.to_lowercase() == col_name) {
                        selected_columns.push(result.columns[idx].clone());
                        selected_indices.push(idx);
                        selected_types.push(result.column_types[idx].clone());
                    }
                }
                SelectItem::ExprWithAlias { expr: Expr::Identifier(ident), alias } => {
                    let col_name = ident.value.to_lowercase();
                    if let Some(idx) = result.columns.iter().position(|c| c.to_lowercase() == col_name) {
                        selected_columns.push(alias.value.clone());
                        selected_indices.push(idx);
                        selected_types.push(result.column_types[idx].clone());
                    }
                }
                SelectItem::ExprWithAlias { expr: Expr::CompoundIdentifier(parts), alias } => {
                    // Handle compound identifiers with alias
                    let col_name = parts.last().map(|i| i.value.to_lowercase()).unwrap_or_default();
                    if let Some(idx) = result.columns.iter().position(|c| c.to_lowercase() == col_name) {
                        selected_columns.push(alias.value.clone());
                        selected_indices.push(idx);
                        selected_types.push(result.column_types[idx].clone());
                    }
                }
                _ => {} // Ignore complex expressions for now
            }
        }

        // If no columns were selected, return empty result
        if selected_columns.is_empty() && !projection.is_empty() {
            return Ok(QueryResult {
                columns: vec![],
                column_types: vec![],
                rows: vec![],
            });
        }

        // Project the rows
        let projected_rows = result.rows.into_iter()
            .map(|row| {
                selected_indices.iter()
                    .map(|&idx| row.get(idx).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect();

        Ok(QueryResult {
            columns: selected_columns,
            column_types: selected_types,
            rows: projected_rows,
        })
    }

    fn apply_limit(&self, mut result: QueryResult, limit_expr: &Expr) -> crate::Result<QueryResult> {
        if let Expr::Value(sqlparser::ast::Value::Number(n, _)) = limit_expr {
            if let Ok(limit) = n.parse::<usize>() {
                result.rows.truncate(limit);
            }
        }
        Ok(result)
    }

    fn apply_order_by(&self, mut result: QueryResult, order_by: &[OrderByExpr]) -> crate::Result<QueryResult> {
        // Sort rows based on ORDER BY expressions
        for order_expr in order_by.iter().rev() {
            // We process in reverse order to handle multiple columns correctly
            if let Expr::Identifier(ident) = &order_expr.expr {
                let col_name = ident.value.to_lowercase();
                if let Some(col_idx) = result.columns.iter().position(|c| c.to_lowercase() == col_name) {
                    let ascending = order_expr.asc.unwrap_or(true);
                    
                    result.rows.sort_by(|a, b| {
                        let a_val = a.get(col_idx);
                        let b_val = b.get(col_idx);
                        
                        let ordering = match (a_val, b_val) {
                            (Some(av), Some(bv)) => self.compare_values(av, bv).unwrap_or(std::cmp::Ordering::Equal),
                            (Some(_), None) => std::cmp::Ordering::Less,
                            (None, Some(_)) => std::cmp::Ordering::Greater,
                            (None, None) => std::cmp::Ordering::Equal,
                        };
                        
                        if ascending {
                            ordering
                        } else {
                            ordering.reverse()
                        }
                    });
                }
            } else if let Expr::CompoundIdentifier(parts) = &order_expr.expr {
                // Handle compound identifiers like pg_catalog.pg_namespace.nspname
                let col_name = parts.last().map(|i| i.value.to_lowercase()).unwrap_or_default();
                if let Some(col_idx) = result.columns.iter().position(|c| c.to_lowercase() == col_name) {
                    let ascending = order_expr.asc.unwrap_or(true);
                    
                    result.rows.sort_by(|a, b| {
                        let a_val = a.get(col_idx);
                        let b_val = b.get(col_idx);
                        
                        let ordering = match (a_val, b_val) {
                            (Some(av), Some(bv)) => self.compare_values(av, bv).unwrap_or(std::cmp::Ordering::Equal),
                            (Some(_), None) => std::cmp::Ordering::Less,
                            (None, Some(_)) => std::cmp::Ordering::Greater,
                            (None, None) => std::cmp::Ordering::Equal,
                        };
                        
                        if ascending {
                            ordering
                        } else {
                            ordering.reverse()
                        }
                    });
                }
            }
        }
        
        Ok(result)
    }
}