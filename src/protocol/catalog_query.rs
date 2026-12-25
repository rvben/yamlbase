//! Runs `SELECT` statements over the catalog tables.
//!
//! Clients inspect a schema with joins, `CASE` expressions, scalar subqueries
//! and PostgreSQL's own functions. A condition that is not understood is an
//! error, because rows that ignore part of the query describe a different
//! schema. A selected value that is not understood is NULL, so the columns stay
//! where the client expects them.

use super::postgres_catalog::PostgresCatalog;
use super::postgres_information_schema::PostgresInformationSchema;
use crate::YamlBaseError;
use crate::database::Value;
use crate::sql::executor::{QueryResult, apply_limit_offset};
use crate::yaml::schema::SqlType;
use sqlparser::ast::{
    BinaryOperator, DataType, Distinct, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator, ObjectName, OrderByExpr,
    Query, Select, SelectItem, SetExpr, SetOperator, SetQuantifier, Subscript, TableAlias,
    TableFactor, TableWithJoins, UnaryOperator, Value as SqlValue, Values, Visit, Visitor,
    visit_expressions, visit_expressions_mut,
};
use std::cmp::Ordering;
use std::ops::ControlFlow;
use tracing::debug;

/// Joins that would build more rows than this are refused.
const MAX_ROWS: usize = 2_000_000;

/// Catalog tables that exist but have nothing to list here, with their columns.
const EMPTY_TABLES: [(&str, &[(&str, SqlType)]); 12] = [
    (
        "pg_collation",
        &[
            ("oid", SqlType::Integer),
            ("collname", SqlType::Text),
            ("collnamespace", SqlType::Integer),
            ("collowner", SqlType::Integer),
            ("collprovider", SqlType::Text),
            ("collisdeterministic", SqlType::Boolean),
            ("collencoding", SqlType::Integer),
            ("collcollate", SqlType::Text),
            ("collctype", SqlType::Text),
            ("colliculocale", SqlType::Text),
            ("collicurules", SqlType::Text),
            ("collversion", SqlType::Text),
        ],
    ),
    (
        "pg_event_trigger",
        &[
            ("oid", SqlType::Integer),
            ("evtname", SqlType::Text),
            ("evtevent", SqlType::Text),
            ("evtowner", SqlType::Integer),
            ("evtfoid", SqlType::Integer),
            ("evtenabled", SqlType::Text),
            ("evttags", SqlType::Text),
        ],
    ),
    (
        "pg_foreign_server",
        &[
            ("oid", SqlType::Integer),
            ("srvname", SqlType::Text),
            ("srvowner", SqlType::Integer),
            ("srvfdw", SqlType::Integer),
            ("srvtype", SqlType::Text),
            ("srvversion", SqlType::Text),
            ("srvacl", SqlType::Text),
            ("srvoptions", SqlType::Text),
        ],
    ),
    (
        "pg_foreign_table",
        &[
            ("ftrelid", SqlType::Integer),
            ("ftserver", SqlType::Integer),
            ("ftoptions", SqlType::Text),
        ],
    ),
    (
        "pg_inherits",
        &[
            ("inhrelid", SqlType::Integer),
            ("inhparent", SqlType::Integer),
            ("inhseqno", SqlType::Integer),
            ("inhdetachpending", SqlType::Boolean),
        ],
    ),
    (
        "pg_partitioned_table",
        &[
            ("partrelid", SqlType::Integer),
            ("partstrat", SqlType::Text),
            ("partnatts", SqlType::Integer),
            ("partdefid", SqlType::Integer),
            ("partattrs", SqlType::Text),
            ("partclass", SqlType::Text),
            ("partcollation", SqlType::Text),
            ("partexprs", SqlType::Text),
        ],
    ),
    (
        "pg_policy",
        &[
            ("oid", SqlType::Integer),
            ("polname", SqlType::Text),
            ("polrelid", SqlType::Integer),
            ("polcmd", SqlType::Text),
            ("polpermissive", SqlType::Boolean),
            ("polroles", SqlType::Text),
            ("polqual", SqlType::Text),
            ("polwithcheck", SqlType::Text),
        ],
    ),
    (
        "pg_publication",
        &[
            ("oid", SqlType::Integer),
            ("pubname", SqlType::Text),
            ("pubowner", SqlType::Integer),
            ("puballtables", SqlType::Boolean),
            ("pubinsert", SqlType::Boolean),
            ("pubupdate", SqlType::Boolean),
            ("pubdelete", SqlType::Boolean),
            ("pubtruncate", SqlType::Boolean),
            ("pubviaroot", SqlType::Boolean),
        ],
    ),
    (
        "pg_publication_rel",
        &[
            ("oid", SqlType::Integer),
            ("prpubid", SqlType::Integer),
            ("prrelid", SqlType::Integer),
            ("prqual", SqlType::Text),
            ("prattrs", SqlType::Text),
        ],
    ),
    (
        "pg_rewrite",
        &[
            ("oid", SqlType::Integer),
            ("rulename", SqlType::Text),
            ("ev_class", SqlType::Integer),
            ("ev_type", SqlType::Text),
            ("ev_enabled", SqlType::Text),
            ("is_instead", SqlType::Boolean),
            ("ev_qual", SqlType::Text),
            ("ev_action", SqlType::Text),
        ],
    ),
    (
        "pg_statistic_ext",
        &[
            ("oid", SqlType::Integer),
            ("stxrelid", SqlType::Integer),
            ("stxname", SqlType::Text),
            ("stxnamespace", SqlType::Integer),
            ("stxowner", SqlType::Integer),
            ("stxstattarget", SqlType::Integer),
            ("stxkeys", SqlType::Text),
            ("stxkind", SqlType::Text),
            ("stxexprs", SqlType::Text),
        ],
    ),
    (
        "pg_views",
        &[
            ("schemaname", SqlType::Text),
            ("viewname", SqlType::Text),
            ("viewowner", SqlType::Text),
            ("definition", SqlType::Text),
        ],
    ),
];

/// Functions that turn all rows into one value.
const AGGREGATES: [&str; 14] = [
    "array_agg",
    "avg",
    "bool_and",
    "bool_or",
    "count",
    "every",
    "json_agg",
    "json_object_agg",
    "jsonb_agg",
    "jsonb_object_agg",
    "max",
    "min",
    "string_agg",
    "sum",
];

/// The catalog tables with a fixed OID, as named by `'pg_class'::regclass`.
const CATALOG_OIDS: [(&str, i64); 6] = [
    ("pg_type", 1247),
    ("pg_attribute", 1249),
    ("pg_proc", 1255),
    ("pg_class", 1259),
    ("pg_constraint", 2606),
    ("pg_namespace", 2615),
];

#[derive(Clone)]
struct Column {
    table: String,
    name: String,
    sql_type: SqlType,
}

#[derive(Clone)]
struct Relation {
    columns: Vec<Column>,
    rows: Vec<Vec<Value>>,
}

/// A row and, inside a subquery, the rows around it.
#[derive(Clone, Copy)]
struct Scope<'a> {
    columns: &'a [Column],
    row: &'a [Value],
    outer: Option<&'a Scope<'a>>,
}

pub(super) struct CatalogQuery<'a> {
    pub pg_catalog: &'a PostgresCatalog,
    pub information_schema: &'a PostgresInformationSchema,
}

/// Whether a query reads the catalog, judged by the first table it names.
pub(super) fn reads_catalog(query: &Query) -> bool {
    fn body(expr: &SetExpr) -> bool {
        match expr {
            SetExpr::Select(select) => select.from.first().is_some_and(|t| factor(&t.relation)),
            SetExpr::Query(query) => reads_catalog(query),
            SetExpr::SetOperation { left, .. } => body(left),
            _ => false,
        }
    }
    fn factor(relation: &TableFactor) -> bool {
        match relation {
            TableFactor::Table { name, .. } => catalog_name(name).is_some(),
            TableFactor::Derived { subquery, .. } => reads_catalog(subquery),
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => factor(&table_with_joins.relation),
            _ => false,
        }
    }
    query.with.is_none() && body(&query.body)
}

/// The schema and table of a name that refers to the catalog, in lower case.
fn catalog_name(name: &ObjectName) -> Option<(&'static str, String)> {
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|part| part.value.to_lowercase())
        .collect();
    match parts.as_slice() {
        [table] if is_pg_catalog_table(table) => Some(("pg_catalog", table.clone())),
        [schema, table] if schema == "pg_catalog" => Some(("pg_catalog", table.clone())),
        [schema, table] if schema == "information_schema" => {
            Some(("information_schema", table.clone()))
        }
        _ => None,
    }
}

/// A user table may have a name that starts with `pg_`, so an unqualified name
/// only refers to the catalog when the catalog has that table.
fn is_pg_catalog_table(table: &str) -> bool {
    empty_table(table).is_some() || PostgresCatalog::has_table(table)
}

fn empty_table(name: &str) -> Option<QueryResult> {
    let (_, columns) = EMPTY_TABLES.iter().find(|(table, _)| *table == name)?;
    Some(QueryResult {
        columns: columns.iter().map(|(name, _)| name.to_string()).collect(),
        column_types: columns.iter().map(|(_, t)| t.clone()).collect(),
        rows: Vec::new(),
    })
}

fn out_of_range() -> YamlBaseError {
    YamlBaseError::Database {
        message: "bigint out of range".into(),
    }
}

fn unsupported(what: impl std::fmt::Display) -> YamlBaseError {
    YamlBaseError::NotImplemented(format!("{what} in a query on the system catalog"))
}

impl CatalogQuery<'_> {
    pub fn run(&self, query: &Query) -> crate::Result<QueryResult> {
        self.query(query, None)
    }

    fn query(&self, query: &Query, outer: Option<&Scope>) -> crate::Result<QueryResult> {
        if query.with.is_some() || query.fetch.is_some() {
            return Err(unsupported("WITH or FETCH"));
        }
        let order_by = query.order_by.as_ref().map_or(&[][..], |o| &o.exprs);
        let mut result = self.body(&query.body, order_by, outer)?;
        result.rows = apply_limit_offset(result.rows, query.limit.as_ref(), query.offset.as_ref())?;
        Ok(result)
    }

    fn body(
        &self,
        body: &SetExpr,
        order_by: &[OrderByExpr],
        outer: Option<&Scope>,
    ) -> crate::Result<QueryResult> {
        match body {
            SetExpr::Select(select) => self.select(select, order_by, outer),
            SetExpr::Query(query) if order_by.is_empty() => self.query(query, outer),
            SetExpr::SetOperation {
                op: SetOperator::Union,
                set_quantifier,
                left,
                right,
            } => {
                let mut result = self.body(left, &[], outer)?;
                let right = self.body(right, &[], outer)?;
                if right.columns.len() != result.columns.len() {
                    return Err(YamlBaseError::Database {
                        message: "each UNION query must have the same number of columns".into(),
                    });
                }
                result.rows.extend(right.rows);
                if !matches!(set_quantifier, SetQuantifier::All) {
                    remove_duplicates(&mut result.rows);
                }
                self.sort_result(&mut result, order_by)?;
                Ok(result)
            }
            SetExpr::Values(values) => self.values(values, order_by, outer),
            other => Err(unsupported(other)),
        }
    }

    fn values(
        &self,
        values: &Values,
        order_by: &[OrderByExpr],
        outer: Option<&Scope>,
    ) -> crate::Result<QueryResult> {
        let scope = Scope {
            columns: &[],
            row: &[],
            outer,
        };
        let first = values.rows.first().map_or(&[][..], Vec::as_slice);
        if values.rows.iter().any(|row| row.len() != first.len()) {
            return Err(YamlBaseError::Database {
                message: "VALUES lists must all be the same length".into(),
            });
        }
        let evaluate = |row: &Vec<Expr>| row.iter().map(|e| self.eval(e, &scope)).collect();
        let mut result = QueryResult {
            columns: (1..=first.len()).map(|n| format!("column{n}")).collect(),
            column_types: first.iter().map(|e| self.expr_type(e, &[])).collect(),
            rows: values
                .rows
                .iter()
                .map(evaluate)
                .collect::<crate::Result<_>>()?,
        };
        self.sort_result(&mut result, order_by)?;
        Ok(result)
    }

    /// Sorts rows by their own columns, which is all a `UNION` can sort by.
    fn sort_result(&self, result: &mut QueryResult, order_by: &[OrderByExpr]) -> crate::Result<()> {
        let mut keys = Vec::new();
        for order in order_by {
            let index = match &order.expr {
                Expr::Value(SqlValue::Number(n, _)) => n.parse::<usize>().ok(),
                Expr::Identifier(name) => result
                    .columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(&name.value))
                    .map(|index| index + 1),
                _ => None,
            };
            match index {
                Some(index) if (1..=result.columns.len()).contains(&index) => keys.push(index - 1),
                _ => return Err(unsupported(format!("ORDER BY {}", order.expr))),
            }
        }
        result.rows.sort_by(|a, b| {
            let values = keys.iter().map(|&key| (&a[key], &b[key]));
            compare_keys(values, order_by)
        });
        Ok(())
    }

    fn select(
        &self,
        select: &Select,
        order_by: &[OrderByExpr],
        outer: Option<&Scope>,
    ) -> crate::Result<QueryResult> {
        let is_grouped = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => !exprs.is_empty(),
            GroupByExpr::All(_) => true,
        };
        if is_grouped || select.having.is_some() {
            return Err(unsupported("GROUP BY or HAVING"));
        }

        let mut conditions = Vec::new();
        if let Some(condition) = &select.selection {
            split_and(condition, &mut conditions);
        }
        let mut relation = self.from(&select.from, &conditions, outer)?;
        if let Some(condition) = &select.selection {
            let Relation { columns, rows } = &mut relation;
            let mut kept = Vec::new();
            for row in std::mem::take(rows) {
                let scope = Scope {
                    columns,
                    row: &row,
                    outer,
                };
                if self.is_true(condition, &scope)? {
                    kept.push(row);
                }
            }
            *rows = kept;
        }
        let columns = &relation.columns;

        let mut names = Vec::new();
        let mut types = Vec::new();
        let mut outputs = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    names.push(output_name(expr));
                    outputs.push(Output::Expr(expr));
                    types.push(self.expr_type(expr, columns));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    names.push(folded(alias));
                    outputs.push(Output::Expr(expr));
                    types.push(self.expr_type(expr, columns));
                }
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                    let table = match item {
                        SelectItem::QualifiedWildcard(name, _) => name.0.last(),
                        _ => None,
                    };
                    for (index, column) in columns.iter().enumerate() {
                        let wanted =
                            table.is_none_or(|t| t.value.eq_ignore_ascii_case(&column.table));
                        if wanted {
                            names.push(column.name.clone());
                            types.push(column.sql_type.clone());
                            outputs.push(Output::Column(index));
                        }
                    }
                }
            }
        }

        if let Some(row) = self.aggregates(&outputs, &relation, outer)? {
            return Ok(QueryResult {
                columns: names,
                column_types: types,
                rows: vec![row],
            });
        }

        // Each row carries its sort keys, because it can be sorted by columns
        // that are not selected.
        let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
        for row in &relation.rows {
            let scope = Scope {
                columns,
                row,
                outer,
            };
            let values: Vec<Value> = outputs
                .iter()
                .zip(&types)
                .map(|(output, sql_type)| {
                    let value = match output {
                        Output::Column(index) => row[*index].clone(),
                        Output::Expr(expr) => self.shown(expr, &scope).unwrap_or_else(|e| {
                            debug!("{expr} is NULL: {e}");
                            Value::Null
                        }),
                    };
                    match (value, sql_type) {
                        (value @ (Value::Null | Value::Text(_)), _) => value,
                        (value, SqlType::Text) => Value::Text(value.to_string()),
                        (value, _) => value,
                    }
                })
                .collect();
            let mut keys = Vec::new();
            for order in order_by {
                let position = match &order.expr {
                    Expr::Value(SqlValue::Number(n, _)) => n.parse::<usize>().ok(),
                    Expr::Identifier(name) => names
                        .iter()
                        .position(|n| n.eq_ignore_ascii_case(&name.value))
                        .map(|index| index + 1),
                    _ => None,
                };
                keys.push(match position {
                    Some(position) => values
                        .get(position.wrapping_sub(1))
                        .cloned()
                        .ok_or_else(|| unsupported(format!("ORDER BY {}", order.expr)))?,
                    None => self.eval(&order.expr, &scope)?,
                });
            }
            keyed.push((keys, values));
        }
        keyed.sort_by(|(a, _), (b, _)| compare_keys(a.iter().zip(b), order_by));

        let mut rows: Vec<Vec<Value>> = keyed.into_iter().map(|(_, values)| values).collect();
        match &select.distinct {
            None => {}
            Some(Distinct::Distinct) => remove_duplicates(&mut rows),
            Some(Distinct::On(_)) => return Err(unsupported("DISTINCT ON")),
        }
        Ok(QueryResult {
            columns: names,
            column_types: types,
            rows,
        })
    }

    /// The value of an aggregate function over all rows.
    fn aggregate(
        &self,
        function: &Function,
        relation: &Relation,
        outer: Option<&Scope>,
    ) -> crate::Result<Value> {
        let FunctionArguments::List(list) = &function.args else {
            return Err(unsupported(function));
        };
        if list.duplicate_treatment.is_some()
            || !list.clauses.is_empty()
            || function.filter.is_some()
            || function.over.is_some()
        {
            return Err(unsupported(function));
        }
        let name = function_name(function);
        let expr = match list.args.as_slice() {
            [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] if name == "count" => {
                return Ok(Value::Integer(relation.rows.len() as i64));
            }
            [FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))] => expr,
            _ => return Err(unsupported(function)),
        };
        let mut values = Vec::new();
        for row in &relation.rows {
            let scope = Scope {
                columns: &relation.columns,
                row,
                outer,
            };
            values.push(self.eval(expr, &scope)?);
        }
        let values = values.into_iter().filter(|value| *value != Value::Null);
        let order = |a: &Value, b: &Value| compare(a, b).unwrap_or(Ordering::Equal);
        Ok(match name.as_str() {
            "count" => Value::Integer(values.count() as i64),
            "min" => values.min_by(order).unwrap_or(Value::Null),
            "max" => values.max_by(order).unwrap_or(Value::Null),
            _ => return Err(unsupported(function)),
        })
    }

    /// The single row of a query with aggregates, such as `SELECT count(*)`,
    /// or `None` for a query without them.
    fn aggregates(
        &self,
        outputs: &[Output],
        relation: &Relation,
        outer: Option<&Scope>,
    ) -> crate::Result<Option<Vec<Value>>> {
        let has_aggregate =
            |output: &Output| matches!(output, Output::Expr(e) if !find_aggregates(e).is_empty());
        if !outputs.iter().any(has_aggregate) {
            return Ok(None);
        }
        let mut row = Vec::new();
        for output in outputs {
            let Output::Expr(expr) = output else {
                return Err(unsupported("an aggregate next to other columns"));
            };
            // Each aggregate becomes a column of a row that holds only those.
            let functions = find_aggregates(expr);
            if !functions.is_empty() && has_subquery(expr) {
                return Err(unsupported("an aggregate next to a subquery"));
            }
            let name = |index: usize| format!("aggregate {index}");
            let mut columns = Vec::new();
            let mut values = Vec::new();
            for (index, function) in functions.iter().enumerate() {
                columns.push(Column {
                    table: String::new(),
                    name: name(index),
                    sql_type: SqlType::Text,
                });
                values.push(self.aggregate(function, relation, outer)?);
            }
            let mut expr = (*expr).clone();
            let _ = visit_expressions_mut(&mut expr, |expr| {
                if let Expr::Function(function) = expr
                    && let Some(index) = functions.iter().position(|f| f == function)
                {
                    *expr = Expr::Identifier(Ident::new(name(index)));
                }
                ControlFlow::<()>::Continue(())
            });
            let scope = Scope {
                columns: &columns,
                row: &values,
                outer,
            };
            row.push(self.shown(&expr, &scope)?);
        }
        Ok(Some(row))
    }

    /// Joins the tables of a `FROM` list. The conditions of the `WHERE` clause
    /// drop rows as soon as the tables they name are joined, because the
    /// product of all tables can be far larger than the result. The caller
    /// still applies the whole clause.
    fn from(
        &self,
        from: &[TableWithJoins],
        conditions: &[&Expr],
        outer: Option<&Scope>,
    ) -> crate::Result<Relation> {
        let mut relation = Relation {
            columns: Vec::new(),
            rows: vec![Vec::new()],
        };
        let mut pending = conditions.to_vec();
        for table in from {
            let mut right = self.table_with_joins(table, outer)?;
            self.narrow(&mut right, &pending, &relation.columns, outer);
            let equal = equal_columns(&pending, &relation.columns, &right.columns);
            relation = self.join(relation, right, &JoinOperator::CrossJoin, equal, outer)?;
            let ready: Vec<&Expr> = pending
                .extract_if(.., |condition| is_covered(condition, &relation.columns))
                .collect();
            self.narrow(&mut relation, &ready, &[], outer);
        }
        Ok(relation)
    }

    /// Drops the rows that a condition on these columns alone rejects. A name
    /// that is also in `earlier` refers to that table. A row whose condition
    /// fails to evaluate stays, so that the caller reports the error.
    fn narrow(
        &self,
        relation: &mut Relation,
        conditions: &[&Expr],
        earlier: &[Column],
        outer: Option<&Scope>,
    ) {
        let conditions: Vec<&Expr> = conditions
            .iter()
            .copied()
            .filter(|c| is_covered(c, &relation.columns) && !names_any(c, earlier))
            .collect();
        let Relation { columns, rows } = relation;
        rows.retain(|row| {
            let scope = Scope {
                columns,
                row,
                outer,
            };
            conditions
                .iter()
                .all(|condition| self.is_true(condition, &scope).unwrap_or(true))
        });
    }

    fn table_with_joins(
        &self,
        table: &TableWithJoins,
        outer: Option<&Scope>,
    ) -> crate::Result<Relation> {
        let mut relation = self.factor(&table.relation, outer)?;
        for join in &table.joins {
            let right = self.factor(&join.relation, outer)?;
            relation = self.join(relation, right, &join.join_operator, Vec::new(), outer)?;
        }
        Ok(relation)
    }

    fn factor(&self, factor: &TableFactor, outer: Option<&Scope>) -> crate::Result<Relation> {
        match factor {
            TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } => {
                let (schema, table) = catalog_name(name).ok_or_else(|| {
                    unsupported(format!("the table {name}, which is not part of it"))
                })?;
                let result = if schema == "pg_catalog" {
                    self.pg_catalog
                        .table(&table)
                        .or_else(|| empty_table(&table))
                } else {
                    self.information_schema.table(&table)
                };
                let result = result.ok_or_else(|| YamlBaseError::Database {
                    message: format!("relation \"{schema}.{table}\" does not exist"),
                })?;
                relation(result, &table, alias.as_ref())
            }
            TableFactor::Derived {
                lateral: false,
                subquery,
                alias,
            } => relation(self.query(subquery, outer)?, "", alias.as_ref()),
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => self.table_with_joins(table_with_joins, outer),
            other => Err(unsupported(other)),
        }
    }

    /// Joins two relations on the operator's condition and on pairs of `equal`
    /// columns, given as positions on the left and on the right.
    fn join(
        &self,
        left: Relation,
        right: Relation,
        operator: &JoinOperator,
        mut equal: Vec<(usize, usize)>,
        outer: Option<&Scope>,
    ) -> crate::Result<Relation> {
        let (constraint, keep_left, keep_right) = match operator {
            JoinOperator::CrossJoin => (&JoinConstraint::None, false, false),
            JoinOperator::Inner(constraint) => (constraint, false, false),
            JoinOperator::LeftOuter(constraint) => (constraint, true, false),
            JoinOperator::RightOuter(constraint) => (constraint, false, true),
            JoinOperator::FullOuter(constraint) => (constraint, true, true),
            _ => return Err(unsupported("this kind of JOIN")),
        };
        // Comparing these columns first avoids building most of the rows.
        if let JoinConstraint::On(condition) = constraint {
            let mut conditions = Vec::new();
            split_and(condition, &mut conditions);
            equal.extend(equal_columns(&conditions, &left.columns, &right.columns));
        }
        if let JoinConstraint::Using(names) = constraint {
            for name in names {
                let find = |columns: &[Column]| {
                    columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(&name.value))
                        .ok_or_else(|| YamlBaseError::ColumnNotFound(name.value.clone()))
                };
                equal.push((find(&left.columns)?, find(&right.columns)?));
            }
        }
        if matches!(constraint, JoinConstraint::Natural) {
            return Err(unsupported("NATURAL JOIN"));
        }

        let mut columns = left.columns.clone();
        columns.extend(right.columns.iter().cloned());
        let mut rows = Vec::new();
        let mut right_matched = vec![false; right.rows.len()];
        for left_row in &left.rows {
            let mut matched = false;
            for (right_index, right_row) in right.rows.iter().enumerate() {
                if !equal
                    .iter()
                    .all(|&(l, r)| compare(&left_row[l], &right_row[r]) == Some(Ordering::Equal))
                {
                    continue;
                }
                let mut row = left_row.clone();
                row.extend(right_row.iter().cloned());
                if let JoinConstraint::On(condition) = constraint {
                    let scope = Scope {
                        columns: &columns,
                        row: &row,
                        outer,
                    };
                    if !self.is_true(condition, &scope)? {
                        continue;
                    }
                }
                matched = true;
                right_matched[right_index] = true;
                rows.push(row);
                if rows.len() > MAX_ROWS {
                    return Err(unsupported(format!("a join of more than {MAX_ROWS} rows")));
                }
            }
            if keep_left && !matched {
                let mut row = left_row.clone();
                row.resize(columns.len(), Value::Null);
                rows.push(row);
            }
        }
        if keep_right {
            for (row, _) in right.rows.iter().zip(&right_matched).filter(|(_, m)| !**m) {
                let mut padded = vec![Value::Null; left.columns.len()];
                padded.extend(row.iter().cloned());
                rows.push(padded);
            }
        }
        Ok(Relation { columns, rows })
    }

    fn is_true(&self, condition: &Expr, scope: &Scope) -> crate::Result<bool> {
        Ok(truth(&self.eval(condition, scope)?) == Some(true))
    }

    /// A value as the client sees it: an OID cast to `regclass` or `regtype`
    /// is shown as the name it stands for.
    fn shown(&self, expr: &Expr, scope: &Scope) -> crate::Result<Value> {
        let value = self.eval(expr, scope)?;
        let mut inner = expr;
        while let Expr::Nested(nested) = inner {
            inner = nested;
        }
        let (Expr::Cast { data_type, .. }, Value::Integer(oid)) = (inner, &value) else {
            return Ok(value);
        };
        let name = match type_name(data_type).as_str() {
            "regclass" => self.table_name(*oid),
            "regtype" => Some(type_label(*oid, -1)),
            "regnamespace" => self.lookup("pg_namespace", "oid", &value, "nspname"),
            _ => return Ok(value),
        };
        Ok(Value::Text(name.unwrap_or_else(|| oid.to_string())))
    }

    fn eval(&self, expr: &Expr, scope: &Scope) -> crate::Result<Value> {
        let bool_value = |value: Option<bool>| value.map_or(Value::Null, Value::Boolean);
        Ok(match expr {
            Expr::Nested(inner) | Expr::Collate { expr: inner, .. } => self.eval(inner, scope)?,
            Expr::Identifier(name) => column(scope, None, &name.value)?,
            Expr::CompoundIdentifier(parts) => {
                let [.., table, name] = parts.as_slice() else {
                    return Err(unsupported(expr));
                };
                column(scope, Some(&table.value), &name.value)?
            }
            Expr::Value(value) => literal(value)?,
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => self.cast(inner, data_type, scope)?,
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                let operand = match operand {
                    Some(operand) => Some(self.eval(operand, scope)?),
                    None => None,
                };
                for (condition, result) in conditions.iter().zip(results) {
                    let value = self.eval(condition, scope)?;
                    let matches = match &operand {
                        Some(operand) => compare(operand, &value) == Some(Ordering::Equal),
                        None => truth(&value) == Some(true),
                    };
                    if matches {
                        return self.shown(result, scope);
                    }
                }
                match else_result {
                    Some(result) => self.shown(result, scope)?,
                    None => Value::Null,
                }
            }
            Expr::BinaryOp { left, op, right } => self.binary(left, op, right, scope)?,
            Expr::UnaryOp { op, expr: inner } => {
                let value = self.eval(inner, scope)?;
                match (op, value) {
                    (UnaryOperator::Not, value) => bool_value(truth(&value).map(|b| !b)),
                    (UnaryOperator::Minus, Value::Integer(i)) => {
                        Value::Integer(i.checked_neg().ok_or_else(out_of_range)?)
                    }
                    (UnaryOperator::Plus, value) => value,
                    _ => return Err(unsupported(expr)),
                }
            }
            Expr::IsNull(inner) => Value::Boolean(self.eval(inner, scope)? == Value::Null),
            Expr::IsNotNull(inner) => Value::Boolean(self.eval(inner, scope)? != Value::Null),
            Expr::IsTrue(inner) => Value::Boolean(truth(&self.eval(inner, scope)?) == Some(true)),
            Expr::IsNotTrue(inner) => {
                Value::Boolean(truth(&self.eval(inner, scope)?) != Some(true))
            }
            Expr::IsFalse(inner) => Value::Boolean(truth(&self.eval(inner, scope)?) == Some(false)),
            Expr::IsNotFalse(inner) => {
                Value::Boolean(truth(&self.eval(inner, scope)?) != Some(false))
            }
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                let (left, right) = (self.eval(left, scope)?, self.eval(right, scope)?);
                let same = match (&left, &right) {
                    (Value::Null, Value::Null) => true,
                    _ => compare(&left, &right) == Some(Ordering::Equal),
                };
                Value::Boolean(same == matches!(expr, Expr::IsNotDistinctFrom(..)))
            }
            Expr::InList {
                expr: inner,
                list,
                negated,
            } => {
                let value = self.eval(inner, scope)?;
                let list: Vec<Value> = list
                    .iter()
                    .map(|item| self.eval(item, scope))
                    .collect::<crate::Result<_>>()?;
                bool_value(contains(&value, &list).map(|found| found != *negated))
            }
            Expr::InSubquery {
                expr: inner,
                subquery,
                negated,
            } => {
                let value = self.eval(inner, scope)?;
                let list = self.first_column(subquery, scope)?;
                bool_value(contains(&value, &list).map(|found| found != *negated))
            }
            Expr::Exists { subquery, negated } => {
                Value::Boolean(self.query(subquery, Some(scope))?.rows.is_empty() == *negated)
            }
            Expr::Subquery(subquery) => {
                let mut values = self.first_column(subquery, scope)?;
                if values.len() > 1 {
                    return Err(YamlBaseError::Database {
                        message: "more than one row returned by a subquery used as an expression"
                            .into(),
                    });
                }
                values.pop().unwrap_or(Value::Null)
            }
            Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => {
                let left = self.eval(left, scope)?;
                let mut unknown = false;
                for item in self.elements(right, scope)? {
                    match truth(&operate(&left, compare_op, &item)?) {
                        Some(true) => return Ok(Value::Boolean(true)),
                        Some(false) => {}
                        None => unknown = true,
                    }
                }
                bool_value((!unknown).then_some(false))
            }
            Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                let left = self.eval(left, scope)?;
                let mut unknown = false;
                for item in self.elements(right, scope)? {
                    match truth(&operate(&left, compare_op, &item)?) {
                        Some(true) => {}
                        Some(false) => return Ok(Value::Boolean(false)),
                        None => unknown = true,
                    }
                }
                bool_value((!unknown).then_some(true))
            }
            Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let value = self.eval(inner, scope)?;
                let low = compare(&value, &self.eval(low, scope)?);
                let high = compare(&value, &self.eval(high, scope)?);
                bool_value(match (low, high) {
                    (Some(low), Some(high)) => Some((low.is_ge() && high.is_le()) != *negated),
                    _ => None,
                })
            }
            Expr::Like {
                negated,
                any: false,
                expr: inner,
                pattern,
                escape_char,
            }
            | Expr::ILike {
                negated,
                any: false,
                expr: inner,
                pattern,
                escape_char,
            } => {
                let escape = match escape_char {
                    None => Some('\\'),
                    Some(escape) => escape.chars().next(),
                };
                let (text, pattern) = (self.eval(inner, scope)?, self.eval(pattern, scope)?);
                let ignore_case = matches!(expr, Expr::ILike { .. });
                matches_regex(&text, &pattern, *negated, ignore_case, |p| {
                    like_regex(p, escape)
                })?
            }
            Expr::Subscript {
                expr: inner,
                subscript,
            } => {
                let Subscript::Index { index } = subscript.as_ref() else {
                    return Err(unsupported(expr));
                };
                let array = self.eval(inner, scope)?;
                let Value::Integer(index) = self.eval(index, scope)? else {
                    return Ok(Value::Null);
                };
                // Arrays count from 1, but `indkey` and the like from 0.
                let first = i64::from(matches!(&array, Value::Text(t) if t.starts_with('{')));
                index
                    .checked_sub(first)
                    .and_then(|index| usize::try_from(index).ok())
                    .and_then(|index| array_elements(&array).into_iter().nth(index))
                    .unwrap_or(Value::Null)
            }
            Expr::Function(function) => self.function(function, scope)?,
            _ => return Err(unsupported(expr)),
        })
    }

    fn binary(
        &self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        scope: &Scope,
    ) -> crate::Result<Value> {
        // The outcome that settles AND and OR without the other side.
        let decisive = match op {
            BinaryOperator::And => false,
            BinaryOperator::Or => true,
            _ => {
                return operate(&self.eval(left, scope)?, op, &self.eval(right, scope)?);
            }
        };
        let left = truth(&self.eval(left, scope)?);
        if left == Some(decisive) {
            return Ok(Value::Boolean(decisive));
        }
        let right = truth(&self.eval(right, scope)?);
        Ok(match (left, right) {
            (_, Some(right)) if right == decisive => Value::Boolean(decisive),
            (Some(_), Some(_)) => Value::Boolean(!decisive),
            _ => Value::Null,
        })
    }

    fn cast(&self, inner: &Expr, data_type: &DataType, scope: &Scope) -> crate::Result<Value> {
        let value = self.shown(inner, scope)?;
        if value == Value::Null {
            return Ok(value);
        }
        let invalid =
            || YamlBaseError::TypeConversion(format!("cannot cast '{value}' to {data_type}"));
        Ok(match type_name(data_type).as_str() {
            "text" | "varchar" | "char" | "name" | "bpchar" => Value::Text(value.to_string()),
            "integer" | "int" | "int4" | "bigint" | "int8" | "smallint" | "int2" | "oid" => {
                match &value {
                    Value::Integer(_) => value,
                    Value::Boolean(b) => Value::Integer(i64::from(*b)),
                    other => {
                        Value::Integer(other.to_string().trim().parse().map_err(|_| invalid())?)
                    }
                }
            }
            "boolean" | "bool" => Value::Boolean(truth(&value).ok_or_else(invalid)?),
            "regclass" => match &value {
                Value::Integer(_) => value,
                other => {
                    let name = other.to_string();
                    self.table_oid(&name)
                        .ok_or_else(|| YamlBaseError::Database {
                            message: format!("relation \"{name}\" does not exist"),
                        })?
                }
            },
            "regtype" => match &value {
                Value::Integer(_) => value,
                other => self.type_oid(&other.to_string()).ok_or_else(invalid)?,
            },
            "regnamespace" => match &value {
                Value::Integer(_) => value,
                other => self
                    .oid_of("pg_namespace", "nspname", &other.to_string())
                    .ok_or_else(invalid)?,
            },
            _ => value,
        })
    }

    fn function(&self, function: &Function, scope: &Scope) -> crate::Result<Value> {
        let args: Vec<&Expr> = match &function.args {
            FunctionArguments::None => Vec::new(),
            FunctionArguments::List(list) => list
                .args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
                    _ => Err(unsupported(function)),
                })
                .collect::<crate::Result<_>>()?,
            FunctionArguments::Subquery(_) => return Err(unsupported(function)),
        };
        if function.over.is_some() || function.filter.is_some() {
            return Err(unsupported(function));
        }
        let arg = |index: usize| match args.get(index) {
            Some(expr) => self.shown(expr, scope),
            None => Err(unsupported(function)),
        };
        let text = |text: &str| Value::Text(text.to_string());

        Ok(match function_name(function).as_str() {
            name if name.ends_with("_is_visible") => Value::Boolean(true),
            name if name.starts_with("has_") && name.ends_with("_privilege") => {
                Value::Boolean(true)
            }
            "pg_get_constraintdef" => match arg(0)? {
                Value::Integer(oid) => self
                    .pg_catalog
                    .constraint_definition(oid)
                    .map_or(Value::Null, Value::Text),
                _ => Value::Null,
            },
            // Expressions are stored as the text they are shown as.
            "pg_get_expr" => arg(0)?,
            "format_type" => match (arg(0)?, arg(1)?) {
                (Value::Integer(oid), Value::Integer(modifier)) => {
                    Value::Text(type_label(oid, modifier))
                }
                (Value::Integer(oid), _) => Value::Text(type_label(oid, -1)),
                _ => Value::Null,
            },
            "pg_get_userbyid" => match arg(0)? {
                Value::Null => Value::Null,
                role => self
                    .lookup("pg_roles", "oid", &role, "rolname")
                    .map_or(Value::Null, Value::Text),
            },
            "obj_description"
            | "col_description"
            | "shobj_description"
            | "pg_get_serial_sequence" => Value::Null,
            "pg_encoding_to_char" => text("UTF8"),
            "current_database" | "current_catalog" => self
                .pg_catalog
                .table("pg_database")
                .and_then(|databases| {
                    let index = databases.columns.iter().position(|c| c == "datname")?;
                    databases.rows.first()?.get(index).cloned()
                })
                .unwrap_or(Value::Null),
            "current_schema" => text("public"),
            "current_schemas" => match truth(&arg(0)?) {
                Some(true) => text("{pg_catalog,public}"),
                _ => text("{public}"),
            },
            "to_regclass" => match arg(0)? {
                Value::Null => Value::Null,
                name => match self.table_oid(&name.to_string()) {
                    Some(_) => name,
                    None => Value::Null,
                },
            },
            "to_regtype" => match arg(0)? {
                Value::Null => Value::Null,
                name => self.type_oid(&name.to_string()).unwrap_or(Value::Null),
            },
            "pg_relation_is_publishable" => Value::Boolean(false),
            "coalesce" => {
                for index in 0..args.len() {
                    let value = arg(index)?;
                    if value != Value::Null {
                        return Ok(value);
                    }
                }
                Value::Null
            }
            "nullif" => {
                let value = arg(0)?;
                match compare(&value, &arg(1)?) {
                    Some(Ordering::Equal) => Value::Null,
                    _ => value,
                }
            }
            "lower" | "upper" => match arg(0)? {
                Value::Null => Value::Null,
                value if function_name(function) == "lower" => {
                    Value::Text(value.to_string().to_lowercase())
                }
                value => Value::Text(value.to_string().to_uppercase()),
            },
            "array_to_string" => match (arg(0)?, arg(1)?) {
                (Value::Null, _) | (_, Value::Null) => Value::Null,
                (array, separator) => {
                    let elements: Vec<String> = array_elements(&array)
                        .iter()
                        .map(Value::to_string)
                        .collect();
                    Value::Text(elements.join(&separator.to_string()))
                }
            },
            _ => return Err(unsupported(function)),
        })
    }

    fn first_column(&self, subquery: &Query, scope: &Scope) -> crate::Result<Vec<Value>> {
        let result = self.query(subquery, Some(scope))?;
        if result.columns.len() != 1 {
            return Err(YamlBaseError::Database {
                message: "subquery must return only one column".into(),
            });
        }
        Ok(result.rows.into_iter().flatten().collect())
    }

    /// The elements of the array on the right of `ANY` or `ALL`.
    fn elements(&self, expr: &Expr, scope: &Scope) -> crate::Result<Vec<Value>> {
        match expr {
            Expr::Nested(inner) => self.elements(inner, scope),
            Expr::Array(array) => array.elem.iter().map(|e| self.eval(e, scope)).collect(),
            Expr::Subquery(subquery) => self.first_column(subquery, scope),
            Expr::Cast { expr, .. } => self.elements(expr, scope),
            other => Ok(array_elements(&self.eval(other, scope)?)),
        }
    }

    /// Finds the row where `key` has `value` and returns its `wanted` column.
    fn lookup(&self, table: &str, key: &str, value: &Value, wanted: &str) -> Option<String> {
        let table = self.pg_catalog.table(table)?;
        let position = |name: &str| table.columns.iter().position(|c| c == name);
        let (key, wanted) = (position(key)?, position(wanted)?);
        let row = table
            .rows
            .iter()
            .find(|row| compare(&row[key], value) == Some(Ordering::Equal))?;
        Some(row[wanted].to_string())
    }

    fn oid_of(&self, table: &str, key: &str, name: &str) -> Option<Value> {
        let oid = self.lookup(table, key, &Value::Text(name.to_string()), "oid")?;
        oid.parse().ok().map(Value::Integer)
    }

    fn table_name(&self, oid: i64) -> Option<String> {
        if let Some((name, _)) = CATALOG_OIDS.iter().find(|(_, known)| *known == oid) {
            return Some(name.to_string());
        }
        self.lookup("pg_class", "oid", &Value::Integer(oid), "relname")
    }

    /// The OID of a table named as in SQL: folded to lower case unless quoted.
    fn table_oid(&self, name: &str) -> Option<Value> {
        if let Ok(oid) = name.parse() {
            return Some(Value::Integer(oid));
        }
        let table = name
            .strip_prefix("public.")
            .or_else(|| name.strip_prefix("pg_catalog."))
            .unwrap_or(name);
        let table = match table.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
            Some(quoted) => quoted.replace("\"\"", "\""),
            None => table.to_string(),
        };
        let folded = table.to_lowercase();
        if let Some((_, oid)) = CATALOG_OIDS.iter().find(|(known, _)| *known == folded) {
            return Some(Value::Integer(*oid));
        }
        // Names in the database file are matched without regard to case
        // elsewhere, so the exact spelling is accepted as well.
        self.oid_of("pg_class", "relname", &table)
            .or_else(|| self.oid_of("pg_class", "relname", &folded))
    }

    fn type_oid(&self, name: &str) -> Option<Value> {
        let name = name
            .strip_prefix("pg_catalog.")
            .unwrap_or(name)
            .to_lowercase();
        if let Ok(oid) = name.parse() {
            return Some(Value::Integer(oid));
        }
        if let Some(oid) = self.oid_of("pg_type", "typname", &name) {
            return Some(oid);
        }
        let types = self.pg_catalog.table("pg_type")?;
        types
            .rows
            .iter()
            .filter_map(|row| match row.first() {
                Some(Value::Integer(oid)) => Some(*oid),
                _ => None,
            })
            .find(|oid| type_label(*oid, -1) == name)
            .map(Value::Integer)
    }

    fn expr_type(&self, expr: &Expr, columns: &[Column]) -> SqlType {
        let column_type = |table: Option<&str>, name: &str| {
            find_column(columns, table, name).map_or(SqlType::Text, |i| columns[i].sql_type.clone())
        };
        match expr {
            Expr::Nested(inner) | Expr::Collate { expr: inner, .. } => {
                self.expr_type(inner, columns)
            }
            Expr::Identifier(name) => column_type(None, &name.value),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [.., table, name] => column_type(Some(&table.value), &name.value),
                _ => SqlType::Text,
            },
            Expr::Value(SqlValue::Number(n, _)) if n.parse::<i32>().is_ok() => SqlType::Integer,
            Expr::Value(SqlValue::Number(n, _)) if n.parse::<i64>().is_ok() => SqlType::BigInt,
            Expr::Value(SqlValue::Boolean(_))
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsDistinctFrom(..)
            | Expr::IsNotDistinctFrom(..)
            | Expr::InList { .. }
            | Expr::InSubquery { .. }
            | Expr::Exists { .. }
            | Expr::AnyOp { .. }
            | Expr::AllOp { .. }
            | Expr::Between { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. } => SqlType::Boolean,
            Expr::UnaryOp { op, expr } => match op {
                UnaryOperator::Not => SqlType::Boolean,
                _ => self.expr_type(expr, columns),
            },
            Expr::BinaryOp { left, op, .. } => match op {
                BinaryOperator::StringConcat => SqlType::Text,
                BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply => {
                    self.expr_type(left, columns)
                }
                _ => SqlType::Boolean,
            },
            Expr::Cast { data_type, .. } => match type_name(data_type).as_str() {
                "integer" | "int" | "int4" | "smallint" | "int2" | "oid" => SqlType::Integer,
                "bigint" | "int8" => SqlType::BigInt,
                "boolean" | "bool" => SqlType::Boolean,
                _ => SqlType::Text,
            },
            Expr::Case {
                results,
                else_result,
                ..
            } => results
                .iter()
                .chain(else_result.as_deref())
                .find(|result| !matches!(result, Expr::Value(SqlValue::Null)))
                .map_or(SqlType::Text, |result| self.expr_type(result, columns)),
            Expr::Function(function) => match function_name(function).as_str() {
                "count" => SqlType::BigInt,
                "to_regtype" => SqlType::Integer,
                "coalesce" | "nullif" | "min" | "max" => match &function.args {
                    FunctionArguments::List(list) => match list.args.first() {
                        Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))) => {
                            self.expr_type(expr, columns)
                        }
                        _ => SqlType::Text,
                    },
                    _ => SqlType::Text,
                },
                name if name.ends_with("_is_visible")
                    || name == "pg_relation_is_publishable"
                    || (name.starts_with("has_") && name.ends_with("_privilege")) =>
                {
                    SqlType::Boolean
                }
                _ => SqlType::Text,
            },
            _ => SqlType::Text,
        }
    }
}

enum Output<'a> {
    Column(usize),
    Expr(&'a Expr),
}

/// Names the columns of a table or subquery after its alias.
fn relation(
    result: QueryResult,
    table: &str,
    alias: Option<&TableAlias>,
) -> crate::Result<Relation> {
    let table = alias.map_or_else(|| table.to_string(), |alias| alias.name.value.clone());
    let renamed = alias.map_or(&[][..], |alias| &alias.columns);
    let columns = result.columns.into_iter().zip(result.column_types);
    Ok(Relation {
        columns: columns
            .enumerate()
            .map(|(index, (name, sql_type))| Column {
                table: table.clone(),
                name: renamed.get(index).map_or(name, |new| new.value.clone()),
                sql_type,
            })
            .collect(),
        rows: result.rows,
    })
}

/// The conditions that must all hold for `condition` to hold.
fn split_and<'a>(condition: &'a Expr, conditions: &mut Vec<&'a Expr>) {
    match condition {
        Expr::Nested(inner) => split_and(inner, conditions),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            split_and(left, conditions);
            split_and(right, conditions);
        }
        _ => conditions.push(condition),
    }
}

/// The position of the column an expression consists of.
fn column_position(expr: &Expr, columns: &[Column]) -> Option<usize> {
    match expr {
        Expr::Nested(inner) => column_position(inner, columns),
        Expr::Identifier(name) => find_column(columns, None, &name.value),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [.., table, name] => find_column(columns, Some(&table.value), &name.value),
            _ => None,
        },
        _ => None,
    }
}

/// Whether a condition only needs these columns. One with a subquery may need
/// any column, so it is never covered.
fn is_covered(condition: &Expr, columns: &[Column]) -> bool {
    !has_subquery(condition)
        && visit_expressions(condition, |expr| match expr {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_)
                if column_position(expr, columns).is_none() =>
            {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        })
        .is_continue()
}

/// Whether a condition names one of these columns.
fn names_any(condition: &Expr, columns: &[Column]) -> bool {
    visit_expressions(condition, |expr| match column_position(expr, columns) {
        Some(_) => ControlFlow::Break(()),
        None => ControlFlow::Continue(()),
    })
    .is_break()
}

/// The columns that `left = right` conditions compare, as positions. A name
/// that both sides have refers to the left one.
fn equal_columns(conditions: &[&Expr], left: &[Column], right: &[Column]) -> Vec<(usize, usize)> {
    let right_only = |expr: &Expr| match column_position(expr, left) {
        Some(_) => None,
        None => column_position(expr, right),
    };
    let pair = |condition: &&Expr| match condition {
        Expr::BinaryOp {
            left: a,
            op: BinaryOperator::Eq,
            right: b,
        } => match (column_position(a, left), column_position(b, left)) {
            (Some(a), None) => Some((a, right_only(b)?)),
            (None, Some(b)) => Some((b, right_only(a)?)),
            _ => None,
        },
        _ => None,
    };
    conditions.iter().filter_map(pair).collect()
}

fn find_column(columns: &[Column], table: Option<&str>, name: &str) -> Option<usize> {
    let of_table = |c: &Column| table.is_none_or(|table| c.table.eq_ignore_ascii_case(table));
    columns
        .iter()
        .position(|c| of_table(c) && c.name.eq_ignore_ascii_case(name))
}

fn column(scope: &Scope, table: Option<&str>, name: &str) -> crate::Result<Value> {
    let mut scope = Some(scope);
    while let Some(current) = scope {
        if let Some(index) = find_column(current.columns, table, name) {
            return Ok(current.row[index].clone());
        }
        scope = current.outer;
    }
    Err(YamlBaseError::ColumnNotFound(name.to_string()))
}

fn folded(name: &Ident) -> String {
    match name.quote_style {
        Some(_) => name.value.clone(),
        None => name.value.to_lowercase(),
    }
}

/// The name PostgreSQL gives to a column without an alias.
fn output_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(name) => folded(name),
        Expr::CompoundIdentifier(parts) => parts.last().map(folded).unwrap_or_default(),
        Expr::Function(function) => function_name(function),
        Expr::Nested(inner) | Expr::Collate { expr: inner, .. } => output_name(inner),
        Expr::Cast {
            expr, data_type, ..
        } => match output_name(expr) {
            name if name == "?column?" => type_name(data_type),
            name => name,
        },
        Expr::Case { .. } => "case".to_string(),
        Expr::Exists { .. } => "exists".to_string(),
        Expr::Subquery(query) => match query.body.as_ref() {
            SetExpr::Select(select) => match select.projection.first() {
                Some(SelectItem::UnnamedExpr(expr)) => output_name(expr),
                Some(SelectItem::ExprWithAlias { alias, .. }) => folded(alias),
                _ => "?column?".to_string(),
            },
            _ => "?column?".to_string(),
        },
        _ => "?column?".to_string(),
    }
}

fn function_name(function: &Function) -> String {
    let name = function.name.0.last();
    name.map(|name| name.value.to_lowercase())
        .unwrap_or_default()
}

/// The aggregate functions an expression calls, apart from those in subqueries,
/// which belong to the subquery.
fn find_aggregates(expr: &Expr) -> Vec<Function> {
    #[derive(Default)]
    struct Finder {
        subqueries: usize,
        found: Vec<Function>,
    }
    impl Visitor for Finder {
        type Break = ();

        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.subqueries += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.subqueries -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Function(function) = expr
                && self.subqueries == 0
                && AGGREGATES.contains(&function_name(function).as_str())
            {
                self.found.push(function.clone());
            }
            ControlFlow::Continue(())
        }
    }
    let mut finder = Finder::default();
    let _ = expr.visit(&mut finder);
    finder.found
}

fn has_subquery(expr: &Expr) -> bool {
    struct Finder;
    impl Visitor for Finder {
        type Break = ();

        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            ControlFlow::Break(())
        }
    }
    expr.visit(&mut Finder).is_break()
}

/// A type name in lower case, without its schema, length or quotes.
fn type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Custom(name, _) => name
            .0
            .last()
            .map(|name| name.value.to_lowercase())
            .unwrap_or_default(),
        DataType::CharacterVarying(_) => "varchar".to_string(),
        DataType::Character(_) => "char".to_string(),
        other => {
            let name = other.to_string().to_lowercase();
            name.split('(')
                .next()
                .unwrap_or_default()
                .trim()
                .to_string()
        }
    }
}

/// What `format_type` returns for the types a column can have.
fn type_label(oid: i64, modifier: i64) -> String {
    let name = match oid {
        0 => "-",
        16 => "boolean",
        17 => "bytea",
        18 => "\"char\"",
        19 => "name",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        25 => "text",
        26 => "oid",
        114 => "json",
        142 => "xml",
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
        3802 => "jsonb",
        _ => "???",
    };
    // A modifier holds the length, or the precision and scale, plus 4.
    match (oid, modifier.saturating_sub(4)) {
        (1042 | 1043, length) if length >= 0 => format!("{name}({length})"),
        (1700, packed) if packed >= 0 => format!("{name}({},{})", packed >> 16, packed & 0x7ff),
        _ => name.to_string(),
    }
}

fn literal(value: &SqlValue) -> crate::Result<Value> {
    Ok(match value {
        SqlValue::SingleQuotedString(text)
        | SqlValue::EscapedStringLiteral(text)
        | SqlValue::DollarQuotedString(sqlparser::ast::DollarQuotedString {
            value: text, ..
        }) => Value::Text(text.clone()),
        SqlValue::Number(number, _) => match number.parse::<i64>() {
            Ok(integer) => Value::Integer(integer),
            Err(_) => Value::Double(number.parse().map_err(|_| unsupported(value))?),
        },
        SqlValue::Boolean(boolean) => Value::Boolean(*boolean),
        // A prepared statement is described before its parameters are known.
        SqlValue::Null | SqlValue::Placeholder(_) => Value::Null,
        other => return Err(unsupported(other)),
    })
}

fn truth(value: &Value) -> Option<bool> {
    match value {
        Value::Boolean(boolean) => Some(*boolean),
        Value::Text(text) => match text.to_lowercase().as_str() {
            "t" | "true" | "1" | "yes" | "on" => Some(true),
            "f" | "false" | "0" | "no" | "off" => Some(false),
            _ => None,
        },
        Value::Integer(integer) => Some(*integer != 0),
        _ => None,
    }
}

/// Orders two values, or returns `None` if one is NULL or they do not compare.
/// A quoted literal takes the type of the other side, as in `oid = '16384'`.
fn compare(left: &Value, right: &Value) -> Option<Ordering> {
    let number = |value: &Value| match value {
        Value::Integer(i) => Some(*i as f64),
        Value::Float(f) => Some(f64::from(*f)),
        Value::Double(d) => Some(*d),
        Value::Text(text) => text.trim().parse().ok(),
        _ => None,
    };
    match (left, right) {
        (Value::Null, _) | (_, Value::Null) => None,
        (Value::Text(l), Value::Text(r)) => Some(l.cmp(r)),
        (Value::Integer(l), Value::Integer(r)) => Some(l.cmp(r)),
        (Value::Boolean(_), _) | (_, Value::Boolean(_)) => Some(truth(left)?.cmp(&truth(right)?)),
        _ => number(left)?.partial_cmp(&number(right)?),
    }
}

/// `value IN (list)`: unknown when nothing matches and something is NULL.
fn contains(value: &Value, list: &[Value]) -> Option<bool> {
    if list
        .iter()
        .any(|item| compare(value, item) == Some(Ordering::Equal))
    {
        return Some(true);
    }
    let unknown = !list.is_empty() && *value == Value::Null || list.contains(&Value::Null);
    (!unknown).then_some(false)
}

fn operate(left: &Value, op: &BinaryOperator, right: &Value) -> crate::Result<Value> {
    if matches!((left, right), (Value::Null, _) | (_, Value::Null)) {
        return Ok(Value::Null);
    }
    let ordered = |accept: fn(Ordering) -> bool| {
        // Two values of unrelated types are different, not unknown.
        let ordering = compare(left, right);
        Value::Boolean(ordering.is_some_and(accept))
    };
    let regex = |negated, ignore_case| {
        matches_regex(left, right, negated, ignore_case, |pattern| {
            pattern.to_string()
        })
    };
    let like = |negated, ignore_case| {
        matches_regex(left, right, negated, ignore_case, |pattern| {
            like_regex(pattern, Some('\\'))
        })
    };
    Ok(match op {
        BinaryOperator::Eq => ordered(Ordering::is_eq),
        BinaryOperator::NotEq => Value::Boolean(compare(left, right) != Some(Ordering::Equal)),
        BinaryOperator::Lt => ordered(Ordering::is_lt),
        BinaryOperator::LtEq => ordered(Ordering::is_le),
        BinaryOperator::Gt => ordered(Ordering::is_gt),
        BinaryOperator::GtEq => ordered(Ordering::is_ge),
        BinaryOperator::StringConcat => Value::Text(format!("{left}{right}")),
        BinaryOperator::PGRegexMatch => regex(false, false)?,
        BinaryOperator::PGRegexIMatch => regex(false, true)?,
        BinaryOperator::PGRegexNotMatch => regex(true, false)?,
        BinaryOperator::PGRegexNotIMatch => regex(true, true)?,
        BinaryOperator::PGLikeMatch => like(false, false)?,
        BinaryOperator::PGILikeMatch => like(false, true)?,
        BinaryOperator::PGNotLikeMatch => like(true, false)?,
        BinaryOperator::PGNotILikeMatch => like(true, true)?,
        // `OPERATOR(pg_catalog.~)`
        BinaryOperator::PGCustomBinaryOperator(parts) => {
            let op = match parts.last().map(String::as_str) {
                Some("=") => BinaryOperator::Eq,
                Some("~") => BinaryOperator::PGRegexMatch,
                Some("~*") => BinaryOperator::PGRegexIMatch,
                Some("!~") => BinaryOperator::PGRegexNotMatch,
                Some("!~*") => BinaryOperator::PGRegexNotIMatch,
                _ => return Err(unsupported(op)),
            };
            operate(left, &op, right)?
        }
        BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply => {
            let (Value::Integer(l), Value::Integer(r)) = (left, right) else {
                return Err(unsupported(op));
            };
            let result = match op {
                BinaryOperator::Plus => l.checked_add(*r),
                BinaryOperator::Minus => l.checked_sub(*r),
                _ => l.checked_mul(*r),
            };
            Value::Integer(result.ok_or_else(out_of_range)?)
        }
        _ => return Err(unsupported(op)),
    })
}

fn matches_regex(
    text: &Value,
    pattern: &Value,
    negated: bool,
    ignore_case: bool,
    to_regex: impl Fn(&str) -> String,
) -> crate::Result<Value> {
    if matches!((text, pattern), (Value::Null, _) | (_, Value::Null)) {
        return Ok(Value::Null);
    }
    let regex = regex::RegexBuilder::new(&to_regex(&pattern.to_string()))
        .case_insensitive(ignore_case)
        .dot_matches_new_line(true)
        .build()
        .map_err(|e| YamlBaseError::Database {
            message: format!("invalid regular expression: {e}"),
        })?;
    Ok(Value::Boolean(regex.is_match(&text.to_string()) != negated))
}

fn like_regex(pattern: &str, escape: Option<char>) -> String {
    let mut regex = String::from("^");
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            c if Some(c) == escape => {
                let literal = chars.next().unwrap_or(c);
                regex.push_str(&regex::escape(&literal.to_string()));
            }
            '%' => regex.push_str(".*"),
            '_' => regex.push('.'),
            c => regex.push_str(&regex::escape(&c.to_string())),
        }
    }
    regex.push('$');
    regex
}

/// Splits an array (`{1,2}`) or vector (`1 2`) the catalog stores as text.
fn array_elements(value: &Value) -> Vec<Value> {
    let Value::Text(text) = value else {
        return Vec::new();
    };
    let (text, separator) = match text.strip_prefix('{').and_then(|t| t.strip_suffix('}')) {
        Some(inner) => (inner, ','),
        None => (text.as_str(), ' '),
    };
    text.split(separator)
        .filter(|element| !element.is_empty())
        .map(|element| match element.parse() {
            Ok(integer) => Value::Integer(integer),
            Err(_) => Value::Text(element.trim_matches('"').to_string()),
        })
        .collect()
}

fn remove_duplicates(rows: &mut Vec<Vec<Value>>) {
    let mut seen = std::collections::HashSet::new();
    rows.retain(|row| seen.insert(row.clone()));
}

fn compare_keys<'a>(
    keys: impl Iterator<Item = (&'a Value, &'a Value)>,
    order_by: &[OrderByExpr],
) -> Ordering {
    for ((left, right), order) in keys.zip(order_by) {
        let descending = order.asc == Some(false);
        let nulls_first = order.nulls_first.unwrap_or(descending);
        let ordering = match (left, right) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) if nulls_first => Ordering::Less,
            (Value::Null, _) => Ordering::Greater,
            (_, Value::Null) if nulls_first => Ordering::Greater,
            (_, Value::Null) => Ordering::Less,
            _ => {
                let ordering = compare(left, right).unwrap_or(Ordering::Equal);
                if descending {
                    ordering.reverse()
                } else {
                    ordering
                }
            }
        };
        if ordering.is_ne() {
            return ordering;
        }
    }
    Ordering::Equal
}
