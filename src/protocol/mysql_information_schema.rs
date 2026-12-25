//! MySQL INFORMATION_SCHEMA served as an in-memory, read-only database.
//!
//! The catalog tables are materialized once from the YAML database and queried
//! through the regular SQL executor, so projections, WHERE, ORDER BY, LIMIT,
//! joins and `DATABASE()` behave as they do for user tables.

use crate::database::{Column, Database, Storage, Table, Value};
use crate::protocol::mysql_tokens::tokenize;
use crate::sql::executor::{QueryExecutor, QueryResult};
use crate::yaml::schema::SqlType;
use chrono::NaiveDate;
use sqlparser::tokenizer::Token;
use std::sync::Arc;

const SCHEMA: &str = "information_schema";
const COLLATION: &str = "utf8mb4_0900_ai_ci";

/// Columns of one catalog table: name and type.
type Layout = &'static [(&'static str, SqlType)];

const TABLES: Layout = &[
    ("TABLE_CATALOG", SqlType::Varchar(64)),
    ("TABLE_SCHEMA", SqlType::Varchar(64)),
    ("TABLE_NAME", SqlType::Varchar(64)),
    ("TABLE_TYPE", SqlType::Varchar(64)),
    ("ENGINE", SqlType::Varchar(64)),
    ("VERSION", SqlType::BigInt),
    ("ROW_FORMAT", SqlType::Varchar(10)),
    ("TABLE_ROWS", SqlType::BigInt),
    ("AVG_ROW_LENGTH", SqlType::BigInt),
    ("DATA_LENGTH", SqlType::BigInt),
    ("MAX_DATA_LENGTH", SqlType::BigInt),
    ("INDEX_LENGTH", SqlType::BigInt),
    ("DATA_FREE", SqlType::BigInt),
    ("AUTO_INCREMENT", SqlType::BigInt),
    ("CREATE_TIME", SqlType::Timestamp),
    ("UPDATE_TIME", SqlType::Timestamp),
    ("CHECK_TIME", SqlType::Timestamp),
    ("TABLE_COLLATION", SqlType::Varchar(32)),
    ("CHECKSUM", SqlType::BigInt),
    ("CREATE_OPTIONS", SqlType::Varchar(255)),
    ("TABLE_COMMENT", SqlType::Varchar(2048)),
];

const COLUMNS: Layout = &[
    ("TABLE_CATALOG", SqlType::Varchar(512)),
    ("TABLE_SCHEMA", SqlType::Varchar(64)),
    ("TABLE_NAME", SqlType::Varchar(64)),
    ("COLUMN_NAME", SqlType::Varchar(64)),
    ("ORDINAL_POSITION", SqlType::BigInt),
    ("COLUMN_DEFAULT", SqlType::Text),
    ("IS_NULLABLE", SqlType::Varchar(3)),
    ("DATA_TYPE", SqlType::Varchar(64)),
    ("CHARACTER_MAXIMUM_LENGTH", SqlType::BigInt),
    ("CHARACTER_OCTET_LENGTH", SqlType::BigInt),
    ("NUMERIC_PRECISION", SqlType::BigInt),
    ("NUMERIC_SCALE", SqlType::BigInt),
    ("DATETIME_PRECISION", SqlType::BigInt),
    ("CHARACTER_SET_NAME", SqlType::Varchar(32)),
    ("COLLATION_NAME", SqlType::Varchar(32)),
    ("COLUMN_TYPE", SqlType::Text),
    ("COLUMN_KEY", SqlType::Varchar(3)),
    ("EXTRA", SqlType::Varchar(30)),
    ("PRIVILEGES", SqlType::Varchar(80)),
    ("COLUMN_COMMENT", SqlType::Varchar(1024)),
    ("GENERATION_EXPRESSION", SqlType::Varchar(512)),
    ("SRS_ID", SqlType::Integer),
];

const SCHEMATA: Layout = &[
    ("CATALOG_NAME", SqlType::Varchar(512)),
    ("SCHEMA_NAME", SqlType::Varchar(64)),
    ("DEFAULT_CHARACTER_SET_NAME", SqlType::Varchar(32)),
    ("DEFAULT_COLLATION_NAME", SqlType::Varchar(32)),
    ("SQL_PATH", SqlType::Varchar(512)),
    ("DEFAULT_ENCRYPTION", SqlType::Varchar(3)),
];

const TABLE_CONSTRAINTS: Layout = &[
    ("CONSTRAINT_CATALOG", SqlType::Varchar(512)),
    ("CONSTRAINT_SCHEMA", SqlType::Varchar(64)),
    ("CONSTRAINT_NAME", SqlType::Varchar(64)),
    ("TABLE_SCHEMA", SqlType::Varchar(64)),
    ("TABLE_NAME", SqlType::Varchar(64)),
    ("CONSTRAINT_TYPE", SqlType::Varchar(64)),
    ("ENFORCED", SqlType::Varchar(3)),
];

const KEY_COLUMN_USAGE: Layout = &[
    ("CONSTRAINT_CATALOG", SqlType::Varchar(512)),
    ("CONSTRAINT_SCHEMA", SqlType::Varchar(64)),
    ("CONSTRAINT_NAME", SqlType::Varchar(64)),
    ("TABLE_CATALOG", SqlType::Varchar(512)),
    ("TABLE_SCHEMA", SqlType::Varchar(64)),
    ("TABLE_NAME", SqlType::Varchar(64)),
    ("COLUMN_NAME", SqlType::Varchar(64)),
    ("ORDINAL_POSITION", SqlType::Integer),
    ("POSITION_IN_UNIQUE_CONSTRAINT", SqlType::Integer),
    ("REFERENCED_TABLE_SCHEMA", SqlType::Varchar(64)),
    ("REFERENCED_TABLE_NAME", SqlType::Varchar(64)),
    ("REFERENCED_COLUMN_NAME", SqlType::Varchar(64)),
];

const STATISTICS: Layout = &[
    ("TABLE_CATALOG", SqlType::Varchar(512)),
    ("TABLE_SCHEMA", SqlType::Varchar(64)),
    ("TABLE_NAME", SqlType::Varchar(64)),
    ("NON_UNIQUE", SqlType::Integer),
    ("INDEX_SCHEMA", SqlType::Varchar(64)),
    ("INDEX_NAME", SqlType::Varchar(64)),
    ("SEQ_IN_INDEX", SqlType::Integer),
    ("COLUMN_NAME", SqlType::Varchar(64)),
    ("COLLATION", SqlType::Varchar(1)),
    ("CARDINALITY", SqlType::BigInt),
    ("SUB_PART", SqlType::BigInt),
    ("PACKED", SqlType::Varchar(10)),
    ("NULLABLE", SqlType::Varchar(3)),
    ("INDEX_TYPE", SqlType::Varchar(16)),
    ("COMMENT", SqlType::Varchar(16)),
    ("INDEX_COMMENT", SqlType::Varchar(1024)),
    ("IS_VISIBLE", SqlType::Varchar(3)),
    ("EXPRESSION", SqlType::Text),
];

/// The INFORMATION_SCHEMA of one YAML database.
#[derive(Clone)]
pub struct MySqlInformationSchema {
    storage: Arc<Storage>,
}

/// A query rewritten to address the catalog's tables without their schema qualifier.
#[derive(Debug, PartialEq, Eq)]
pub struct CatalogQuery {
    pub sql: String,
    /// False when the query names an INFORMATION_SCHEMA table this server does not provide.
    pub all_tables_known: bool,
}

impl MySqlInformationSchema {
    pub fn new(database: &Database) -> crate::Result<Self> {
        let mut catalog = Database::new(SCHEMA.to_string());
        let schema = database.name.as_str();
        let text = |s: &str| Value::Text(s.to_string());

        let mut tables = Vec::new();
        let mut columns = Vec::new();
        let mut constraints = Vec::new();
        let mut key_usage = Vec::new();
        let mut statistics = Vec::new();

        for table in database.tables.values() {
            let name = table.name.as_str();
            let row_count = table.rows.len() as i64;
            tables.push(vec![
                text("def"),
                text(schema),
                text(name),
                text("BASE TABLE"),
                text("InnoDB"),
                Value::Integer(10),
                text("Dynamic"),
                Value::Integer(row_count),
                Value::Integer(0),
                Value::Integer(16384),
                Value::Integer(0),
                Value::Integer(0),
                Value::Integer(0),
                Value::Null,
                Value::Timestamp(
                    NaiveDate::from_ymd_opt(2024, 1, 1)
                        .and_then(|d| d.and_hms_opt(0, 0, 0))
                        .expect("valid fixed date"),
                ),
                Value::Null,
                Value::Null,
                text(COLLATION),
                Value::Null,
                text(""),
                text(""),
            ]);

            for (pos, col) in table.columns.iter().enumerate() {
                columns.push(column_row(database, schema, name, pos, col));
            }

            // Index-backed keys in MySQL's order: the primary key, then unique keys.
            let primary: Vec<&Column> = table.columns.iter().filter(|c| c.primary_key).collect();
            let mut keys: Vec<(String, &str, Vec<&Column>)> = Vec::new();
            if !primary.is_empty() {
                keys.push(("PRIMARY".to_string(), "PRIMARY KEY", primary));
            }
            for col in table.columns.iter().filter(|c| c.unique && !c.primary_key) {
                keys.push((col.name.clone(), "UNIQUE", vec![col]));
            }

            for (key_name, kind, key_columns) in &keys {
                constraints.push(vec![
                    text("def"),
                    text(schema),
                    text(key_name),
                    text(schema),
                    text(name),
                    text(kind),
                    text("YES"),
                ]);
                for (seq, col) in key_columns.iter().enumerate() {
                    key_usage.push(vec![
                        text("def"),
                        text(schema),
                        text(key_name),
                        text("def"),
                        text(schema),
                        text(name),
                        text(&col.name),
                        Value::Integer(seq as i64 + 1),
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Null,
                    ]);
                    statistics.push(vec![
                        text("def"),
                        text(schema),
                        text(name),
                        Value::Integer(0),
                        text(schema),
                        text(key_name),
                        Value::Integer(seq as i64 + 1),
                        text(&col.name),
                        text("A"),
                        Value::Integer(row_count),
                        Value::Null,
                        Value::Null,
                        text(if col.nullable { "YES" } else { "" }),
                        text("BTREE"),
                        text(""),
                        text(""),
                        text("YES"),
                        Value::Null,
                    ]);
                }
            }

            for col in &table.columns {
                if let Some((_, ref_table, ref_column)) = database.referenced_column(col) {
                    let key_name = format!("fk_{}_{}", name, col.name);
                    constraints.push(vec![
                        text("def"),
                        text(schema),
                        text(&key_name),
                        text(schema),
                        text(name),
                        text("FOREIGN KEY"),
                        text("YES"),
                    ]);
                    key_usage.push(vec![
                        text("def"),
                        text(schema),
                        text(&key_name),
                        text("def"),
                        text(schema),
                        text(name),
                        text(&col.name),
                        Value::Integer(1),
                        Value::Integer(1),
                        text(schema),
                        text(&ref_table.name),
                        text(&ref_table.columns[ref_column].name),
                    ]);
                }
            }
        }

        let schemata = [
            (schema, "utf8mb4", COLLATION),
            (SCHEMA, "utf8mb3", "utf8mb3_general_ci"),
            ("mysql", "utf8mb4", COLLATION),
            ("performance_schema", "utf8mb4", COLLATION),
        ]
        .into_iter()
        .map(|(name, charset, collation)| {
            vec![
                text("def"),
                text(name),
                text(charset),
                text(collation),
                Value::Null,
                text("NO"),
            ]
        })
        .collect();

        for (name, layout, rows) in [
            ("TABLES", TABLES, tables),
            ("COLUMNS", COLUMNS, columns),
            ("SCHEMATA", SCHEMATA, schemata),
            ("TABLE_CONSTRAINTS", TABLE_CONSTRAINTS, constraints),
            ("KEY_COLUMN_USAGE", KEY_COLUMN_USAGE, key_usage),
            ("STATISTICS", STATISTICS, statistics),
        ] {
            catalog.add_table(catalog_table(name, layout, rows)?)?;
        }

        Ok(Self {
            storage: Arc::new(Storage::new(catalog)),
        })
    }

    /// Runs a statement against the catalog with the session's executor state
    /// (current database and `FOUND_ROWS()`).
    pub async fn execute(
        &self,
        session: &QueryExecutor,
        statement: &sqlparser::ast::Statement,
    ) -> crate::Result<QueryResult> {
        session
            .with_storage(self.storage.clone())
            .execute(statement)
            .await
    }

    /// Strips the `INFORMATION_SCHEMA.` qualifier from table references so the
    /// executor resolves them against the catalog. Returns `None` when the query
    /// does not reference a qualified INFORMATION_SCHEMA table (for example, it
    /// only mentions the name in a string literal). Only the qualified names are
    /// replaced; every other byte, string literals included, is kept as sent.
    pub fn rewrite_query(&self, query: &str) -> Option<CatalogQuery> {
        let tokens = tokenize(query)?;
        // Positions of the tokens that are not whitespace or comments.
        let significant: Vec<usize> = (0..tokens.len())
            .filter(|&i| !tokens[i].is_trivia())
            .collect();
        let mut sql = String::with_capacity(query.len());
        let mut referenced = Vec::new();
        let mut copied_to = 0;
        let mut k = 0;
        while k < significant.len() {
            if let [schema, period, table, ..] = significant[k..]
                && let (Token::Word(schema_word), Token::Period, Token::Word(table_word)) = (
                    &tokens[schema].token,
                    &tokens[period].token,
                    &tokens[table].token,
                )
                && schema_word.value.eq_ignore_ascii_case(SCHEMA)
            {
                sql.push_str(&query[copied_to..tokens[schema].start]);
                // Quote the bare name: TABLES and COLUMNS are keywords on their own.
                sql.push('`');
                sql.push_str(&table_word.value.replace('`', "``"));
                sql.push('`');
                copied_to = tokens[table].end;
                referenced.push(table_word.value.clone());
                k += 3;
                continue;
            }
            k += 1;
        }
        sql.push_str(&query[copied_to..]);
        if referenced.is_empty() {
            return None;
        }
        let all_tables_known = referenced.iter().all(|name| {
            [
                "TABLES",
                "COLUMNS",
                "SCHEMATA",
                "TABLE_CONSTRAINTS",
                "KEY_COLUMN_USAGE",
                "STATISTICS",
            ]
            .iter()
            .any(|known| known.eq_ignore_ascii_case(name))
        });
        Some(CatalogQuery {
            sql,
            all_tables_known,
        })
    }
}

fn catalog_table(name: &str, layout: Layout, rows: Vec<Vec<Value>>) -> crate::Result<Table> {
    let columns = layout
        .iter()
        .map(|(column, sql_type)| Column {
            name: (*column).to_string(),
            sql_type: sql_type.clone(),
            primary_key: false,
            nullable: true,
            unique: false,
            default: None,
            references: None,
        })
        .collect();
    let mut table = Table::new(name.to_string(), columns);
    for row in rows {
        table.insert_row(row)?;
    }
    Ok(table)
}

fn column_row(db: &Database, schema: &str, table: &str, pos: usize, col: &Column) -> Vec<Value> {
    let text = |s: &str| Value::Text(s.to_string());
    let int_or_null = |v: Option<i64>| v.map_or(Value::Null, Value::Integer);
    let (data_type, column_type, char_max_len, numeric_precision, numeric_scale) =
        mysql_type(&col.sql_type);
    let is_text = matches!(
        col.sql_type,
        SqlType::Text | SqlType::Varchar(_) | SqlType::Char(_)
    );
    vec![
        text("def"),
        text(schema),
        text(table),
        text(&col.name),
        Value::Integer(pos as i64 + 1),
        col.mysql_default().map_or(Value::Null, Value::Text),
        text(if col.nullable { "YES" } else { "NO" }),
        text(data_type),
        int_or_null(char_max_len),
        int_or_null(char_max_len.map(|l| l * 4)),
        int_or_null(numeric_precision),
        int_or_null(numeric_scale),
        int_or_null(matches!(col.sql_type, SqlType::Timestamp | SqlType::Time).then_some(6)),
        if is_text {
            text("utf8mb4")
        } else {
            Value::Null
        },
        if is_text {
            text(COLLATION)
        } else {
            Value::Null
        },
        Value::Text(column_type),
        text(column_key(db, col)),
        text(""),
        text("select,insert,update,references"),
        text(""),
        text(""),
        Value::Null,
    ]
}

/// How MySQL marks a column that is, or is part of, a key.
pub(super) fn column_key(db: &Database, column: &Column) -> &'static str {
    if column.primary_key {
        "PRI"
    } else if column.unique {
        "UNI"
    } else if db.referenced_column(column).is_some() {
        "MUL"
    } else {
        ""
    }
}

/// DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION and NUMERIC_SCALE.
fn mysql_type(sql_type: &SqlType) -> (&'static str, String, Option<i64>, Option<i64>, Option<i64>) {
    match sql_type {
        SqlType::Integer => ("int", "int".to_string(), None, Some(10), Some(0)),
        SqlType::BigInt => ("bigint", "bigint".to_string(), None, Some(19), Some(0)),
        SqlType::Float => ("float", "float".to_string(), None, Some(12), None),
        SqlType::Double => ("double", "double".to_string(), None, Some(22), None),
        SqlType::Decimal(p, s) => (
            "decimal",
            format!("decimal({p},{s})"),
            None,
            Some(*p as i64),
            Some(*s as i64),
        ),
        SqlType::Boolean => ("tinyint", "tinyint(1)".to_string(), None, Some(1), Some(0)),
        SqlType::Char(n) => ("char", format!("char({n})"), Some(*n as i64), None, None),
        SqlType::Varchar(n) => (
            "varchar",
            format!("varchar({n})"),
            Some(*n as i64),
            None,
            None,
        ),
        SqlType::Text => ("text", "text".to_string(), Some(65535), None, None),
        SqlType::Date => ("date", "date".to_string(), None, None, None),
        SqlType::Time => ("time", "time".to_string(), None, None, None),
        SqlType::Timestamp => ("timestamp", "timestamp".to_string(), None, None, None),
        SqlType::Uuid => ("varchar", "varchar(36)".to_string(), Some(36), None, None),
        SqlType::Json => ("json", "json".to_string(), None, None, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> MySqlInformationSchema {
        MySqlInformationSchema::new(&Database::new("shop".to_string())).expect("catalog")
    }

    #[test]
    fn rewrite_strips_the_qualifier_and_quotes_the_table() {
        let rewritten = schema()
            .rewrite_query(
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'x'",
            )
            .expect("qualified reference");
        assert_eq!(
            rewritten.sql,
            "SELECT TABLE_NAME FROM `TABLES` WHERE TABLE_SCHEMA = 'x'"
        );
        assert!(rewritten.all_tables_known);
    }

    #[test]
    fn rewrite_handles_backticks_and_joins() {
        let rewritten = schema()
            .rewrite_query(
                "SELECT k.COLUMN_NAME FROM `INFORMATION_SCHEMA`.`KEY_COLUMN_USAGE` k \
                 JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS c ON k.CONSTRAINT_NAME = c.CONSTRAINT_NAME",
            )
            .expect("qualified reference");
        assert_eq!(
            rewritten.sql,
            "SELECT k.COLUMN_NAME FROM `KEY_COLUMN_USAGE` k \
             JOIN `TABLE_CONSTRAINTS` c ON k.CONSTRAINT_NAME = c.CONSTRAINT_NAME"
        );
    }

    #[test]
    fn rewrite_flags_tables_the_catalog_does_not_provide() {
        let rewritten = schema()
            .rewrite_query("SELECT * FROM information_schema.ROUTINES")
            .expect("qualified reference");
        assert!(!rewritten.all_tables_known);
    }

    #[test]
    fn rewrite_keeps_literals_and_comments_byte_for_byte() {
        let sql =
            "SELECT 'it''s', 'a\\\\b' /* information_schema.x */ FROM information_schema . TABLES";
        let rewritten = schema().rewrite_query(sql).expect("qualified reference");
        assert_eq!(
            rewritten.sql,
            "SELECT 'it''s', 'a\\\\b' /* information_schema.x */ FROM `TABLES`"
        );
        assert!(rewritten.all_tables_known);
    }

    #[test]
    fn a_name_in_a_string_literal_is_not_a_catalog_reference() {
        assert_eq!(
            schema().rewrite_query("SELECT * FROM notes WHERE body = 'information_schema.tables'"),
            None
        );
    }
}
