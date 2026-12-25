//! The keys and defaults of a schema, in the form database clients ask for.

use super::{Column, Database, Table};
use crate::yaml::schema::{DefaultExpr, SqlType};

/// A key declared by the database file, with the names it uses resolved.
#[derive(Debug, Clone)]
pub(crate) struct Constraint {
    pub name: String,
    pub table: String,
    /// Position of the table in the database.
    pub table_index: usize,
    pub columns: Vec<String>,
    /// Positions of `columns` in the table.
    pub column_indexes: Vec<usize>,
    pub kind: ConstraintKind,
}

#[derive(Debug, Clone)]
pub(crate) enum ConstraintKind {
    PrimaryKey,
    Unique,
    ForeignKey {
        table: String,
        table_index: usize,
        column: String,
        column_index: usize,
    },
}

impl Constraint {
    /// The constraint as PostgreSQL's `pg_get_constraintdef` writes it.
    pub fn definition(&self) -> String {
        let columns: Vec<String> = self.columns.iter().map(|c| quote_identifier(c)).collect();
        let columns = columns.join(", ");
        match &self.kind {
            ConstraintKind::PrimaryKey => format!("PRIMARY KEY ({columns})"),
            ConstraintKind::Unique => format!("UNIQUE ({columns})"),
            ConstraintKind::ForeignKey { table, column, .. } => format!(
                "FOREIGN KEY ({columns}) REFERENCES {}({})",
                quote_identifier(table),
                quote_identifier(column)
            ),
        }
    }
}

impl Database {
    /// Every key in the database, table by table. The names are the ones
    /// PostgreSQL gives to unnamed constraints.
    pub(crate) fn constraints(&self) -> Vec<Constraint> {
        let mut constraints = Vec::new();
        for (table_index, table) in self.tables.values().enumerate() {
            let mut add = |name: String, column_indexes: Vec<usize>, kind| {
                constraints.push(Constraint {
                    name,
                    table: table.name.clone(),
                    table_index,
                    columns: column_indexes
                        .iter()
                        .map(|&index| table.columns[index].name.clone())
                        .collect(),
                    column_indexes,
                    kind,
                });
            };
            let columns = || table.columns.iter().enumerate();

            let primary: Vec<usize> = columns()
                .filter(|(_, column)| column.primary_key)
                .map(|(index, _)| index)
                .collect();
            if !primary.is_empty() {
                let name = format!("{}_pkey", table.name);
                add(name, primary, ConstraintKind::PrimaryKey);
            }
            for (index, column) in columns().filter(|(_, c)| c.unique && !c.primary_key) {
                let name = format!("{}_{}_key", table.name, column.name);
                add(name, vec![index], ConstraintKind::Unique);
            }
            for (index, column) in columns() {
                if let Some((target_index, target, column_index)) = self.referenced_column(column) {
                    let kind = ConstraintKind::ForeignKey {
                        table: target.name.clone(),
                        table_index: target_index,
                        column: target.columns[column_index].name.clone(),
                        column_index,
                    };
                    let name = format!("{}_{}_fkey", table.name, column.name);
                    add(name, vec![index], kind);
                }
            }
        }
        constraints
    }

    /// The table and column a foreign key column points to, with their
    /// positions, or `None` if it has no foreign key or its target is missing.
    pub(crate) fn referenced_column(&self, column: &Column) -> Option<(usize, &Table, usize)> {
        let (table_name, column_name) = column.references.as_ref()?;
        let name = &self.get_table(table_name)?.name;
        let (table_index, _, table) = self.tables.get_full(name)?;
        let column_index = table.columns.iter().position(|c| c.name == *column_name);
        let column_index = column_index.or_else(|| {
            let wanted = column_name.to_lowercase();
            table
                .columns
                .iter()
                .position(|c| c.name.to_lowercase() == wanted)
        })?;
        Some((table_index, table, column_index))
    }
}

impl Column {
    /// The default as PostgreSQL shows it: `'new'::text`, `5`, `now()`.
    pub(crate) fn postgres_default(&self) -> Option<String> {
        let written = self.default.as_deref()?;
        let text = match DefaultExpr::parse(written) {
            DefaultExpr::Null => return None,
            DefaultExpr::Text(text) => text,
            DefaultExpr::Word(word) if self.is_text() => word,
            _ => return Some(written.to_string()),
        };
        let sql_type = match self.sql_type {
            SqlType::Integer => "integer",
            SqlType::BigInt => "bigint",
            SqlType::Char(_) => "bpchar",
            SqlType::Varchar(_) => "character varying",
            SqlType::Text => "text",
            SqlType::Timestamp => "timestamp without time zone",
            SqlType::Date => "date",
            SqlType::Time => "time without time zone",
            SqlType::Boolean => "boolean",
            SqlType::Decimal(..) => "numeric",
            SqlType::Float => "real",
            SqlType::Double => "double precision",
            SqlType::Uuid => "uuid",
            SqlType::Json => "json",
        };
        Some(format!("{}::{sql_type}", quote_text(&text)))
    }

    /// The default as MySQL shows it in `COLUMN_DEFAULT`: the bare value.
    pub(crate) fn mysql_default(&self) -> Option<String> {
        let written = self.default.as_deref()?;
        let value = match DefaultExpr::parse(written) {
            DefaultExpr::Null => return None,
            DefaultExpr::Text(text) => text,
            _ => written.to_string(),
        };
        if self.sql_type == SqlType::Boolean {
            match value.to_lowercase().as_str() {
                "true" | "t" => return Some("1".to_string()),
                "false" | "f" => return Some("0".to_string()),
                _ => {}
            }
        }
        Some(value)
    }

    /// The `DEFAULT` clause of MySQL's `SHOW CREATE TABLE`.
    pub(crate) fn mysql_default_clause(&self) -> Option<String> {
        let Some(value) = self.mysql_default() else {
            return self.nullable.then(|| "DEFAULT NULL".to_string());
        };
        let is_expression = matches!(
            self.default.as_deref().map(DefaultExpr::parse),
            Some(DefaultExpr::CurrentTime(..) | DefaultExpr::Unsupported)
        );
        Some(if is_expression {
            format!("DEFAULT {value}")
        } else {
            format!("DEFAULT {}", quote_text(&value))
        })
    }

    fn is_text(&self) -> bool {
        matches!(
            self.sql_type,
            SqlType::Char(_) | SqlType::Varchar(_) | SqlType::Text
        )
    }
}

fn quote_text(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Quotes a name that PostgreSQL would otherwise fold or reject.
fn quote_identifier(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}
