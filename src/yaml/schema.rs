use crate::yaml::value::YamlValue;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::ops::Range;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YamlDatabase {
    pub database: DatabaseInfo,
    #[serde(deserialize_with = "null_as_empty")]
    pub tables: IndexMap<String, YamlTable>,
}

/// Reads a key written with no value (`columns:`) as an empty collection.
fn null_as_empty<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Reads the rows of `data:`, where a row written as a bare `-` has no
/// values, so each of its columns takes its default or NULL.
fn rows<'de, D>(deserializer: D) -> Result<Vec<IndexMap<String, YamlValue>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let rows: Vec<Option<IndexMap<String, YamlValue>>> = null_as_empty(deserializer)?;
    Ok(rows.into_iter().map(Option::unwrap_or_default).collect())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseInfo {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YamlTable {
    #[serde(deserialize_with = "null_as_empty")]
    pub columns: IndexMap<String, String>,
    #[serde(default, deserialize_with = "rows")]
    pub data: Vec<IndexMap<String, YamlValue>>,
}

#[derive(Debug, Clone)]
pub struct YamlColumn {
    pub name: String,
    pub type_def: String,
    pub is_primary_key: bool,
    pub is_nullable: bool,
    pub is_unique: bool,
    /// The default as written in the definition, quotes included.
    pub default_value: Option<String>,
    pub references: Option<ForeignKeyRef>,
}

#[derive(Debug, Clone)]
pub struct ForeignKeyRef {
    pub table: String,
    pub column: String,
}

impl YamlColumn {
    pub fn parse(name: String, type_def: &str) -> crate::Result<Self> {
        let words = split_words(type_def);
        let word = |i: usize| words.get(i).map_or("", |range| &type_def[range.clone()]);
        let is = |i: usize, keyword: &str| word(i).eq_ignore_ascii_case(keyword);

        let mut column = YamlColumn {
            name,
            type_def: type_def.to_string(),
            is_primary_key: false,
            is_nullable: true,
            is_unique: false,
            default_value: None,
            references: None,
        };

        let mut i = 0;
        while i < words.len() {
            if is(i, "PRIMARY") && is(i + 1, "KEY") {
                column.is_primary_key = true;
                column.is_nullable = false;
                i += 2;
            } else if is(i, "NOT") && is(i + 1, "NULL") {
                column.is_nullable = false;
                i += 2;
            } else if is(i, "NULL") {
                column.is_nullable = true;
                i += 1;
            } else if is(i, "UNIQUE") {
                column.is_unique = true;
                i += 1;
            } else if is(i, "DEFAULT") && i + 1 < words.len() {
                let start = words[i + 1].start;
                i += 2;
                // An operator or parenthesis continues the expression up to the
                // next clause of the definition.
                if word(i).starts_with(|c: char| "+-*/%|&#^<>=!~:([".contains(c)) || is(i, "AT") {
                    while i < words.len() && !CLAUSES.iter().any(|clause| is(i, clause)) {
                        i += 1;
                    }
                }
                column.default_value = Some(type_def[start..words[i - 1].end].to_string());
            } else if is(i, "REFERENCES") && i + 1 < words.len() {
                let clause = &type_def[words[i + 1].start..];
                let (reference, rest) = parse_reference(&column.name, clause)?;
                tracing::debug!("Parsed reference: {:?}", reference);
                column.references = reference;
                let rest_start = type_def.len() - rest.len();
                i = words.partition_point(|range| range.start < rest_start);
            } else {
                i += 1;
            }
        }

        Ok(column)
    }

    pub fn get_base_type(&self) -> crate::Result<SqlType> {
        let (name, params) = split_type_name(&self.type_def)?;
        let name = name.as_str();

        let sql_type = match name {
            "INTEGER" | "INT" | "BIGINT" | "SMALLINT" => SqlType::Integer,
            s if s.starts_with("CHAR") && !s.starts_with("CHARACTER") => {
                SqlType::Char(parse_size(name, params.as_deref())?.unwrap_or(1))
            }
            s if s.starts_with("VARCHAR") => {
                SqlType::Varchar(parse_size(name, params.as_deref())?.unwrap_or(255))
            }
            s if s.starts_with("DECIMAL") || s.starts_with("NUMERIC") => {
                let (precision, scale) =
                    parse_decimal_params(name, params.as_deref())?.unwrap_or((10, 2));
                SqlType::Decimal(precision, scale)
            }
            "TEXT" | "CLOB" => SqlType::Text,
            "TIMESTAMP" | "DATETIME" => SqlType::Timestamp,
            "DATE" => SqlType::Date,
            "TIME" => SqlType::Time,
            "BOOLEAN" | "BOOL" => SqlType::Boolean,
            "FLOAT" | "REAL" => SqlType::Float,
            "DOUBLE" => SqlType::Double,
            "UUID" => SqlType::Uuid,
            "JSON" | "JSONB" => SqlType::Json,
            _ => {
                return Err(crate::YamlBaseError::TypeConversion(format!(
                    "Unknown SQL type: {}",
                    name
                )));
            }
        };

        if params.is_some()
            && !matches!(
                sql_type,
                SqlType::Char(_) | SqlType::Varchar(_) | SqlType::Decimal(..)
            )
        {
            return Err(invalid_type(name, "takes no parameters"));
        }
        Ok(sql_type)
    }
}

/// Splits a column definition at whitespace, keeping a quoted string (in which
/// a quote is written twice) in one piece. A quote that is never closed does not
/// hold anything together.
fn split_words(text: &str) -> Vec<Range<usize>> {
    let mut words = Vec::new();
    let mut start = 0;
    loop {
        let rest = &text[start..];
        start += rest.len() - rest.trim_start().len();
        let rest = &text[start..];
        if rest.is_empty() {
            return words;
        }
        let mut in_string = false;
        let end = rest.find(|c: char| {
            in_string ^= c == '\'';
            !in_string && c.is_whitespace()
        });
        let length = match end {
            None if in_string => rest.find(char::is_whitespace).unwrap_or(rest.len()),
            end => end.unwrap_or(rest.len()),
        };
        words.push(start..start + length);
        start += length;
    }
}

/// The words that start a clause of a column definition.
const CLAUSES: [&str; 11] = [
    "AUTO_INCREMENT",
    "CHECK",
    "COLLATE",
    "COMMENT",
    "CONSTRAINT",
    "NOT",
    "NULL",
    "ON",
    "PRIMARY",
    "REFERENCES",
    "UNIQUE",
];

/// The current time as `DEFAULT` can ask for it.
#[derive(Debug, PartialEq)]
pub(crate) enum CurrentTime {
    Timestamp,
    Date,
    Time,
}

/// What the text after `DEFAULT` stands for.
#[derive(Debug, PartialEq)]
pub(crate) enum DefaultExpr {
    Null,
    /// A quoted string, without its quotes.
    Text(String),
    CurrentTime(CurrentTime),
    /// A number, `TRUE`, `FALSE` or an unquoted word.
    Word(String),
    /// Any other expression, such as a function call.
    Unsupported,
}

impl DefaultExpr {
    pub fn parse(written: &str) -> Self {
        if let Some(inner) = written
            .strip_prefix('\'')
            .and_then(|rest| rest.strip_suffix('\''))
            && !inner.replace("''", "").contains('\'')
        {
            return Self::Text(inner.replace("''", "'"));
        }
        // `NOW()` and `CURRENT_TIMESTAMP(6)` have parentheses that change nothing.
        let upper = written.to_uppercase();
        let name = match upper.split_once('(') {
            Some((name, argument)) if argument.find(['(', ')']) == Some(argument.len() - 1) => {
                name.trim_end()
            }
            _ => upper.as_str(),
        };
        match name {
            "NULL" => Self::Null,
            "CURRENT_TIMESTAMP" | "LOCALTIMESTAMP" | "NOW" => {
                Self::CurrentTime(CurrentTime::Timestamp)
            }
            "CURRENT_DATE" | "CURDATE" => Self::CurrentTime(CurrentTime::Date),
            "CURRENT_TIME" | "LOCALTIME" | "CURTIME" => Self::CurrentTime(CurrentTime::Time),
            _ if written.contains(|c: char| "('".contains(c) || c.is_whitespace()) => {
                Self::Unsupported
            }
            _ => Self::Word(written.to_string()),
        }
    }
}

/// Reads `table(column)`, with whitespace allowed around the parentheses, from
/// the text after REFERENCES and returns it with the text that follows it. A
/// table without a column gives no reference.
fn parse_reference<'a>(
    column_name: &str,
    clause: &'a str,
) -> crate::Result<(Option<ForeignKeyRef>, &'a str)> {
    let invalid = |problem: &str| {
        crate::YamlBaseError::TypeConversion(format!(
            "Column '{column_name}' has an invalid REFERENCES clause '{clause}': {problem}"
        ))
    };

    let table_end = clause
        .find(|c: char| c == '(' || c == ')' || c.is_whitespace())
        .unwrap_or(clause.len());
    let (table, rest) = clause.split_at(table_end);
    let rest = rest.trim_start();

    if table.is_empty() {
        return Err(invalid("the table name is missing"));
    }
    if rest.starts_with(')') {
        return Err(invalid("unmatched ')'"));
    }
    let Some(inner) = rest.strip_prefix('(') else {
        return Ok((None, rest));
    };
    let Some((referenced, rest)) = inner.split_once(')') else {
        return Err(invalid("unclosed '('"));
    };
    let referenced = referenced.trim();
    let rest = rest.trim_start();
    if referenced.is_empty() || referenced.contains(['(', ',']) || rest.starts_with(['(', ')']) {
        return Err(invalid("expected one column name in parentheses"));
    }

    let reference = ForeignKeyRef {
        table: table.to_string(),
        column: referenced.to_string(),
    };
    Ok((Some(reference), rest))
}

/// Splits a column type definition into its upper-cased name and the text
/// inside the parentheses that follow the name, if any. The rest of the
/// definition (constraints, references) is ignored here.
fn split_type_name(type_def: &str) -> crate::Result<(String, Option<String>)> {
    let upper = type_def.trim().to_uppercase();
    let name_end = upper
        .find(|c: char| c == '(' || c == ')' || c.is_whitespace())
        .unwrap_or(upper.len());
    let name = upper[..name_end].to_string();
    let rest = upper[name_end..].trim_start();

    if rest.starts_with(')') {
        return Err(invalid_type(&name, "has an unmatched ')'"));
    }
    let Some(inner) = rest.strip_prefix('(') else {
        return Ok((name, None));
    };
    let Some(close) = inner.find(')') else {
        return Err(invalid_type(&name, "has an unclosed '('"));
    };
    Ok((name, Some(inner[..close].to_string())))
}

fn parse_size(name: &str, params: Option<&str>) -> crate::Result<Option<usize>> {
    params
        .map(|p| {
            p.trim()
                .parse()
                .map_err(|_| invalid_type(name, &format!("has an invalid size '{}'", p)))
        })
        .transpose()
}

fn parse_decimal_params(name: &str, params: Option<&str>) -> crate::Result<Option<(u32, u32)>> {
    let Some(params) = params else {
        return Ok(None);
    };
    let invalid = || {
        invalid_type(
            name,
            &format!("has invalid precision and scale '{}'", params),
        )
    };
    let parts = params
        .split(',')
        .map(|part| part.trim().parse::<u32>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid())?;
    match parts[..] {
        [precision] => Ok(Some((precision, 0))),
        [precision, scale] => Ok(Some((precision, scale))),
        _ => Err(invalid()),
    }
}

fn invalid_type(name: &str, problem: &str) -> crate::YamlBaseError {
    crate::YamlBaseError::TypeConversion(format!("Column type {} {}", name, problem))
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlType {
    Integer,
    BigInt, // For i64 values like COUNT(*)
    Char(usize),
    Varchar(usize),
    Text,
    Timestamp,
    Date,
    Time,
    Boolean,
    Decimal(u32, u32), // precision, scale
    Float,
    Double,
    Uuid,
    Json,
}
