use crate::yaml::value::YamlValue;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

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
        let type_def_upper = type_def.to_uppercase();
        let parts: Vec<&str> = type_def_upper.split_whitespace().collect();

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
        while i < parts.len() {
            match parts[i] {
                "PRIMARY" if i + 1 < parts.len() && parts[i + 1] == "KEY" => {
                    column.is_primary_key = true;
                    column.is_nullable = false;
                    i += 2;
                }
                "NOT" if i + 1 < parts.len() && parts[i + 1] == "NULL" => {
                    column.is_nullable = false;
                    i += 2;
                }
                "NULL" => {
                    column.is_nullable = true;
                    i += 1;
                }
                "UNIQUE" => {
                    column.is_unique = true;
                    i += 1;
                }
                "DEFAULT" if i + 1 < parts.len() => {
                    if i + 2 < parts.len() && parts[i + 1] == "CURRENT_TIMESTAMP" {
                        column.default_value = Some("CURRENT_TIMESTAMP".to_string());
                        i += 2;
                    } else {
                        let words = default_words(&parts[i + 1..]);
                        column.default_value = Some(parts[i + 1..i + 1 + words].join(" "));
                        i += 1 + words;
                    }
                }
                "REFERENCES" if i + 1 < parts.len() => {
                    let clause = parts[i + 1..].join(" ");
                    let (reference, rest) = parse_reference(&column.name, &clause)?;
                    tracing::debug!("Parsed reference: {:?}", reference);
                    column.references = reference;
                    i = parts.len() - rest.split_whitespace().count();
                }
                _ => i += 1,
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

/// How many words the default value at the start of `words` takes: all words up
/// to the closing quote if it is a quoted string, otherwise one.
fn default_words(words: &[&str]) -> usize {
    if !words[0].starts_with('\'') {
        return 1;
    }
    // A quote inside the string is doubled, so the string is complete once the
    // number of quotes is even.
    let mut quotes = 0;
    for (index, word) in words.iter().enumerate() {
        quotes += word.matches('\'').count();
        if quotes % 2 == 0 {
            return index + 1;
        }
    }
    1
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
