use indexmap::IndexMap;
use std::path::Path;
use tracing::{debug, info, warn};

use crate::database::{Column, Database, Table, Value as DbValue};
use crate::yaml::schema::{
    AuthConfig, CurrentTime, DefaultExpr, SqlType, YamlColumn, YamlDatabase,
};
use crate::yaml::value::{YamlNumber, YamlValue};

pub async fn parse_yaml_database(path: &Path) -> crate::Result<(Database, Option<AuthConfig>)> {
    info!("Parsing YAML database from: {}", path.display());

    let content = tokio::fs::read_to_string(path).await?;
    parse_yaml_database_str(&content)
}

/// How database files are read: YAML 1.2 core scalars, so `yes`, `on`, `0777`
/// and `1_000` are strings and only `true`/`false` spellings are booleans.
/// The size caps are lifted because the file is the developer's own test
/// data, which can hold far more rows than a configuration file. Nesting
/// stays capped at the reader's 64 levels, which keeps a debug build inside a
/// 2 MiB thread stack, and the events recorded for alias expansion stay
/// capped, so a hostile file cannot exhaust the stack or expand
/// exponentially. Duplicate keys and unknown `!tags` are errors rather than
/// silently dropped.
fn yaml_options() -> serde_saphyr::Options {
    let mut budget = serde_saphyr::Budget::default();
    budget.max_reader_input_bytes = None;
    budget.max_events = usize::MAX;
    budget.max_nodes = usize::MAX;
    budget.max_total_scalar_bytes = usize::MAX;
    // Test data reuses one anchor across many rows; the cap on recorded alias
    // events still stops exponential expansion.
    budget.enforce_alias_anchor_ratio = false;

    let mut options = serde_saphyr::Options::default();
    options.budget = Some(budget);
    options.strict_booleans = true;
    options.reject_unsupported_tags = true;
    options.leading_zero_numbers_as_strings = true;
    options.underscored_numbers_as_strings = true;
    options.non_finite_float_policy = serde_saphyr::NonFiniteFloatPolicy::PassThrough;
    options
}

/// Refuses a plain integer outside the 64-bit range. The YAML reader turns one
/// into the nearest float, so `18446744073709551617` would load into a DECIMAL
/// column as `18446744073709552000`: a different number than the file holds.
fn reject_wide_integers(content: &str) -> crate::Result<()> {
    use serde_saphyr::granit_parser::{Event, Parser, ScalarStyle};

    for event in Parser::new_from_str(content) {
        let (event, span) =
            event.map_err(|e| crate::YamlBaseError::TypeConversion(e.to_string()))?;
        let Event::Scalar(text, ScalarStyle::Plain, _, None) = event else {
            continue;
        };
        if is_wide_integer(&text) {
            return Err(crate::YamlBaseError::TypeConversion(format!(
                "integer {text} at line {} column {} is outside the 64-bit range; quote it to keep it as text",
                span.start.line(),
                span.start.col() + 1,
            )));
        }
    }
    Ok(())
}

/// Whether a plain scalar is a YAML 1.2 integer (decimal, `0o` octal or `0x`
/// hexadecimal) too wide for 64 bits.
fn is_wide_integer(text: &str) -> bool {
    let wide = |digits: &str, radix: u32| {
        !digits.is_empty()
            && digits.chars().all(|c| c.is_digit(radix))
            && u64::from_str_radix(digits, radix).is_err()
    };
    if let Some(hex) = text.strip_prefix("0x") {
        return wide(hex, 16);
    }
    if let Some(octal) = text.strip_prefix("0o") {
        return wide(octal, 8);
    }
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    // A redundant leading zero keeps the scalar a string (`yaml_options`).
    let is_string = digits.len() > 1 && digits.starts_with('0');
    !is_string
        && !digits.is_empty()
        && digits.bytes().all(|b| b.is_ascii_digit())
        && text.parse::<i64>().is_err()
        && text.parse::<u64>().is_err()
}

/// Builds a database from YAML text: the schema, every row and the auth
/// settings, with the same validation as loading the file.
pub fn parse_yaml_database_str(content: &str) -> crate::Result<(Database, Option<AuthConfig>)> {
    let yaml_db: YamlDatabase = serde_saphyr::from_str_with_options(content, yaml_options())?;
    reject_wide_integers(content)?;

    let auth_config = yaml_db.database.auth.clone();
    let mut database = Database::new(yaml_db.database.name.clone());

    for (table_name, yaml_table) in yaml_db.tables {
        debug!("Parsing table: {}", table_name);

        let mut columns = Vec::new();
        let mut column_map = IndexMap::new();

        for (col_name, type_def) in &yaml_table.columns {
            let yaml_column = YamlColumn::parse(col_name.clone(), type_def)?;
            let sql_type = yaml_column.get_base_type()?;

            let column = Column {
                name: yaml_column.name.clone(),
                sql_type,
                primary_key: yaml_column.is_primary_key,
                nullable: yaml_column.is_nullable,
                unique: yaml_column.is_unique,
                default: yaml_column.default_value.clone(),
                references: yaml_column
                    .references
                    .as_ref()
                    .map(|r| (r.table.clone(), r.column.clone())),
            };

            if yaml_column.references.is_some() {
                info!(
                    "Column '{}' in table '{}' has foreign key reference: {:?}",
                    col_name, table_name, column.references
                );
            }

            column_map.insert(yaml_column.name.clone(), columns.len());
            columns.push(column);
        }

        let mut table = Table::new(table_name.clone(), columns);

        // Rows without a value share one default, evaluated for the first of them.
        let mut defaults: Vec<Option<DbValue>> = vec![None; table.columns.len()];

        // Parse and insert data
        for row_data in yaml_table.data {
            let mut row = Vec::new();

            for (index, column) in table.columns.iter().enumerate() {
                let value = if let Some(yaml_value) = row_data.get(&column.name) {
                    parse_value(yaml_value, &column.sql_type)?
                } else if let Some(default) = &defaults[index] {
                    default.clone()
                } else if let Some(default) = &column.default {
                    let value = column_default(&table_name, column, default)?;
                    defaults[index] = Some(value.clone());
                    value
                } else if column.nullable {
                    DbValue::Null
                } else {
                    return Err(crate::YamlBaseError::Database {
                        message: format!(
                            "Non-nullable column '{}' has no value and no default",
                            column.name
                        ),
                    });
                };
                row.push(value);
            }

            table.insert_row(row)?;
        }

        database.add_table(table)?;
    }

    for table in database.tables.values() {
        for column in &table.columns {
            if let Some((ref_table, ref_column)) = &column.references
                && database.referenced_column(column).is_none()
            {
                warn!(
                    "Column '{}' of table '{}' references {}({}), which does not exist",
                    column.name, table.name, ref_table, ref_column
                );
            }
        }
    }

    info!(
        "Successfully parsed database with {} tables",
        database.tables.len()
    );
    Ok((database, auth_config))
}

/// The first infinite or NaN number in a node. JSON cannot hold one, and
/// serializing it to JSON would quietly write `null` instead.
fn first_non_finite(value: &YamlValue) -> Option<YamlNumber> {
    match value {
        YamlValue::Number(n @ YamlNumber::Float(x)) if !x.is_finite() => Some(*n),
        YamlValue::Sequence(items) => items.iter().find_map(first_non_finite),
        YamlValue::Mapping(entries) => entries
            .iter()
            .find_map(|(k, v)| first_non_finite(k).or_else(|| first_non_finite(v))),
        _ => None,
    }
}

fn parse_value(yaml_value: &YamlValue, sql_type: &SqlType) -> crate::Result<DbValue> {
    use YamlValue as Value;

    match (yaml_value, sql_type) {
        (Value::Null, _) => Ok(DbValue::Null),

        (Value::Bool(b), SqlType::Boolean) => Ok(DbValue::Boolean(*b)),

        (Value::Number(n), SqlType::Integer) => {
            if let Some(i) = n.as_i64() {
                Ok(DbValue::Integer(i))
            } else {
                // Try to parse as float first to check for overflow/scientific notation
                if let Some(f) = n.as_f64() {
                    if f.is_infinite() || f.is_nan() {
                        return Err(crate::YamlBaseError::TypeConversion(format!(
                            "Numeric value {:?} is not a valid finite number",
                            n
                        )));
                    }
                    // `i64::MAX as f64` rounds up to 2^63, one past the range.
                    if f >= i64::MAX as f64 || f < i64::MIN as f64 {
                        return Err(crate::YamlBaseError::TypeConversion(format!(
                            "Numeric value {:?} is too large to fit in an integer (range: {} to {})",
                            n,
                            i64::MIN,
                            i64::MAX
                        )));
                    }
                    if f.fract() != 0.0 {
                        return Err(crate::YamlBaseError::TypeConversion(format!(
                            "Cannot convert decimal value {:?} to integer",
                            n
                        )));
                    }
                    Ok(DbValue::Integer(f as i64))
                } else {
                    Err(crate::YamlBaseError::TypeConversion(format!(
                        "Cannot convert {:?} to integer - invalid numeric format",
                        n
                    )))
                }
            }
        }

        (Value::Number(n), SqlType::Float) => {
            if let Some(f) = n.as_f64() {
                if f.is_infinite() || f.is_nan() {
                    return Err(crate::YamlBaseError::TypeConversion(format!(
                        "Numeric value {:?} is not a valid finite number",
                        n
                    )));
                }
                // Check if the value is too large/small for f32
                if f.is_finite() && (f > f32::MAX as f64 || f < f32::MIN as f64) {
                    return Err(crate::YamlBaseError::TypeConversion(format!(
                        "Numeric value {:?} is out of range for float (32-bit)",
                        n
                    )));
                }
                Ok(DbValue::Float(f as f32))
            } else {
                Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot convert {:?} to float - invalid numeric format",
                    n
                )))
            }
        }

        (Value::Number(n), SqlType::Double) => {
            if let Some(f) = n.as_f64() {
                if f.is_infinite() || f.is_nan() {
                    return Err(crate::YamlBaseError::TypeConversion(format!(
                        "Numeric value {:?} is not a valid finite number",
                        n
                    )));
                }
                Ok(DbValue::Double(f))
            } else {
                Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot convert {:?} to double - invalid numeric format",
                    n
                )))
            }
        }

        (Value::Number(n), SqlType::Decimal(_, _)) => {
            let s = n.to_string();
            match s.parse::<rust_decimal::Decimal>() {
                Ok(d) => Ok(DbValue::Decimal(d)),
                Err(_) => Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot convert {:?} to decimal",
                    n
                ))),
            }
        }

        (Value::String(s), SqlType::Integer) => {
            // Support string-to-integer conversion for type coercion
            match s.parse::<i64>() {
                Ok(i) => Ok(DbValue::Integer(i)),
                Err(_) => Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot convert string '{}' to integer",
                    s
                ))),
            }
        }
        (Value::String(s), SqlType::Decimal(_, _)) => {
            // Support string-to-decimal conversion
            match s.parse::<rust_decimal::Decimal>() {
                Ok(d) => Ok(DbValue::Decimal(d)),
                Err(_) => Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot convert string '{}' to decimal",
                    s
                ))),
            }
        }
        (Value::String(s), SqlType::Float) => {
            // Support string-to-float conversion
            match s.parse::<f32>() {
                Ok(f) if f.is_finite() => Ok(DbValue::Float(f)),
                _ => Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot convert string '{}' to float",
                    s
                ))),
            }
        }
        (Value::String(s), SqlType::Double) => {
            // Support string-to-double conversion
            match s.parse::<f64>() {
                Ok(f) if f.is_finite() => Ok(DbValue::Double(f)),
                _ => Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot convert string '{}' to double",
                    s
                ))),
            }
        }
        (Value::String(s), SqlType::Char(_) | SqlType::Varchar(_) | SqlType::Text) => {
            Ok(DbValue::Text(s.clone()))
        }

        (Value::String(s), SqlType::Timestamp) => {
            match chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S") {
                Ok(dt) => Ok(DbValue::Timestamp(dt)),
                Err(_) => {
                    // Try ISO format
                    match chrono::DateTime::parse_from_rfc3339(s) {
                        Ok(dt) => Ok(DbValue::Timestamp(dt.naive_local())),
                        Err(_) => Err(crate::YamlBaseError::TypeConversion(format!(
                            "Cannot parse timestamp: {}",
                            s
                        ))),
                    }
                }
            }
        }

        (Value::String(s), SqlType::Date) => match validate_and_parse_date(s) {
            Ok(d) => Ok(DbValue::Date(d)),
            Err(e) => Err(crate::YamlBaseError::TypeConversion(e)),
        },

        (Value::String(s), SqlType::Time) => {
            match chrono::NaiveTime::parse_from_str(s, "%H:%M:%S") {
                Ok(t) => Ok(DbValue::Time(t)),
                Err(_) => Err(crate::YamlBaseError::TypeConversion(format!(
                    "Cannot parse time: {}",
                    s
                ))),
            }
        }

        (Value::String(s), SqlType::Uuid) => match uuid::Uuid::parse_str(s) {
            Ok(u) => Ok(DbValue::Uuid(u)),
            Err(_) => Err(crate::YamlBaseError::TypeConversion(format!(
                "Cannot parse UUID: {}",
                s
            ))),
        },

        (Value::Mapping(_) | Value::Sequence(_), SqlType::Json) => {
            if let Some(n) = first_non_finite(yaml_value) {
                return Err(crate::YamlBaseError::TypeConversion(format!(
                    "JSON has no value for the number {n}; quote it to keep it as text"
                )));
            }
            let json_str = serde_json::to_string(yaml_value).map_err(|e| {
                crate::YamlBaseError::TypeConversion(format!("Cannot convert to JSON: {}", e))
            })?;
            Ok(DbValue::Json(serde_json::from_str(&json_str).map_err(
                |e| crate::YamlBaseError::TypeConversion(format!("Invalid JSON structure: {}", e)),
            )?))
        }

        _ => Err(crate::YamlBaseError::TypeConversion(format!(
            "Cannot convert {:?} to {:?}",
            yaml_value, sql_type
        ))),
    }
}

/// The value a row gets for a column it leaves out. A default that cannot be
/// evaluated is an error for a NOT NULL column and NULL for any other.
fn column_default(table: &str, column: &Column, default: &str) -> crate::Result<DbValue> {
    match parse_default_value(default, &column.sql_type) {
        Err(error) if column.nullable => {
            warn!(
                "Using NULL for column '{}' of table '{}': its default {} cannot be used: {}",
                column.name, table, default, error
            );
            Ok(DbValue::Null)
        }
        Err(error) => Err(crate::YamlBaseError::TypeConversion(format!(
            "Column '{}' of table '{}' has an invalid default {}: {}",
            column.name, table, default, error
        ))),
        value => value,
    }
}

/// Evaluates a default as written in the column definition.
fn parse_default_value(default: &str, sql_type: &SqlType) -> crate::Result<DbValue> {
    let text = match DefaultExpr::parse(default) {
        DefaultExpr::Null => return Ok(DbValue::Null),
        DefaultExpr::CurrentTime(wanted) => return current_time(sql_type, &wanted),
        DefaultExpr::Unsupported => {
            return Err(crate::YamlBaseError::TypeConversion(
                "the expression is not supported".to_string(),
            ));
        }
        DefaultExpr::Word(word) if *sql_type == SqlType::Integer => {
            match word.to_uppercase().as_str() {
                "TRUE" => return Ok(DbValue::Integer(1)),
                "FALSE" => return Ok(DbValue::Integer(0)),
                _ => word,
            }
        }
        DefaultExpr::Text(text) | DefaultExpr::Word(text) => text,
    };
    match sql_type {
        SqlType::Boolean => match text.to_lowercase().as_str() {
            "true" | "t" | "1" => Ok(DbValue::Boolean(true)),
            "false" | "f" | "0" => Ok(DbValue::Boolean(false)),
            _ => Err(crate::YamlBaseError::TypeConversion(format!(
                "Invalid boolean: {}",
                text
            ))),
        },
        SqlType::Json => serde_json::from_str(&text)
            .map(DbValue::Json)
            .map_err(|e| crate::YamlBaseError::TypeConversion(format!("Invalid JSON: {}", e))),
        _ => parse_value(&YamlValue::String(text), sql_type),
    }
}

/// The current local time as a value of `sql_type`.
fn current_time(sql_type: &SqlType, wanted: &CurrentTime) -> crate::Result<DbValue> {
    let now = chrono::Local::now().naive_local();
    let value = match wanted {
        CurrentTime::Timestamp => DbValue::Timestamp(now),
        CurrentTime::Date => DbValue::Date(now.date()),
        CurrentTime::Time => DbValue::Time(now.time()),
    };
    match (sql_type, wanted) {
        (SqlType::Char(_) | SqlType::Varchar(_) | SqlType::Text, _) => {
            Ok(DbValue::Text(value.to_string()))
        }
        (SqlType::Timestamp, CurrentTime::Timestamp)
        | (SqlType::Date, CurrentTime::Date)
        | (SqlType::Time, CurrentTime::Time) => Ok(value),
        (SqlType::Timestamp, CurrentTime::Date) => Ok(DbValue::Timestamp(
            now.date().and_time(chrono::NaiveTime::MIN),
        )),
        (SqlType::Date, CurrentTime::Timestamp) => Ok(DbValue::Date(now.date())),
        (SqlType::Time, CurrentTime::Timestamp) => Ok(DbValue::Time(now.time())),
        _ => Err(crate::YamlBaseError::TypeConversion(format!(
            "it does not give a value of type {:?}",
            sql_type
        ))),
    }
}

/// Validates and parses a date string with comprehensive error messages
fn validate_and_parse_date(s: &str) -> Result<chrono::NaiveDate, String> {
    // First try standard parsing
    match chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        Ok(d) => Ok(d),
        Err(_) => {
            // Provide more specific error messages
            if s.len() != 10 {
                return Err(format!(
                    "Invalid date format '{}'. Expected format: YYYY-MM-DD",
                    s
                ));
            }

            let parts: Vec<&str> = s.split('-').collect();
            if parts.len() != 3 {
                return Err(format!(
                    "Invalid date format '{}'. Expected format: YYYY-MM-DD",
                    s
                ));
            }

            // Validate individual components
            let year = parts[0]
                .parse::<i32>()
                .map_err(|_| format!("Invalid year '{}' in date '{}'", parts[0], s))?;

            let month = parts[1]
                .parse::<u32>()
                .map_err(|_| format!("Invalid month '{}' in date '{}'", parts[1], s))?;

            let day = parts[2]
                .parse::<u32>()
                .map_err(|_| format!("Invalid day '{}' in date '{}'", parts[2], s))?;

            // Check valid ranges
            if !(1..=9999).contains(&year) {
                return Err(format!(
                    "Year {} is out of valid range (1-9999) in date '{}'",
                    year, s
                ));
            }

            if !(1..=12).contains(&month) {
                return Err(format!(
                    "Month {} is out of valid range (1-12) in date '{}'",
                    month, s
                ));
            }

            if !(1..=31).contains(&day) {
                return Err(format!(
                    "Day {} is out of valid range (1-31) in date '{}'",
                    day, s
                ));
            }

            // Check for specific invalid dates like February 30th
            if month == 2 {
                let is_leap_year = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
                let max_feb_days = if is_leap_year { 29 } else { 28 };
                if day > max_feb_days {
                    return Err(format!(
                        "February {} does not exist in year {} (maximum is {})",
                        day, year, max_feb_days
                    ));
                }
            }

            // Check for months with only 30 days
            if [4, 6, 9, 11].contains(&month) && day > 30 {
                return Err(format!(
                    "Month {} only has 30 days, but day {} was specified in date '{}'",
                    month, day, s
                ));
            }

            // If we get here, try one more time with chrono
            chrono::NaiveDate::from_ymd_opt(year, month, day)
                .ok_or_else(|| format!("Invalid date '{}' - date does not exist", s))
        }
    }
}
