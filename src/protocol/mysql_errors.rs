//! Mapping from yamlbase errors to MySQL error codes and SQLSTATE values.

use crate::YamlBaseError;

const ER_UNKNOWN_ERROR: u16 = 1105;
const ER_PARSE_ERROR: u16 = 1064;
const ER_BAD_FIELD_ERROR: u16 = 1054;
const ER_NO_SUCH_TABLE: u16 = 1146;
const ER_NOT_SUPPORTED_YET: u16 = 1235;

/// A MySQL error packet payload: code, SQLSTATE and message.
#[derive(Debug, PartialEq, Eq)]
pub struct MySqlError {
    pub code: u16,
    pub sql_state: &'static str,
    pub message: String,
}

/// Maps an error raised while handling a query to the MySQL error a real
/// server would report for the same condition.
pub fn mysql_error_for(error: &YamlBaseError) -> MySqlError {
    let message = error.to_string();
    let (code, sql_state) = match error {
        YamlBaseError::SqlParse(_) => (ER_PARSE_ERROR, "42000"),
        YamlBaseError::TableNotFound(_) => (ER_NO_SUCH_TABLE, "42S02"),
        YamlBaseError::ColumnNotFound(_) => (ER_BAD_FIELD_ERROR, "42S22"),
        YamlBaseError::NotImplemented(_) => (ER_NOT_SUPPORTED_YET, "42000"),
        YamlBaseError::Database { message: detail } => classify_database_message(detail),
        _ => (ER_UNKNOWN_ERROR, "HY000"),
    };
    MySqlError {
        code,
        sql_state,
        message,
    }
}

/// The executor reports missing tables and columns as `Database` errors whose
/// message names the missing object.
fn classify_database_message(detail: &str) -> (u16, &'static str) {
    if detail.ends_with("' not found") || detail.contains("' not found in ") {
        if detail.starts_with("Column ") {
            return (ER_BAD_FIELD_ERROR, "42S22");
        }
        if detail.starts_with("Table ") || detail.starts_with("Derived table ") {
            return (ER_NO_SUCH_TABLE, "42S02");
        }
    }
    (ER_UNKNOWN_ERROR, "HY000")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db(message: &str) -> YamlBaseError {
        YamlBaseError::Database {
            message: message.to_string(),
        }
    }

    #[test]
    fn missing_table_maps_to_1146() {
        let e = mysql_error_for(&db("Table 'orders' not found"));
        assert_eq!((e.code, e.sql_state), (1146, "42S02"));
    }

    #[test]
    fn missing_column_maps_to_1054() {
        let e = mysql_error_for(&db("Column 'x' not found"));
        assert_eq!((e.code, e.sql_state), (1054, "42S22"));
        let e = mysql_error_for(&db("Column 't.x' not found in table"));
        assert_eq!((e.code, e.sql_state), (1054, "42S22"));
    }

    #[test]
    fn not_implemented_maps_to_1235() {
        let e = mysql_error_for(&YamlBaseError::NotImplemented("nope".into()));
        assert_eq!((e.code, e.sql_state), (1235, "42000"));
    }

    #[test]
    fn parse_error_maps_to_1064() {
        let err = sqlparser::parser::ParserError::ParserError("bad".into());
        let e = mysql_error_for(&YamlBaseError::SqlParse(err));
        assert_eq!((e.code, e.sql_state), (1064, "42000"));
    }

    #[test]
    fn other_database_errors_map_to_generic_error() {
        let e = mysql_error_for(&db("division by zero"));
        assert_eq!((e.code, e.sql_state), (1105, "HY000"));
    }
}
