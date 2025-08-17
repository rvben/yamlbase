// Error context module for enhanced error messages
#![allow(clippy::collapsible_if)]

use std::fmt;

/// Enhanced error with SQL context and suggestions
#[derive(Debug, Clone)]
pub struct SqlErrorContext {
    pub query: String,
    pub error_position: Option<usize>,
    pub error_line: usize,
    pub error_column: usize,
    pub suggestion: Option<String>,
    pub available_tables: Vec<String>,
    pub available_columns: Vec<String>,
}

impl SqlErrorContext {
    /// Create error context from a query and error message
    pub fn from_query(query: &str, error: &str) -> Self {
        let (line, column, position) = Self::find_error_position(query, error);

        Self {
            query: query.to_string(),
            error_position: position,
            error_line: line,
            error_column: column,
            suggestion: Self::generate_suggestion(error, query),
            available_tables: Vec::new(),
            available_columns: Vec::new(),
        }
    }

    /// Find the position of an error in the query
    fn find_error_position(query: &str, error: &str) -> (usize, usize, Option<usize>) {
        // Try to extract table/column names from error
        let error_lower = error.to_lowercase();

        // Common patterns in error messages
        let patterns = [
            "table '",
            "column '",
            "field '",
            "unknown ",
            "invalid ",
            "cannot find ",
            "no such ",
            "undefined ",
        ];

        for pattern in patterns {
            if let Some(start) = error_lower.find(pattern) {
                if let Some(name_start) = error[start..].find('\'') {
                    if let Some(name_end) = error[start + name_start + 1..].find('\'') {
                        let name =
                            &error[start + name_start + 1..start + name_start + 1 + name_end];

                        // Find this name in the query
                        if let Some(pos) = query.to_lowercase().find(&name.to_lowercase()) {
                            let (line, col) = Self::position_to_line_col(query, pos);
                            return (line, col, Some(pos));
                        }
                    }
                }
            }
        }

        // Default to first line
        (1, 1, None)
    }

    /// Convert byte position to line and column
    fn position_to_line_col(text: &str, pos: usize) -> (usize, usize) {
        let mut line = 1;
        let mut col = 1;

        for (i, ch) in text.chars().enumerate() {
            if i >= pos {
                break;
            }
            if ch == '\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
        }

        (line, col)
    }

    /// Generate helpful suggestions based on the error
    fn generate_suggestion(error: &str, query: &str) -> Option<String> {
        let error_lower = error.to_lowercase();
        let query_lower = query.to_lowercase();

        // Table not found
        if error_lower.contains("table") && error_lower.contains("not found") {
            return Some("Check available tables with: SHOW TABLES".to_string());
        }

        // Column not found
        if error_lower.contains("column")
            && (error_lower.contains("not found") || error_lower.contains("unknown"))
        {
            return Some("Check table schema with: DESCRIBE table_name".to_string());
        }

        // Syntax errors
        if error_lower.contains("syntax") {
            if query_lower.contains("form ") {
                return Some("Did you mean 'FROM' instead of 'FORM'?".to_string());
            }
            if query_lower.contains("selct") || query_lower.contains("slect") {
                return Some("Did you mean 'SELECT'?".to_string());
            }
            if query_lower.contains("were ") {
                return Some("Did you mean 'WHERE' instead of 'WERE'?".to_string());
            }
            if query_lower.contains("grup by") {
                return Some("Did you mean 'GROUP BY'?".to_string());
            }
        }

        // Type mismatch
        if error_lower.contains("type") && error_lower.contains("mismatch") {
            return Some("Check column types with: DESCRIBE table_name".to_string());
        }

        // Function errors
        if error_lower.contains("function") && error_lower.contains("not found") {
            return Some("Check available functions with: SHOW FUNCTIONS (PostgreSQL) or HELP FUNCTIONS (MySQL)".to_string());
        }

        None
    }

    /// Add available tables and columns for better suggestions
    pub fn with_schema_info(mut self, tables: Vec<String>, columns: Vec<String>) -> Self {
        self.available_tables = tables;
        self.available_columns = columns;

        // Update suggestion based on available schema
        if let Some(ref mut suggestion) = self.suggestion {
            if suggestion.contains("Check available tables") && !self.available_tables.is_empty() {
                *suggestion = format!("Available tables: {}", self.available_tables.join(", "));
            }
            if suggestion.contains("Check table schema") && !self.available_columns.is_empty() {
                *suggestion = format!("Available columns: {}", self.available_columns.join(", "));
            }
        }

        self
    }

    /// Find similar table/column names using Levenshtein distance
    pub fn find_similar_names(&self, name: &str) -> Vec<String> {
        let mut suggestions = Vec::new();
        let name_lower = name.to_lowercase();

        // Check tables
        for table in &self.available_tables {
            let distance = levenshtein(&name_lower, &table.to_lowercase());
            if distance <= 2 {
                // Allow up to 2 character differences
                suggestions.push(format!("Did you mean '{}'?", table));
            }
        }

        // Check columns
        for column in &self.available_columns {
            let distance = levenshtein(&name_lower, &column.to_lowercase());
            if distance <= 2 {
                suggestions.push(format!("Did you mean column '{}'?", column));
            }
        }

        suggestions
    }
}

impl fmt::Display for SqlErrorContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "Error at line {}, column {}:",
            self.error_line, self.error_column
        )?;
        writeln!(f)?;

        // Show the query with line numbers
        for (i, line) in self.query.lines().enumerate() {
            let line_num = i + 1;
            write!(f, "{:3} | ", line_num)?;
            writeln!(f, "{}", line)?;

            // Show error pointer if on this line
            if line_num == self.error_line {
                write!(f, "    | ")?;
                for _ in 1..self.error_column {
                    write!(f, " ")?;
                }
                writeln!(f, "^--- Error here")?;
            }
        }

        // Show suggestion if available
        if let Some(ref suggestion) = self.suggestion {
            writeln!(f)?;
            writeln!(f, "💡 Suggestion: {}", suggestion)?;
        }

        // Show available tables/columns if provided
        if !self.available_tables.is_empty() {
            writeln!(f)?;
            writeln!(
                f,
                "📊 Available tables: {}",
                self.available_tables.join(", ")
            )?;
        }

        if !self.available_columns.is_empty() {
            writeln!(
                f,
                "📋 Available columns: {}",
                self.available_columns.join(", ")
            )?;
        }

        Ok(())
    }
}

/// Calculate Levenshtein distance between two strings
fn levenshtein(s1: &str, s2: &str) -> usize {
    let len1 = s1.len();
    let len2 = s2.len();

    if len1 == 0 {
        return len2;
    }
    if len2 == 0 {
        return len1;
    }

    let mut matrix = vec![vec![0; len2 + 1]; len1 + 1];

    for (i, row) in matrix.iter_mut().enumerate().take(len1 + 1) {
        row[0] = i;
    }
    for j in 0..=len2 {
        matrix[0][j] = j;
    }

    for (i, c1) in s1.chars().enumerate() {
        for (j, c2) in s2.chars().enumerate() {
            let cost = if c1 == c2 { 0 } else { 1 };
            matrix[i + 1][j + 1] = std::cmp::min(
                matrix[i][j + 1] + 1, // deletion
                std::cmp::min(
                    matrix[i + 1][j] + 1, // insertion
                    matrix[i][j] + cost,  // substitution
                ),
            );
        }
    }

    matrix[len1][len2]
}

/// Enhance error messages for common SQL mistakes
pub fn enhance_parse_error(error: &sqlparser::parser::ParserError, query: &str) -> String {
    let base_error = error.to_string();
    let context = SqlErrorContext::from_query(query, &base_error);

    format!("{}\n\n{}", base_error, context)
}

/// Enhance execution errors with table/column context
pub fn enhance_execution_error(
    error: &crate::YamlBaseError,
    query: &str,
    available_tables: Vec<String>,
    available_columns: Vec<String>,
) -> String {
    let base_error = error.to_string();
    let context = SqlErrorContext::from_query(query, &base_error)
        .with_schema_info(available_tables, available_columns);

    // Add similar name suggestions
    if let crate::YamlBaseError::TableNotFound(table_name) = error {
        let similar = context.find_similar_names(table_name);
        if !similar.is_empty() {
            return format!(
                "{}\n\n{}\n\n💡 {}",
                base_error,
                context,
                similar.join("\n💡 ")
            );
        }
    }

    format!("{}\n\n{}", base_error, context)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_position_detection() {
        let query = "SELECT * FROM users WHERE age > 30";
        let error = "Table 'users' not found";

        let context = SqlErrorContext::from_query(query, error);
        assert_eq!(context.error_line, 1);
        assert_eq!(context.error_column, 15); // Position of 'users'
    }

    #[test]
    fn test_multiline_error_position() {
        let query = "SELECT *\nFROM users\nWHERE age > 30";
        let error = "Table 'users' not found";

        let context = SqlErrorContext::from_query(query, error);
        assert_eq!(context.error_line, 2);
        assert_eq!(context.error_column, 6); // Position of 'users' on line 2
    }

    #[test]
    fn test_suggestion_generation() {
        let query = "SELCT * FROM users";
        let error = "Syntax error near 'SELCT'";

        let context = SqlErrorContext::from_query(query, error);
        assert!(context.suggestion.is_some());
        assert!(context.suggestion.unwrap().contains("SELECT"));
    }

    #[test]
    fn test_levenshtein_distance() {
        assert_eq!(levenshtein("user", "users"), 1);
        assert_eq!(levenshtein("product", "products"), 1);
        assert_eq!(levenshtein("tabel", "table"), 2);
        assert_eq!(levenshtein("same", "same"), 0);
    }

    #[test]
    fn test_similar_name_detection() {
        let context = SqlErrorContext::from_query("SELECT * FROM usr", "Table 'usr' not found")
            .with_schema_info(vec!["users".to_string(), "products".to_string()], vec![]);

        let similar = context.find_similar_names("usr");
        assert!(!similar.is_empty());
        assert!(similar[0].contains("users"));
    }
}
