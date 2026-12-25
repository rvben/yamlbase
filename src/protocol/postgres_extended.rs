use bytes::{BufMut, BytesMut};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tracing::debug;

use crate::YamlBaseError;
use crate::database::{Database, Table, Value};
use crate::protocol::catalog_router::CatalogRouter;
use crate::sql::QueryExecutor;
use crate::sql::executor::QueryResult;
use crate::yaml::schema::SqlType;
use chrono::{NaiveDate, NaiveTime};
use rust_decimal::Decimal;
use sqlparser::ast::{
    BinaryOperator, DataType, Expr, Query, Statement, TableFactor, Value as SqlValue, Visit,
    Visitor, visit_expressions, visit_expressions_mut,
};
use std::ops::ControlFlow;

#[derive(Debug, Clone)]
pub struct PreparedStatement {
    pub name: String,
    pub query: String,
    pub parameter_types: Vec<SqlType>,
    pub parsed_statements: Vec<sqlparser::ast::Statement>,
}

#[derive(Debug, Clone)]
pub struct Portal {
    pub name: String,
    pub statement: PreparedStatement,
    pub parameters: Vec<Value>,
    pub result_formats: Vec<u16>,
}

impl Portal {
    /// The statement with its parameters filled in, or `None` for an empty query.
    fn bound_statement(&self) -> crate::Result<Option<Statement>> {
        let mut statement = self.statement.parsed_statements.first().cloned();
        if let Some(statement) = &mut statement {
            substitute_parameters(statement, &self.parameters)?;
        }
        Ok(statement)
    }
}

pub struct ExtendedProtocol {
    pub prepared_statements: HashMap<String, PreparedStatement>,
    pub portals: HashMap<String, Portal>,
    pub catalog_router: Option<Arc<CatalogRouter>>,
}

impl ExtendedProtocol {
    pub fn new() -> Self {
        Self {
            prepared_statements: HashMap::new(),
            portals: HashMap::new(),
            catalog_router: None,
        }
    }

    pub fn with_catalog_router(catalog_router: Arc<CatalogRouter>) -> Self {
        Self {
            prepared_statements: HashMap::new(),
            portals: HashMap::new(),
            catalog_router: Some(catalog_router),
        }
    }

    pub fn set_catalog_router(&mut self, catalog_router: Arc<CatalogRouter>) {
        self.catalog_router = Some(catalog_router);
    }
}

impl Default for ExtendedProtocol {
    fn default() -> Self {
        Self::new()
    }
}

impl ExtendedProtocol {
    pub async fn handle_parse(
        &mut self,
        stream: &mut TcpStream,
        data: &[u8],
        executor: &QueryExecutor,
    ) -> crate::Result<()> {
        debug!("Handling Parse message");

        let mut pos = 0;

        // Read statement name
        let name_end = data[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(data.len() - pos);
        let name = std::str::from_utf8(&data[pos..pos + name_end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in statement name".to_string()))?
            .to_string();
        pos += name_end + 1;

        // Read query
        let query_end = data[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(data.len() - pos);
        let query = std::str::from_utf8(&data[pos..pos + query_end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in query".to_string()))?
            .to_string();
        pos += query_end + 1;

        // Read parameter type count
        if pos + 2 > data.len() {
            return Err(YamlBaseError::Protocol(
                "Incomplete parse message".to_string(),
            ));
        }
        let param_count = u16::from_be_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;

        // Read parameter types
        // `None` is a type the client leaves for the server to decide.
        let mut declared_types = Vec::new();
        for _ in 0..param_count {
            if pos + 4 > data.len() {
                return Err(YamlBaseError::Protocol(
                    "Incomplete parameter types".to_string(),
                ));
            }
            let oid = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);
            declared_types.push((oid != 0).then(|| oid_to_sql_type(oid)));
            pos += 4;
        }

        // Parse the SQL
        let parsed_statements = CatalogRouter::parse(&query)?;

        let mut parameter_types = match parsed_statements.first() {
            Some(Statement::Query(query)) => {
                let database = executor.storage().database();
                let database = database.read().await;
                infer_parameter_types(query, &database)
            }
            _ => Vec::new(),
        };
        if parameter_types.len() < declared_types.len() {
            parameter_types.resize(declared_types.len(), SqlType::Text);
        }
        for (parameter_type, declared) in parameter_types.iter_mut().zip(declared_types) {
            if let Some(declared) = declared {
                *parameter_type = declared;
            }
        }

        debug!(
            "PreparedStatement '{}' has {} parameter types",
            name,
            parameter_types.len()
        );

        // Store prepared statement
        let stmt = PreparedStatement {
            name: name.clone(),
            query,
            parameter_types,
            parsed_statements,
        };

        self.prepared_statements.insert(name, stmt);

        // Send ParseComplete
        let mut buf = BytesMut::new();
        buf.put_u8(b'1');
        buf.put_u32(4);
        stream.write_all(&buf).await?;

        Ok(())
    }

    pub async fn handle_bind(&mut self, stream: &mut TcpStream, data: &[u8]) -> crate::Result<()> {
        debug!("Handling Bind message");

        let mut pos = 0;

        // Read portal name
        let portal_name_end = data[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(data.len() - pos);
        let portal_name = std::str::from_utf8(&data[pos..pos + portal_name_end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in portal name".to_string()))?
            .to_string();
        pos += portal_name_end + 1;

        // Read statement name
        let stmt_name_end = data[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(data.len() - pos);
        let stmt_name = std::str::from_utf8(&data[pos..pos + stmt_name_end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in statement name".to_string()))?
            .to_string();
        pos += stmt_name_end + 1;

        // Get the prepared statement
        let statement = self
            .prepared_statements
            .get(&stmt_name)
            .ok_or_else(|| {
                YamlBaseError::Protocol(format!("Unknown prepared statement: {}", stmt_name))
            })?
            .clone();

        // Read parameter format codes
        if pos + 2 > data.len() {
            return Err(YamlBaseError::Protocol(
                "Incomplete bind message".to_string(),
            ));
        }
        let format_code_count = u16::from_be_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;

        let mut format_codes = Vec::new();
        for _ in 0..format_code_count {
            if pos + 2 > data.len() {
                return Err(YamlBaseError::Protocol(
                    "Incomplete format codes".to_string(),
                ));
            }
            let format = u16::from_be_bytes([data[pos], data[pos + 1]]);
            format_codes.push(format);
            pos += 2;
        }

        // Read parameter values
        if pos + 2 > data.len() {
            return Err(YamlBaseError::Protocol(
                "Incomplete parameter count".to_string(),
            ));
        }
        let param_value_count = u16::from_be_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;

        let mut parameters = Vec::new();
        for i in 0..param_value_count {
            if pos + 4 > data.len() {
                return Err(YamlBaseError::Protocol(
                    "Incomplete parameter value".to_string(),
                ));
            }
            let length =
                i32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);
            pos += 4;

            if length == -1 {
                parameters.push(Value::Null);
            } else {
                let length = length as usize;
                if pos + length > data.len() {
                    return Err(YamlBaseError::Protocol(
                        "Incomplete parameter data".to_string(),
                    ));
                }
                let value_data = &data[pos..pos + length];
                pos += length;

                // Convert based on parameter type
                let sql_type = statement.parameter_types.get(i).unwrap_or(&SqlType::Text);
                // One code applies to all parameters, and none means text.
                let format = match format_codes.as_slice() {
                    [] => 0,
                    [format] => *format,
                    formats => formats.get(i).copied().unwrap_or(0),
                };
                let value = match format {
                    0 => parse_text_parameter(value_data, sql_type)?,
                    _ => parse_parameter_value(value_data, sql_type)?,
                };
                parameters.push(value);
            }
        }

        // Read result format codes
        if pos + 2 > data.len() {
            return Err(YamlBaseError::Protocol(
                "Incomplete result format count".to_string(),
            ));
        }
        let result_format_count = u16::from_be_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;

        let mut result_formats = Vec::new();
        for _ in 0..result_format_count {
            if pos + 2 > data.len() {
                return Err(YamlBaseError::Protocol(
                    "Incomplete result format codes".to_string(),
                ));
            }
            let format = u16::from_be_bytes([data[pos], data[pos + 1]]);
            result_formats.push(format);
            pos += 2;
        }

        // Store portal
        let portal = Portal {
            name: portal_name.clone(),
            statement,
            parameters,
            result_formats,
        };

        self.portals.insert(portal_name, portal);

        // Send BindComplete
        let mut buf = BytesMut::new();
        buf.put_u8(b'2');
        buf.put_u32(4);
        stream.write_all(&buf).await?;

        Ok(())
    }

    /// The result of a catalog query, answered by the catalog router. Describe
    /// and Execute both route through here, so the RowDescription a client
    /// receives matches the rows Execute sends.
    fn route_catalog(
        &self,
        statement: &sqlparser::ast::Statement,
    ) -> crate::Result<Option<QueryResult>> {
        match &self.catalog_router {
            Some(router) => router.route_statement(statement),
            None => Ok(None),
        }
    }

    async fn run(
        &self,
        statement: &Statement,
        executor: &QueryExecutor,
    ) -> crate::Result<QueryResult> {
        match self.route_catalog(statement)? {
            Some(result) => Ok(result),
            None => executor.execute(statement).await,
        }
    }

    pub async fn handle_describe(
        &self,
        stream: &mut TcpStream,
        data: &[u8],
        executor: &QueryExecutor,
    ) -> crate::Result<()> {
        debug!("Handling Describe message with {} bytes", data.len());

        if data.is_empty() {
            return Err(YamlBaseError::Protocol(
                "Empty describe message".to_string(),
            ));
        }

        let describe_type = data[0];
        let name_end = data[1..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(data.len() - 1);
        let name = std::str::from_utf8(&data[1..1 + name_end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in describe name".to_string()))?;

        match describe_type {
            b'S' => {
                // Describe statement
                if let Some(stmt) = self.prepared_statements.get(name) {
                    // Send ParameterDescription
                    let mut buf = BytesMut::new();
                    buf.put_u8(b't');
                    buf.put_u32(4 + 2 + stmt.parameter_types.len() as u32 * 4);
                    buf.put_u16(stmt.parameter_types.len() as u16);
                    for param_type in &stmt.parameter_types {
                        buf.put_u32(sql_type_to_oid(param_type));
                    }
                    stream.write_all(&buf).await?;

                    let Some(Statement::Query(query)) = stmt.parsed_statements.first() else {
                        return send_no_data(stream).await;
                    };
                    // The columns do not depend on the parameters, which are not
                    // known yet, nor on how many rows are asked for.
                    let mut unbound = query.clone();
                    unbound.limit = None;
                    unbound.offset = None;
                    if let Some(result) = self.route_catalog(&Statement::Query(unbound))? {
                        send_row_description(stream, &result).await?;
                    } else if let sqlparser::ast::SetExpr::Select(select) = &*query.body {
                        let (columns, types) =
                            extract_columns_and_types_from_select(select, executor);
                        send_row_description_for_columns_with_types(stream, &columns, &types)
                            .await?;
                    } else {
                        send_no_data(stream).await?;
                    }
                } else {
                    return Err(YamlBaseError::Protocol(format!(
                        "Unknown statement: {}",
                        name
                    )));
                }
            }
            b'P' => {
                // Describe portal
                let portal = self
                    .portals
                    .get(name)
                    .ok_or_else(|| YamlBaseError::Protocol(format!("Unknown portal: {}", name)))?;
                let result = match portal.bound_statement()? {
                    Some(statement @ Statement::Query(_)) => {
                        Some(self.run(&statement, executor).await?)
                    }
                    _ => None,
                };
                match result {
                    Some(result) => send_row_description(stream, &result).await?,
                    None => send_no_data(stream).await?,
                }
            }
            _ => {
                return Err(YamlBaseError::Protocol(format!(
                    "Unknown describe type: {}",
                    describe_type as char
                )));
            }
        }

        Ok(())
    }

    pub async fn handle_execute(
        &self,
        stream: &mut TcpStream,
        data: &[u8],
        executor: &QueryExecutor,
    ) -> crate::Result<()> {
        debug!("Handling Execute message");

        let mut pos = 0;

        // Read portal name
        let name_end = data[pos..]
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(data.len() - pos);
        let portal_name = std::str::from_utf8(&data[pos..pos + name_end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in portal name".to_string()))?;
        pos += name_end + 1;

        // Read row limit
        if pos + 4 > data.len() {
            return Err(YamlBaseError::Protocol(
                "Incomplete execute message".to_string(),
            ));
        }
        let _row_limit =
            u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);

        // Get portal
        let portal = self
            .portals
            .get(portal_name)
            .ok_or_else(|| YamlBaseError::Protocol(format!("Unknown portal: {}", portal_name)))?;

        // Log the original query and parameters for debugging
        debug!(
            "Executing prepared statement '{}' with query: {}",
            portal.statement.name, portal.statement.query
        );
        debug!("Parameters: {:?}", portal.parameters);

        let Some(statement) = portal.bound_statement()? else {
            // EmptyQueryResponse
            stream.write_all(&[b'I', 0, 0, 0, 4]).await?;
            return Ok(());
        };
        let result = self.run(&statement, executor).await?;
        debug!(
            "Execute result: {} rows, columns: {:?}",
            result.rows.len(),
            result.columns
        );

        // Pass the result formats from the portal
        send_data_rows(stream, &result, &portal.result_formats).await?;

        // Send CommandComplete
        let mut buf = BytesMut::new();
        buf.put_u8(b'C');
        let tag = format!("SELECT {}", result.rows.len());
        buf.put_u32(4 + tag.len() as u32 + 1);
        buf.put_slice(tag.as_bytes());
        buf.put_u8(0);
        stream.write_all(&buf).await?;

        Ok(())
    }

    pub async fn handle_sync(&self, stream: &mut TcpStream) -> crate::Result<()> {
        debug!("Handling Sync message");

        // Send ReadyForQuery
        let mut buf = BytesMut::new();
        buf.put_u8(b'Z');
        buf.put_u32(5);
        buf.put_u8(b'I'); // Idle
        stream.write_all(&buf).await?;

        Ok(())
    }

    pub fn close_statement(&mut self, name: &str) {
        self.prepared_statements.remove(name);
    }

    pub fn close_portal(&mut self, name: &str) {
        self.portals.remove(name);
    }
}

async fn send_no_data(stream: &mut TcpStream) -> crate::Result<()> {
    stream.write_all(&[b'n', 0, 0, 0, 4]).await?;
    Ok(())
}

async fn send_row_description(stream: &mut TcpStream, result: &QueryResult) -> crate::Result<()> {
    let mut buf = BytesMut::new();
    buf.put_u8(b'T');

    // Calculate length
    let mut length = 6; // 4 bytes for length + 2 bytes for field count
    for col in &result.columns {
        length += col.len() + 1 + 18; // name + null + field info
    }
    buf.put_u32(length as u32);
    buf.put_u16(result.columns.len() as u16);

    // Send field descriptions
    for (i, col) in result.columns.iter().enumerate() {
        buf.put_slice(col.as_bytes());
        buf.put_u8(0); // Null terminator
        buf.put_u32(0); // Table OID
        buf.put_u16(i as u16); // Column number

        // Get the type OID from column_types if available
        let type_oid = if i < result.column_types.len() {
            sql_type_to_oid(&result.column_types[i])
        } else {
            25 // Default to text
        };
        buf.put_u32(type_oid);

        buf.put_i16(-1); // Type size
        buf.put_i32(-1); // Type modifier
        buf.put_i16(0); // Format code (text)
    }

    stream.write_all(&buf).await?;
    Ok(())
}

async fn send_row_description_for_columns_with_types(
    stream: &mut TcpStream,
    columns: &[String],
    types: &[SqlType],
) -> crate::Result<()> {
    let mut buf = BytesMut::new();
    buf.put_u8(b'T');

    // Calculate length
    let mut length = 6; // 4 bytes for length + 2 bytes for field count
    for col in columns {
        length += col.len() + 1 + 18; // name + null + field info
    }
    buf.put_u32(length as u32);
    buf.put_u16(columns.len() as u16);

    // Send field descriptions
    for (i, col) in columns.iter().enumerate() {
        buf.put_slice(col.as_bytes());
        buf.put_u8(0); // Null terminator
        buf.put_u32(0); // Table OID
        buf.put_u16(i as u16); // Column number

        // Get the type OID from types if available
        let type_oid = if i < types.len() {
            sql_type_to_oid(&types[i])
        } else {
            25 // Default to text
        };
        buf.put_u32(type_oid);

        buf.put_i16(-1); // Type size
        buf.put_i32(-1); // Type modifier
        buf.put_i16(0); // Format code (text)
    }

    stream.write_all(&buf).await?;
    Ok(())
}

fn extract_columns_and_types_from_select(
    select: &sqlparser::ast::Select,
    executor: &QueryExecutor,
) -> (Vec<String>, Vec<SqlType>) {
    let mut columns = Vec::new();
    let mut types = Vec::new();

    for item in &select.projection {
        match item {
            sqlparser::ast::SelectItem::UnnamedExpr(expr) => {
                match expr {
                    Expr::Identifier(ident) => {
                        columns.push(ident.value.clone());
                        // Try to infer type from column name in WHERE clause context
                        types.push(infer_type_from_column_name(&ident.value));
                    }
                    Expr::Function(func) => {
                        let func_name = func
                            .name
                            .0
                            .first()
                            .map(|ident| ident.value.to_uppercase())
                            .unwrap_or_default();

                        // For aggregate functions, we know the result type
                        match func_name.as_str() {
                            "COUNT" => {
                                columns.push(func_name.clone());
                                types.push(SqlType::BigInt); // COUNT returns i64
                            }
                            "SUM" => {
                                columns.push(func_name.clone());
                                types.push(SqlType::Double); // SUM returns numeric value
                            }
                            "AVG" => {
                                columns.push(func_name.clone());
                                types.push(SqlType::Double);
                            }
                            _ => {
                                columns.push(func_name.clone());
                                types.push(SqlType::Text);
                            }
                        }
                    }
                    _ => {
                        // For complex expressions, use a generic name and text type
                        columns.push(format!("column{}", columns.len()));
                        types.push(SqlType::Text);
                    }
                }
            }
            sqlparser::ast::SelectItem::ExprWithAlias { expr, alias } => {
                columns.push(alias.value.clone());
                // Try to determine type from expression
                match expr {
                    Expr::Function(func) => {
                        let func_name = func
                            .name
                            .0
                            .first()
                            .map(|ident| ident.value.to_uppercase())
                            .unwrap_or_default();

                        match func_name.as_str() {
                            "COUNT" => types.push(SqlType::BigInt), // COUNT returns i64
                            "SUM" => types.push(SqlType::Double),
                            "AVG" => types.push(SqlType::Double),
                            _ => types.push(SqlType::Text),
                        }
                    }
                    _ => types.push(SqlType::Text),
                }
            }
            sqlparser::ast::SelectItem::Wildcard(_) => {
                // For SELECT *, we need to get all columns from the table
                if let Some(table) = select.from.first()
                    && let Some(table_name) = get_table_name_from_relation(&table.relation)
                    && let Ok(db) = executor.storage().database().try_read()
                    && let Some(table) = db.get_table(&table_name)
                {
                    for col in &table.columns {
                        columns.push(col.name.clone());
                        types.push(col.sql_type.clone());
                    }
                }
            }
            _ => {
                // For other types, use a generic name
                columns.push(format!("column{}", columns.len()));
                types.push(SqlType::Text);
            }
        }
    }

    (columns, types)
}

fn infer_type_from_column_name(name: &str) -> SqlType {
    match name.to_lowercase().as_str() {
        "age" | "id" | "count" | "quantity" => SqlType::Integer,
        "price" | "amount" | "total" => SqlType::Double,
        "active" | "enabled" | "deleted" | "is_active" | "in_stock" => SqlType::Boolean,
        "created_at" | "updated_at" => SqlType::Timestamp,
        "created_date" => SqlType::Date,
        _ => SqlType::Text,
    }
}

fn get_table_name_from_relation(relation: &sqlparser::ast::TableFactor) -> Option<String> {
    match relation {
        sqlparser::ast::TableFactor::Table { name, .. } => {
            name.0.first().map(|ident| ident.value.clone())
        }
        _ => None,
    }
}

async fn send_data_rows(
    stream: &mut TcpStream,
    result: &QueryResult,
    result_formats: &[u16],
) -> crate::Result<()> {
    for row in &result.rows {
        let mut buf = BytesMut::new();
        buf.put_u8(b'D');

        // First pass: calculate row length
        let mut row_length = 6; // 4 bytes for length + 2 bytes for field count
        for (col_idx, val) in row.iter().enumerate() {
            if matches!(val, Value::Null) {
                row_length += 4; // 4 bytes for -1 (NULL indicator)
            } else {
                // Check the format for this column
                let format = if result_formats.is_empty() {
                    0 // Default to text
                } else if result_formats.len() == 1 {
                    result_formats[0] // Use the single format for all columns
                } else if col_idx < result_formats.len() {
                    result_formats[col_idx] // Use the specific format for this column
                } else {
                    0 // Default to text if not specified
                };

                if format == 1 {
                    // Binary format
                    match val {
                        Value::Integer(_) => {
                            // Check the column type to determine size
                            let col_type = result.column_types.get(col_idx);
                            match col_type {
                                Some(SqlType::BigInt) => row_length += 4 + 8, // int8 (i64)
                                Some(SqlType::Integer) => row_length += 4 + 4, // int4 (i32)
                                _ => row_length += 4 + 4, // Default to int4 for compatibility
                            }
                        }
                        Value::Boolean(_) => row_length += 4 + 1, // 4 bytes for length + 1 byte for bool
                        Value::Float(_) => row_length += 4 + 4, // 4 bytes for length + 4 bytes for f32
                        Value::Double(_) => row_length += 4 + 8, // 4 bytes for length + 8 bytes for f64
                        _ => {
                            // For other types, fall back to text
                            let val_str = val.postgres_text();
                            row_length += 4 + val_str.len();
                        }
                    }
                } else {
                    // Text format
                    let val_str = val.postgres_text();
                    row_length += 4 + val_str.len();
                }
            }
        }

        buf.put_u32(row_length as u32);
        buf.put_u16(row.len() as u16);

        // Second pass: send field values
        for (col_idx, val) in row.iter().enumerate() {
            if matches!(val, Value::Null) {
                buf.put_i32(-1); // NULL
            } else {
                // Check the format for this column
                let format = if result_formats.is_empty() {
                    0 // Default to text
                } else if result_formats.len() == 1 {
                    result_formats[0] // Use the single format for all columns
                } else if col_idx < result_formats.len() {
                    result_formats[col_idx] // Use the specific format for this column
                } else {
                    0 // Default to text if not specified
                };

                if format == 1 {
                    // Binary format
                    match val {
                        Value::Integer(i) => {
                            // Check the column type to determine size
                            let col_type = result.column_types.get(col_idx);
                            match col_type {
                                Some(SqlType::BigInt) => {
                                    buf.put_i32(8); // Length of i64
                                    buf.put_i64(*i); // Send as 8-byte big-endian integer
                                }
                                Some(SqlType::Integer) => {
                                    buf.put_i32(4); // Length of i32
                                    buf.put_i32(*i as i32); // Send as 4-byte big-endian integer
                                }
                                _ => {
                                    // Default to int4 for compatibility
                                    buf.put_i32(4); // Length of i32
                                    buf.put_i32(*i as i32); // Send as 4-byte big-endian integer
                                }
                            }
                        }
                        Value::Boolean(b) => {
                            buf.put_i32(1); // Length of bool
                            buf.put_u8(if *b { 1 } else { 0 });
                        }
                        Value::Float(f) => {
                            buf.put_i32(4); // Length of f32
                            buf.put_f32(*f);
                        }
                        Value::Double(d) => {
                            buf.put_i32(8); // Length of f64
                            buf.put_f64(*d);
                        }
                        _ => {
                            // For other types, fall back to text
                            let val_str = val.postgres_text();
                            buf.put_i32(val_str.len() as i32);
                            buf.put_slice(val_str.as_bytes());
                        }
                    }
                } else {
                    // Text format
                    let val_str = val.postgres_text();
                    buf.put_i32(val_str.len() as i32);
                    buf.put_slice(val_str.as_bytes());
                }
            }
        }

        stream.write_all(&buf).await?;
    }
    Ok(())
}

fn oid_to_sql_type(oid: u32) -> SqlType {
    match oid {
        16 => SqlType::Boolean,          // bool
        20 => SqlType::BigInt,           // int8
        21 => SqlType::Integer,          // int2
        23 => SqlType::Integer,          // int4
        26 => SqlType::Integer,          // oid
        25 => SqlType::Text,             // text
        700 => SqlType::Float,           // float4
        701 => SqlType::Double,          // float8
        1042 => SqlType::Char(1),        // bpchar
        1043 => SqlType::Varchar(255),   // varchar
        1082 => SqlType::Date,           // date
        1083 => SqlType::Time,           // time
        1114 => SqlType::Timestamp,      // timestamp
        1700 => SqlType::Decimal(38, 0), // numeric
        2950 => SqlType::Uuid,           // uuid
        3802 => SqlType::Json,           // jsonb
        _ => SqlType::Text,              // Default to text
    }
}

fn sql_type_to_oid(sql_type: &SqlType) -> u32 {
    match sql_type {
        SqlType::Boolean => 16,
        SqlType::Integer => 23, // int4 - PostgreSQL INTEGER type
        SqlType::BigInt => 20,  // int8 - PostgreSQL BIGINT type
        SqlType::Float => 700,
        SqlType::Double => 701,
        SqlType::Decimal(_, _) => 1700,
        SqlType::Char(_) => 1042, // bpchar - PostgreSQL CHAR type
        SqlType::Varchar(_) => 1043,
        SqlType::Text => 25,
        SqlType::Date => 1082,
        SqlType::Time => 1083,
        SqlType::Timestamp => 1114,
        SqlType::Uuid => 2950,
        SqlType::Json => 3802,
    }
}

/// The number of a placeholder such as `$1`.
fn placeholder_number(expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Value(SqlValue::Placeholder(name)) => name.strip_prefix('$')?.parse().ok(),
        _ => None,
    }
}

fn substitute_parameters(statement: &mut Statement, parameters: &[Value]) -> crate::Result<()> {
    let outcome = visit_expressions_mut(statement, |expr| {
        if let Some(number) = placeholder_number(expr) {
            match number.checked_sub(1).and_then(|i| parameters.get(i)) {
                Some(value) => *expr = value_to_sql_expr(value),
                None => return ControlFlow::Break(number),
            }
        }
        ControlFlow::Continue(())
    });
    match outcome {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(number) => Err(YamlBaseError::Protocol(format!(
            "Invalid parameter index: ${number}"
        ))),
    }
}

fn value_to_sql_expr(value: &Value) -> Expr {
    match value {
        Value::Null => Expr::Value(SqlValue::Null),
        Value::Boolean(b) => Expr::Value(SqlValue::Boolean(*b)),
        Value::Integer(i) => Expr::Value(SqlValue::Number(i.to_string(), false)),
        Value::Float(f) => Expr::Value(SqlValue::Number(f.to_string(), false)),
        Value::Double(d) => Expr::Value(SqlValue::Number(d.to_string(), false)),
        Value::Text(s) => Expr::Value(SqlValue::SingleQuotedString(s.clone())),
        Value::Date(d) => Expr::Value(SqlValue::SingleQuotedString(d.to_string())),
        Value::Time(t) => Expr::Value(SqlValue::SingleQuotedString(t.to_string())),
        Value::Timestamp(ts) => Expr::Value(SqlValue::SingleQuotedString(ts.to_string())),
        Value::Uuid(u) => Expr::Value(SqlValue::SingleQuotedString(u.to_string())),
        Value::Json(j) => Expr::Value(SqlValue::SingleQuotedString(j.to_string())),
        Value::Decimal(d) => Expr::Value(SqlValue::Number(d.to_string(), false)),
    }
}

/// The type of every parameter of a query, taken from what it is compared with.
fn infer_parameter_types(query: &Query, database: &Database) -> Vec<SqlType> {
    let tables = QueryTables::new(query, database);
    let mut types: HashMap<usize, SqlType> = HashMap::new();

    for count in [
        query.limit.as_ref(),
        query.offset.as_ref().map(|o| &o.value),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(number) = placeholder_number(count) {
            types.insert(number, SqlType::BigInt);
        }
    }

    // A parameter takes the type of the expression on the other side.
    let mut pair = |parameter: &Expr, other: &Expr| {
        if let Some(number) = placeholder_number(parameter)
            && let Some(sql_type) = tables.type_of(other)
        {
            types.entry(number).or_insert(sql_type);
        }
    };
    let _ = visit_expressions(query, |expr| {
        match expr {
            Expr::BinaryOp {
                left,
                op:
                    BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo,
                right,
            } => {
                pair(left, right);
                pair(right, left);
            }
            Expr::InList { expr, list, .. } => {
                for item in list {
                    pair(item, expr);
                    pair(expr, item);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                pair(low, expr);
                pair(high, expr);
                pair(expr, low);
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });

    // Every placeholder is a parameter, wherever it is. A cast names its type.
    let _ = visit_expressions(query, |expr| {
        if let Expr::Cast {
            expr, data_type, ..
        } = expr
            && let Some(number) = placeholder_number(expr)
            && let Some(sql_type) = parameter_type_of_cast(data_type)
        {
            types.insert(number, sql_type);
        }
        if let Some(number) = placeholder_number(expr) {
            types.entry(number).or_insert(SqlType::Text);
        }
        ControlFlow::<()>::Continue(())
    });

    let count = types.keys().max().copied().unwrap_or(0);
    (1..=count)
        .map(|number| types.remove(&number).unwrap_or(SqlType::Text))
        .collect()
}

/// The tables a query names, each with the name its columns are qualified by.
struct QueryTables<'a> {
    tables: Vec<(String, &'a Table)>,
}

impl<'a> QueryTables<'a> {
    fn new(query: &Query, database: &'a Database) -> Self {
        struct Finder<'a> {
            database: &'a Database,
            tables: Vec<(String, &'a Table)>,
        }
        impl Visitor for Finder<'_> {
            type Break = ();

            fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
                if let TableFactor::Table { name, alias, .. } = factor
                    && let Some(name) = name.0.last()
                    && let Some(table) = self.database.get_table(&name.value)
                {
                    let name = alias.as_ref().map_or(name, |alias| &alias.name);
                    self.tables.push((name.value.clone(), table));
                }
                ControlFlow::Continue(())
            }
        }
        let mut finder = Finder {
            database,
            tables: Vec::new(),
        };
        let _ = query.visit(&mut finder);
        Self {
            tables: finder.tables,
        }
    }

    fn type_of(&self, expr: &Expr) -> Option<SqlType> {
        match expr {
            Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } => self.type_of(inner),
            Expr::Identifier(name) => self
                .column_type(None, &name.value)
                .or_else(|| usual_type(&name.value)),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [.., table, name] => self
                    .column_type(Some(&table.value), &name.value)
                    .or_else(|| usual_type(&name.value)),
                _ => None,
            },
            Expr::Cast { data_type, .. } => parameter_type_of_cast(data_type),
            Expr::BinaryOp { left, .. } => self.type_of(left),
            Expr::Function(function) => match function.name.0.last()?.value.to_lowercase().as_str()
            {
                "count" => Some(SqlType::BigInt),
                "lower" | "upper" | "trim" => Some(SqlType::Text),
                _ => None,
            },
            Expr::Value(SqlValue::Boolean(_)) => Some(SqlType::Boolean),
            Expr::Value(SqlValue::Number(number, _)) if number.contains('.') => {
                Some(SqlType::Double)
            }
            Expr::Value(SqlValue::Number(_, _)) => Some(SqlType::Integer),
            Expr::Value(SqlValue::SingleQuotedString(_)) => Some(SqlType::Text),
            _ => None,
        }
    }

    fn column_type(&self, table: Option<&str>, column: &str) -> Option<SqlType> {
        self.tables
            .iter()
            .filter(|(name, _)| table.is_none_or(|table| table.eq_ignore_ascii_case(name)))
            .find_map(|(_, table)| {
                let index = table.get_column_index(column)?;
                Some(table.columns[index].sql_type.clone())
            })
    }
}

fn parameter_type_of_cast(data_type: &DataType) -> Option<SqlType> {
    match data_type {
        DataType::Int(_) | DataType::Integer(_) | DataType::Int4(_) => Some(SqlType::Integer),
        DataType::BigInt(_) | DataType::Int8(_) => Some(SqlType::BigInt),
        DataType::Boolean | DataType::Bool => Some(SqlType::Boolean),
        DataType::DoublePrecision | DataType::Float8 => Some(SqlType::Double),
        DataType::Text | DataType::Varchar(_) => Some(SqlType::Text),
        DataType::Date => Some(SqlType::Date),
        DataType::Uuid => Some(SqlType::Uuid),
        _ => None,
    }
}

/// The type a column of this name usually has, for columns that belong to no
/// table, such as those of a subquery.
fn usual_type(name: &str) -> Option<SqlType> {
    match name.to_lowercase().as_str() {
        "age" | "id" | "count" | "quantity" | "value" => Some(SqlType::Integer),
        "price" | "amount" | "total" => Some(SqlType::Double),
        "active" | "enabled" | "deleted" | "is_active" | "in_stock" => Some(SqlType::Boolean),
        "name" | "username" | "email" | "description" | "status" | "customer_name" => {
            Some(SqlType::Text)
        }
        "created_at" | "updated_at" => Some(SqlType::Timestamp),
        "created_date" => Some(SqlType::Date),
        _ => None,
    }
}

fn parse_text_parameter(data: &[u8], sql_type: &SqlType) -> crate::Result<Value> {
    let text = std::str::from_utf8(data)
        .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in parameter".to_string()))?;
    let value = match sql_type {
        SqlType::Integer | SqlType::BigInt => text.trim().parse().ok().map(Value::Integer),
        SqlType::Float => text.trim().parse().ok().map(Value::Float),
        SqlType::Double => text.trim().parse().ok().map(Value::Double),
        SqlType::Boolean => match text.trim().to_lowercase().as_str() {
            "t" | "true" | "1" | "yes" | "on" => Some(Value::Boolean(true)),
            "f" | "false" | "0" | "no" | "off" => Some(Value::Boolean(false)),
            _ => None,
        },
        SqlType::Decimal(_, _) => text.trim().parse().ok().map(Value::Decimal),
        _ => Some(Value::Text(text.to_string())),
    };
    value.ok_or_else(|| {
        YamlBaseError::TypeConversion(format!("invalid value for a parameter: '{text}'"))
    })
}

/// The day PostgreSQL counts dates and timestamps from.
const POSTGRES_EPOCH: NaiveDate = NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();

fn fixed<const N: usize>(data: &[u8], what: &str) -> crate::Result<[u8; N]> {
    data.try_into()
        .map_err(|_| YamlBaseError::Protocol(format!("Invalid {what} size")))
}

fn out_of_range(what: &str) -> YamlBaseError {
    YamlBaseError::TypeConversion(format!("{what} parameter out of range"))
}

/// Reads PostgreSQL's binary `numeric`: a header of four 16-bit numbers (digit
/// count, weight of the first digit, sign, scale), then digits in base 10000.
fn parse_binary_numeric(data: &[u8]) -> crate::Result<Decimal> {
    let invalid = || out_of_range("numeric");
    let words: Vec<u16> = data
        .chunks(2)
        .map(|word| fixed(word, "numeric").map(u16::from_be_bytes))
        .collect::<crate::Result<_>>()?;
    let [count, weight, sign, scale, digits @ ..] = words.as_slice() else {
        return Err(invalid());
    };
    if digits.len() != usize::from(*count) || !matches!(sign, 0 | 0x4000) {
        return Err(invalid());
    }
    let exponent = i64::from(*weight as i16) + 1;
    let mut text = String::from(if *sign == 0 { "" } else { "-" });
    text.push('0');
    let digit = |index: i64| {
        let digit = usize::try_from(index).ok().and_then(|i| digits.get(i));
        format!("{:04}", digit.copied().unwrap_or(0))
    };
    // A decimal holds at most 29 digits, which is 8 groups.
    if exponent > 8 || *scale > 28 {
        return Err(invalid());
    }
    for index in 0..exponent {
        text.push_str(&digit(index));
    }
    let groups = i64::from(scale.div_ceil(4));
    let fraction: String = (0..groups).map(|i| digit(exponent + i)).collect();
    if *scale > 0 {
        text.push('.');
        text.push_str(&fraction[..usize::from(*scale)]);
    }
    text.parse().map_err(|_| invalid())
}

fn parse_parameter_value(data: &[u8], sql_type: &SqlType) -> crate::Result<Value> {
    match sql_type {
        SqlType::Integer => {
            if data.len() == 8 {
                let bytes: [u8; 8] = data.try_into().map_err(|_| {
                    YamlBaseError::Protocol("Failed to parse 8-byte integer".to_string())
                })?;
                let val = i64::from_be_bytes(bytes);
                Ok(Value::Integer(val))
            } else if data.len() == 4 {
                let bytes: [u8; 4] = data.try_into().map_err(|_| {
                    YamlBaseError::Protocol("Failed to parse 4-byte integer".to_string())
                })?;
                let val = i32::from_be_bytes(bytes) as i64;
                Ok(Value::Integer(val))
            } else if data.len() == 2 {
                let bytes: [u8; 2] = data.try_into().map_err(|_| {
                    YamlBaseError::Protocol("Failed to parse 2-byte integer".to_string())
                })?;
                let val = i16::from_be_bytes(bytes) as i64;
                Ok(Value::Integer(val))
            } else {
                Err(YamlBaseError::Protocol("Invalid integer size".to_string()))
            }
        }
        SqlType::BigInt => {
            if data.len() == 8 {
                let bytes: [u8; 8] = data.try_into().map_err(|_| {
                    YamlBaseError::Protocol("Failed to parse 8-byte bigint".to_string())
                })?;
                let val = i64::from_be_bytes(bytes);
                Ok(Value::Integer(val))
            } else {
                Err(YamlBaseError::Protocol("Invalid bigint size".to_string()))
            }
        }
        SqlType::Float => {
            if data.len() == 4 {
                let bytes: [u8; 4] = data.try_into().map_err(|_| {
                    YamlBaseError::Protocol("Failed to parse 4-byte float".to_string())
                })?;
                let val = f32::from_be_bytes(bytes);
                Ok(Value::Float(val))
            } else {
                Err(YamlBaseError::Protocol("Invalid float size".to_string()))
            }
        }
        SqlType::Double => {
            if data.len() == 8 {
                let bytes: [u8; 8] = data.try_into().map_err(|_| {
                    YamlBaseError::Protocol("Failed to parse 8-byte double".to_string())
                })?;
                let val = f64::from_be_bytes(bytes);
                Ok(Value::Double(val))
            } else {
                Err(YamlBaseError::Protocol("Invalid double size".to_string()))
            }
        }
        SqlType::Boolean => {
            if data.len() == 1 {
                Ok(Value::Boolean(data[0] != 0))
            } else {
                Err(YamlBaseError::Protocol("Invalid boolean size".to_string()))
            }
        }
        SqlType::Date => {
            let days = i32::from_be_bytes(fixed(data, "date")?);
            let date = POSTGRES_EPOCH.checked_add_signed(chrono::Duration::days(days.into()));
            date.map(Value::Date).ok_or_else(|| out_of_range("date"))
        }
        SqlType::Timestamp => {
            let micros = i64::from_be_bytes(fixed(data, "timestamp")?);
            let epoch = POSTGRES_EPOCH.and_time(NaiveTime::MIN);
            let timestamp = epoch.checked_add_signed(chrono::Duration::microseconds(micros));
            timestamp
                .map(Value::Timestamp)
                .ok_or_else(|| out_of_range("timestamp"))
        }
        SqlType::Time => {
            let micros = i64::from_be_bytes(fixed(data, "time")?);
            let time = u32::try_from(micros.div_euclid(1_000_000))
                .ok()
                .and_then(|seconds| {
                    let nanos = micros.rem_euclid(1_000_000) as u32 * 1000;
                    NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos)
                });
            time.map(Value::Time).ok_or_else(|| out_of_range("time"))
        }
        SqlType::Uuid => Ok(Value::Uuid(uuid::Uuid::from_bytes(fixed(data, "uuid")?))),
        SqlType::Decimal(_, _) => parse_binary_numeric(data).map(Value::Decimal),
        // The text of a `jsonb` value follows a version number.
        SqlType::Json => parse_text_parameter(data.strip_prefix(&[1]).unwrap_or(data), sql_type),
        _ => {
            // For text types, assume UTF-8 encoding
            let text = std::str::from_utf8(data)
                .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in parameter".to_string()))?;
            Ok(Value::Text(text.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_numerics_are_decoded_exactly() {
        let decode = |words: &[u16]| {
            let data: Vec<u8> = words.iter().flat_map(|w| w.to_be_bytes()).collect();
            parse_binary_numeric(&data).map(|n| n.to_string()).ok()
        };
        // Count, weight, sign and scale, then the digits in base 10000.
        for (words, expected) in [
            (&[0, 0, 0, 0][..], Some("0")),
            (&[2, 0, 0, 2, 9, 9900], Some("9.99")),
            (&[2, 0, 0x4000, 2, 9, 9900], Some("-9.99")),
            (&[2, 1, 0, 0, 1, 2345], Some("12345")),
            (&[1, 1, 0, 0, 5], Some("50000")),
            (&[1, (-1i16) as u16, 0, 4, 5], Some("0.0005")),
            (&[1, (-2i16) as u16, 0, 6, 1200], Some("0.000012")),
            // NaN, a missing digit and a number no decimal can hold.
            (&[0, 0, 0xC000, 0], None),
            (&[2, 0, 0, 2, 9], None),
            (&[1, 200, 0, 0, 1], None),
            (&[], None),
        ] {
            assert_eq!(decode(words).as_deref(), expected, "{words:?}");
        }
        assert!(parse_binary_numeric(&[0, 1, 2]).is_err());
    }
}
