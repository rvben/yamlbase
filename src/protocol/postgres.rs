use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{debug, info};

use crate::YamlBaseError;
use crate::config::Config;
use crate::database::{Storage, Value};
use crate::protocol::catalog_router::CatalogRouter;
use crate::protocol::postgres_copy::PostgresCopyProtocol;
use crate::protocol::postgres_extended::ExtendedProtocol;
use crate::protocol::postgres_functions::PostgresFunctionProtocol;
use crate::protocol::shared_catalog::{SharedCatalog, create_shared_catalog};
use crate::sql::QueryExecutor;
use crate::sql::executor::QueryResult;
use crate::yaml::schema::SqlType;
use sqlparser::ast::Statement;

/// Request codes that a client sends in place of a protocol version.
const SSL_REQUEST: u32 = 80877103;
const GSSENC_REQUEST: u32 = 80877104;

/// Longest startup packet and password message that are read, as in PostgreSQL.
const MAX_STARTUP_LENGTH: usize = 10_000;
const MAX_PASSWORD_LENGTH: usize = 65_535;

pub struct PostgresProtocol {
    config: Arc<Config>,
    executor: QueryExecutor,
    _database_name: String,
    extended_protocol: ExtendedProtocol,
    catalog_router: Arc<CatalogRouter>,
}

#[derive(Debug, Default)]
struct ConnectionState {
    authenticated: bool,
    username: Option<String>,
    database: Option<String>,
    parameters: HashMap<String, String>,
}

impl PostgresProtocol {
    pub async fn new(config: Arc<Config>, storage: Arc<Storage>) -> crate::Result<Self> {
        let shared_catalog = create_shared_catalog(storage.clone()).await?;
        Self::new_with_shared_catalog(config, storage, shared_catalog).await
    }

    pub async fn new_with_shared_catalog(
        config: Arc<Config>,
        storage: Arc<Storage>,
        shared_catalog: SharedCatalog,
    ) -> crate::Result<Self> {
        let executor = QueryExecutor::new(storage.clone()).await?;

        let catalog_router = shared_catalog.read().await.catalog_router.clone();

        Ok(Self {
            config,
            executor,
            _database_name: String::new(),
            extended_protocol: ExtendedProtocol::with_catalog_router(catalog_router.clone()),
            catalog_router,
        })
    }

    /// Map SqlType to PostgreSQL type OID
    fn sql_type_to_oid(sql_type: &SqlType) -> u32 {
        match sql_type {
            SqlType::Integer => 23,         // INT4
            SqlType::BigInt => 20,          // INT8
            SqlType::Char(_) => 1042,       // BPCHAR
            SqlType::Varchar(_) => 1043,    // VARCHAR
            SqlType::Text => 25,            // TEXT
            SqlType::Timestamp => 1114,     // TIMESTAMP
            SqlType::Date => 1082,          // DATE
            SqlType::Time => 1083,          // TIME
            SqlType::Boolean => 16,         // BOOL
            SqlType::Decimal(_, _) => 1700, // NUMERIC
            SqlType::Float => 700,          // FLOAT4
            SqlType::Double => 701,         // FLOAT8
            SqlType::Uuid => 2950,          // UUID
            SqlType::Json => 114,           // JSON
        }
    }

    pub async fn handle_connection(&mut self, mut stream: TcpStream) -> crate::Result<()> {
        info!("New PostgreSQL connection");

        let mut buffer = BytesMut::with_capacity(4096);
        let mut state = ConnectionState::default();

        // Read startup message
        self.read_startup_message(&mut stream, &mut buffer, &mut state)
            .await?;

        let mut skip_until_sync = false;

        // Main message loop
        loop {
            // Read more data if buffer is empty
            if buffer.is_empty() && stream.read_buf(&mut buffer).await? == 0 {
                info!("Client disconnected");
                break;
            }

            // Check if we have enough data for a message header
            if buffer.len() < 5 {
                // Read more data
                if stream.read_buf(&mut buffer).await? == 0 {
                    info!("Client disconnected");
                    break;
                }
                continue;
            }

            let msg_type = buffer[0];
            let length = u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]) as usize;

            // Check if we have the complete message
            if buffer.len() < length + 1 {
                // Read more data
                if stream.read_buf(&mut buffer).await? == 0 {
                    return Ok(());
                }
                continue;
            }

            // Process message
            match msg_type {
                b'Q' => {
                    // Simple query
                    let query = self.parse_query(&buffer[5..length + 1])?;
                    self.handle_query(&mut stream, &query).await?;
                }
                b'P' | b'B' | b'D' | b'E' => {
                    // Extended query protocol. After an error, the client
                    // expects everything up to its Sync to be skipped.
                    if !skip_until_sync {
                        let data = &buffer[5..length + 1];
                        let executor = &self.executor;
                        let protocol = &mut self.extended_protocol;
                        let outcome = match msg_type {
                            b'P' => protocol.handle_parse(&mut stream, data, executor).await,
                            b'B' => protocol.handle_bind(&mut stream, data).await,
                            b'D' => protocol.handle_describe(&mut stream, data, executor).await,
                            _ => protocol.handle_execute(&mut stream, data, executor).await,
                        };
                        match outcome {
                            Err(e @ YamlBaseError::Io(_)) => return Err(e),
                            Err(e) => {
                                let code = match e {
                                    YamlBaseError::SqlParse(_) => "42601",
                                    _ => "XX000",
                                };
                                self.send_error(&mut stream, code, &e.to_string()).await?;
                                skip_until_sync = true;
                            }
                            Ok(()) => {}
                        }
                    }
                }
                // Flush: every response is written as soon as it is ready.
                b'H' => {}
                b'C' if skip_until_sync => {}
                b'S' => {
                    // Sync (extended query protocol)
                    skip_until_sync = false;
                    self.extended_protocol.handle_sync(&mut stream).await?;
                }
                b'C' => {
                    // Close (extended query protocol)
                    let close_type = buffer[5];
                    let name_end = buffer[6..length + 1]
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(length - 5);
                    let name = std::str::from_utf8(&buffer[6..6 + name_end]).map_err(|_| {
                        YamlBaseError::Protocol("Invalid UTF-8 in close name".to_string())
                    })?;

                    if close_type == b'S' {
                        self.extended_protocol.close_statement(name);
                    } else if close_type == b'P' {
                        self.extended_protocol.close_portal(name);
                    }

                    // Send CloseComplete
                    let mut close_buf = BytesMut::new();
                    close_buf.put_u8(b'3');
                    close_buf.put_u32(4);
                    stream.write_all(&close_buf).await?;
                }
                b'F' => {
                    // Function call
                    PostgresFunctionProtocol::handle_function_call(
                        &mut stream,
                        &buffer[5..length + 1],
                    )
                    .await?;
                }
                b'X' => {
                    // Terminate
                    info!("Client requested termination");
                    break;
                }
                _ => {
                    debug!("Unhandled message type: {}", msg_type as char);
                    self.send_error(&mut stream, "XX000", "Unsupported operation")
                        .await?;
                }
            }

            // Remove the processed message from the buffer
            buffer.advance(length + 1);
        }

        Ok(())
    }

    async fn read_startup_message(
        &self,
        stream: &mut TcpStream,
        buffer: &mut BytesMut,
        state: &mut ConnectionState,
    ) -> crate::Result<()> {
        let startup = loop {
            Self::read_at_least(stream, buffer, 4).await?;
            let length = u32::from_be_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
            if !(8..=MAX_STARTUP_LENGTH).contains(&length) {
                return Err(YamlBaseError::Protocol(
                    "Invalid startup packet".to_string(),
                ));
            }
            Self::read_at_least(stream, buffer, length).await?;
            let packet = buffer.split_to(length);

            match u32::from_be_bytes([packet[4], packet[5], packet[6], packet[7]]) {
                // Encryption is not supported. After this answer the client
                // continues without it on the same connection.
                SSL_REQUEST | GSSENC_REQUEST => stream.write_all(b"N").await?,
                _ => break packet,
            }
        };

        // Parse startup parameters: key and value strings that end in NUL, up to
        // an empty key.
        let mut strings = startup[8..].split(|&byte| byte == 0);
        while let (Some(key), Some(value)) = (strings.next(), strings.next()) {
            if key.is_empty() {
                break;
            }
            let [key, value] = [key, value].map(|bytes| {
                std::str::from_utf8(bytes)
                    .map(str::to_string)
                    .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in startup".to_string()))
            });
            let (key, value) = (key?, value?);

            match key.as_str() {
                "user" => state.username = Some(value.clone()),
                "database" => state.database = Some(value.clone()),
                _ => {}
            }
            state.parameters.insert(key, value);
        }

        // Without a password request, a client that has no password can connect.
        if !self.config.allow_anonymous {
            self.send_auth_request(stream).await?;
            let password = self.read_password(stream, buffer).await?;

            if state.username.as_deref() != Some(&self.config.username)
                || password != self.config.password
            {
                debug!("Authentication failed for user {:?}", state.username);
                self.send_error(stream, "28P01", "Authentication failed")
                    .await?;
                return Err(YamlBaseError::Protocol("Authentication failed".to_string()));
            }
        }

        state.authenticated = true;
        self.send_auth_ok(stream, state).await
    }

    /// Read until the buffer holds at least `length` bytes.
    async fn read_at_least(
        stream: &mut TcpStream,
        buffer: &mut BytesMut,
        length: usize,
    ) -> crate::Result<()> {
        while buffer.len() < length {
            if stream.read_buf(buffer).await? == 0 {
                return Err(YamlBaseError::Protocol(
                    "Connection closed during startup".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Read a password message and remove it from the buffer.
    async fn read_password(
        &self,
        stream: &mut TcpStream,
        buffer: &mut BytesMut,
    ) -> crate::Result<String> {
        Self::read_at_least(stream, buffer, 5).await?;
        let length = u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]) as usize;
        if buffer[0] != b'p' || !(4..=MAX_PASSWORD_LENGTH).contains(&length) {
            return Err(YamlBaseError::Protocol(
                "Expected password message".to_string(),
            ));
        }
        Self::read_at_least(stream, buffer, 1 + length).await?;
        let message = buffer.split_to(1 + length);
        self.parse_password_message(&message[5..])
    }

    async fn send_auth_request(&self, stream: &mut TcpStream) -> crate::Result<()> {
        // Request clear text password authentication
        let mut buf = BytesMut::new();
        buf.put_u8(b'R');
        buf.put_u32(8); // Length
        buf.put_u32(3); // Clear text password

        stream.write_all(&buf).await?;
        Ok(())
    }

    async fn send_auth_ok(
        &self,
        stream: &mut TcpStream,
        state: &ConnectionState,
    ) -> crate::Result<()> {
        // Authentication OK
        let mut buf = BytesMut::new();
        buf.put_u8(b'R');
        buf.put_u32(8);
        buf.put_u32(0);
        stream.write_all(&buf).await?;

        // Send backend key data
        buf.clear();
        buf.put_u8(b'K');
        buf.put_u32(12);
        buf.put_u32(12345); // Process ID
        buf.put_u32(67890); // Secret key
        stream.write_all(&buf).await?;

        // Send parameter status messages - enhanced for better compatibility
        self.send_parameter_status(stream, "server_version", "14.0")
            .await?;
        self.send_parameter_status(stream, "server_encoding", "UTF8")
            .await?;
        self.send_parameter_status(stream, "client_encoding", "UTF8")
            .await?;
        self.send_parameter_status(stream, "DateStyle", "ISO, MDY")
            .await?;
        self.send_parameter_status(stream, "TimeZone", "UTC")
            .await?;
        self.send_parameter_status(stream, "integer_datetimes", "on")
            .await?;
        self.send_parameter_status(stream, "IntervalStyle", "postgres")
            .await?;
        self.send_parameter_status(stream, "standard_conforming_strings", "on")
            .await?;
        self.send_parameter_status(stream, "application_name", "")
            .await?;
        self.send_parameter_status(stream, "is_superuser", "off")
            .await?;
        self.send_parameter_status(
            stream,
            "session_authorization",
            &state.username.clone().unwrap_or_default(),
        )
        .await?;

        // Ready for query
        self.send_ready_for_query(stream).await?;

        Ok(())
    }

    async fn send_parameter_status(
        &self,
        stream: &mut TcpStream,
        name: &str,
        value: &str,
    ) -> crate::Result<()> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'S');
        let length = 4 + name.len() + 1 + value.len() + 1;
        buf.put_u32(length as u32);
        buf.put_slice(name.as_bytes());
        buf.put_u8(0);
        buf.put_slice(value.as_bytes());
        buf.put_u8(0);

        stream.write_all(&buf).await?;
        Ok(())
    }

    async fn send_ready_for_query(&self, stream: &mut TcpStream) -> crate::Result<()> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'Z');
        buf.put_u32(5);
        buf.put_u8(b'I'); // Idle

        stream.write_all(&buf).await?;
        Ok(())
    }

    /// Runs a statement against the catalog or the user's tables.
    async fn run(&self, statement: &Statement) -> crate::Result<QueryResult> {
        match self.catalog_router.route_statement(statement)? {
            Some(result) => Ok(result),
            None => self.executor.execute(statement).await,
        }
    }

    async fn handle_query(&self, stream: &mut TcpStream, query: &str) -> crate::Result<()> {
        debug!("Executing query: {}", query);

        // Check for COPY commands
        if PostgresCopyProtocol::is_copy_command(query) {
            match PostgresCopyProtocol::parse_copy_command(query) {
                Ok(copy_cmd) => {
                    // Execute the SELECT query from the COPY command
                    match CatalogRouter::parse(&copy_cmd.select_query) {
                        Ok(statements) if !statements.is_empty() => {
                            match self.run(&statements[0]).await {
                                Ok(result) => {
                                    PostgresCopyProtocol::handle_copy_to_stdout(
                                        stream,
                                        &result,
                                        copy_cmd.format,
                                    )
                                    .await?;
                                    self.send_ready_for_query(stream).await?;
                                    return Ok(());
                                }
                                Err(e) => {
                                    self.send_error(stream, "XX000", &e.to_string()).await?;
                                }
                            }
                        }
                        Ok(_) => {
                            self.send_error(stream, "42601", "Invalid COPY statement")
                                .await?;
                        }
                        Err(e) => {
                            self.send_error(
                                stream,
                                "42601",
                                &format!("Syntax error in COPY: {}", e),
                            )
                            .await?;
                        }
                    }
                }
                Err(e) => {
                    self.send_error(stream, "42601", &e.to_string()).await?;
                }
            }
            self.send_ready_for_query(stream).await?;
            return Ok(());
        }

        // Handle the settings and version queries clients send on connecting
        if let Some(result) = self.handle_catalog_query(query).await? {
            self.send_query_result(stream, &result).await?;
            self.send_ready_for_query(stream).await?;
            return Ok(());
        }

        // Parse SQL
        let statements = match CatalogRouter::parse(query) {
            Ok(stmts) => stmts,
            Err(e) => {
                self.send_error(stream, "42601", &format!("Syntax error: {}", e))
                    .await?;
                self.send_ready_for_query(stream).await?;
                return Ok(());
            }
        };

        for statement in statements {
            match self.run(&statement).await {
                Ok(result) => {
                    self.send_query_result(stream, &result).await?;
                }
                Err(e) => {
                    // An error ends the query, including its later statements.
                    self.send_error(stream, "XX000", &e.to_string()).await?;
                    break;
                }
            }
        }

        self.send_ready_for_query(stream).await?;
        Ok(())
    }

    async fn send_query_result(
        &self,
        stream: &mut TcpStream,
        result: &QueryResult,
    ) -> crate::Result<()> {
        // For empty results (like transaction commands), skip row description
        if !result.columns.is_empty() {
            // Send row description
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

                // Get the proper type OID based on the column's SQL type
                let type_oid = if i < result.column_types.len() {
                    Self::sql_type_to_oid(&result.column_types[i])
                } else {
                    25 // Default to TEXT if no type info
                };
                buf.put_u32(type_oid);

                buf.put_i16(-1); // Type size
                buf.put_i32(-1); // Type modifier
                buf.put_i16(0); // Format code (text)
            }

            stream.write_all(&buf).await?;
        }

        // Send data rows
        for row in &result.rows {
            let mut buf = BytesMut::new();
            buf.put_u8(b'D');

            // Calculate row length
            let mut row_length = 6; // 4 bytes for length + 2 bytes for field count
            for val in row {
                if matches!(val, Value::Null) {
                    row_length += 4; // Just 4 bytes for NULL (-1)
                } else {
                    let val_str = val.postgres_text();
                    row_length += 4 + val_str.len(); // 4 bytes for value length + value
                }
            }

            buf.put_u32(row_length as u32);
            buf.put_u16(row.len() as u16);

            // Send field values
            for val in row {
                if matches!(val, Value::Null) {
                    buf.put_i32(-1); // NULL
                } else {
                    let val_str = val.postgres_text();
                    buf.put_i32(val_str.len() as i32);
                    buf.put_slice(val_str.as_bytes());
                }
            }

            stream.write_all(&buf).await?;
        }

        // Send command complete
        let mut buf = BytesMut::new();
        buf.put_u8(b'C');
        let tag = if result.columns.is_empty() {
            // For transaction commands, use appropriate command tag
            "BEGIN".to_string() // This is generic - ideally we'd track the actual command
        } else {
            format!("SELECT {}", result.rows.len())
        };
        buf.put_u32(4 + tag.len() as u32 + 1);
        buf.put_slice(tag.as_bytes());
        buf.put_u8(0);

        stream.write_all(&buf).await?;
        Ok(())
    }

    async fn send_error(
        &self,
        stream: &mut TcpStream,
        code: &str,
        message: &str,
    ) -> crate::Result<()> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'E');

        let error_fields = vec![(b'S', "ERROR"), (b'C', code), (b'M', message)];

        let mut length = 4; // Length field
        for (_, val) in &error_fields {
            length += 1 + val.len() + 1; // Field type + value + null
        }
        length += 1; // Final null

        buf.put_u32(length as u32);

        for (field_type, val) in error_fields {
            buf.put_u8(field_type);
            buf.put_slice(val.as_bytes());
            buf.put_u8(0);
        }
        buf.put_u8(0); // End of fields

        stream.write_all(&buf).await?;
        Ok(())
    }

    fn parse_query(&self, data: &[u8]) -> crate::Result<String> {
        let end = data.iter().position(|&b| b == 0).unwrap_or(data.len());
        Ok(std::str::from_utf8(&data[..end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in query".to_string()))?
            .to_string())
    }

    fn parse_password_message(&self, data: &[u8]) -> crate::Result<String> {
        let end = data.iter().position(|&b| b == 0).unwrap_or(data.len());
        Ok(std::str::from_utf8(&data[..end])
            .map_err(|_| YamlBaseError::Protocol("Invalid UTF-8 in password".to_string()))?
            .to_string())
    }

    async fn handle_catalog_query(&self, query: &str) -> crate::Result<Option<QueryResult>> {
        let query_upper = query.trim().to_uppercase();

        // Handle common introspection queries
        if query_upper.contains("SELECT VERSION()") {
            let result = QueryResult {
                columns: vec!["version".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text(
                    "PostgreSQL 14.0 (YamlBase Mock Server)".to_string(),
                )]],
            };
            return Ok(Some(result));
        }

        if query_upper.contains("SELECT CURRENT_DATABASE()") {
            let result = QueryResult {
                columns: vec!["current_database".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text("postgres".to_string())]],
            };
            return Ok(Some(result));
        }

        if query_upper.contains("SELECT CURRENT_SCHEMA()") {
            let result = QueryResult {
                columns: vec!["current_schema".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text("public".to_string())]],
            };
            return Ok(Some(result));
        }

        if query_upper.starts_with("SHOW ") {
            return self.handle_show_command(query).await;
        }

        Ok(None)
    }

    async fn handle_show_command(&self, query: &str) -> crate::Result<Option<QueryResult>> {
        let query_upper = query.trim().to_uppercase();

        if query_upper.contains("SHOW SERVER_VERSION")
            || query_upper.contains("SHOW server_version")
        {
            let result = QueryResult {
                columns: vec!["server_version".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text("14.0".to_string())]],
            };
            return Ok(Some(result));
        }

        if query_upper.contains("SHOW CLIENT_ENCODING")
            || query_upper.contains("SHOW client_encoding")
        {
            let result = QueryResult {
                columns: vec!["client_encoding".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text("UTF8".to_string())]],
            };
            return Ok(Some(result));
        }

        if query_upper.contains("SHOW TIMEZONE") || query_upper.contains("SHOW timezone") {
            let result = QueryResult {
                columns: vec!["TimeZone".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text("UTC".to_string())]],
            };
            return Ok(Some(result));
        }

        if query_upper.contains("SHOW TRANSACTION ISOLATION LEVEL")
            || query_upper.contains("SHOW TRANSACTION_ISOLATION")
        {
            let result = QueryResult {
                columns: vec!["transaction_isolation".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text("read committed".to_string())]],
            };
            return Ok(Some(result));
        }

        if query_upper.contains("SHOW STANDARD_CONFORMING_STRINGS") {
            let result = QueryResult {
                columns: vec!["standard_conforming_strings".to_string()],
                column_types: vec![SqlType::Text],
                rows: vec![vec![Value::Text("on".to_string())]],
            };
            return Ok(Some(result));
        }

        if query_upper.contains("SHOW ALL") {
            let result = QueryResult {
                columns: vec![
                    "name".to_string(),
                    "setting".to_string(),
                    "description".to_string(),
                ],
                column_types: vec![SqlType::Text, SqlType::Text, SqlType::Text],
                rows: vec![
                    vec![
                        Value::Text("server_version".to_string()),
                        Value::Text("14.0".to_string()),
                        Value::Text("PostgreSQL version".to_string()),
                    ],
                    vec![
                        Value::Text("client_encoding".to_string()),
                        Value::Text("UTF8".to_string()),
                        Value::Text("Client character encoding".to_string()),
                    ],
                    vec![
                        Value::Text("TimeZone".to_string()),
                        Value::Text("UTC".to_string()),
                        Value::Text("Time zone".to_string()),
                    ],
                    vec![
                        Value::Text("DateStyle".to_string()),
                        Value::Text("ISO, MDY".to_string()),
                        Value::Text("Date display style".to_string()),
                    ],
                    vec![
                        Value::Text("transaction_isolation".to_string()),
                        Value::Text("read committed".to_string()),
                        Value::Text("Transaction isolation level".to_string()),
                    ],
                    vec![
                        Value::Text("standard_conforming_strings".to_string()),
                        Value::Text("on".to_string()),
                        Value::Text("Treat backslashes literally in string literals".to_string()),
                    ],
                ],
            };
            return Ok(Some(result));
        }

        Ok(None)
    }
}
