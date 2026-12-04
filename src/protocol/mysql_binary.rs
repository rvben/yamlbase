//! MySQL binary protocol: prepared statements (COM_STMT_*).
//!
//! A prepared statement stores its SQL with INFORMATION_SCHEMA references
//! rewritten and MySQL syntax preprocessed, so neither step ever sees a bound
//! value. On execute, the parameters are rendered as SQL literals into the
//! placeholder positions, and the statement is parsed and executed like a text
//! query, then encoded as a binary result set.

use bytes::{BufMut, BytesMut};
use chrono::{Datelike, Timelike};
use sqlparser::tokenizer::Token;
use std::collections::HashMap;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tracing::debug;

use crate::YamlBaseError;
use crate::database::Value;
use crate::protocol::mysql::preprocess_mysql_query;
use crate::protocol::mysql_errors::mysql_error_for;
use crate::protocol::mysql_information_schema::MySqlInformationSchema;
use crate::protocol::mysql_tokens::tokenize;
use crate::sql::executor::QueryResult;
use crate::sql::mysql_scalar;
use crate::sql::{QueryExecutor, SqlDialect, parse_sql_with_dialect};

// MySQL Binary Protocol Commands
const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const COM_STMT_SEND_LONG_DATA: u8 = 0x18;
const COM_STMT_CLOSE: u8 = 0x19;
const COM_STMT_RESET: u8 = 0x1a;

// Error codes
const ER_PARSE_ERROR: u16 = 1064;
const ER_EMPTY_QUERY: u16 = 1065;
const ER_WRONG_ARGUMENTS: u16 = 1210;
const ER_UNKNOWN_STMT_HANDLER: u16 = 1243;
const ER_UNSUPPORTED_PS: u16 = 1295;

// Column Types for Binary Protocol
const MYSQL_TYPE_DECIMAL: u8 = 0x00;
const MYSQL_TYPE_TINY: u8 = 0x01;
const MYSQL_TYPE_SHORT: u8 = 0x02;
const MYSQL_TYPE_LONG: u8 = 0x03;
const MYSQL_TYPE_FLOAT: u8 = 0x04;
const MYSQL_TYPE_DOUBLE: u8 = 0x05;
const MYSQL_TYPE_NULL: u8 = 0x06;
const MYSQL_TYPE_TIMESTAMP: u8 = 0x07;
const MYSQL_TYPE_LONGLONG: u8 = 0x08;
const MYSQL_TYPE_INT24: u8 = 0x09;
const MYSQL_TYPE_DATE: u8 = 0x0a;
const MYSQL_TYPE_TIME: u8 = 0x0b;
const MYSQL_TYPE_DATETIME: u8 = 0x0c;
const MYSQL_TYPE_YEAR: u8 = 0x0d;
const MYSQL_TYPE_VARCHAR: u8 = 0x0f;
const MYSQL_TYPE_BIT: u8 = 0x10;
const MYSQL_TYPE_JSON: u8 = 0xf5;
const MYSQL_TYPE_NEWDECIMAL: u8 = 0xf6;
const MYSQL_TYPE_ENUM: u8 = 0xf7;
const MYSQL_TYPE_SET: u8 = 0xf8;
const MYSQL_TYPE_TINY_BLOB: u8 = 0xf9;
const MYSQL_TYPE_MEDIUM_BLOB: u8 = 0xfa;
const MYSQL_TYPE_LONG_BLOB: u8 = 0xfb;
const MYSQL_TYPE_BLOB: u8 = 0xfc;
const MYSQL_TYPE_VAR_STRING: u8 = 0xfd;
const MYSQL_TYPE_STRING: u8 = 0xfe;

/// The connection state a binary protocol command runs against.
#[derive(Clone, Copy)]
pub struct BinaryContext<'a> {
    /// The client negotiated CLIENT_DEPRECATE_EOF (no EOF packets in result sets).
    pub deprecate_eof: bool,
    /// Server status flags to report in OK and EOF packets.
    pub status_flags: u16,
    /// Runs statements for this connection's database.
    pub executor: &'a QueryExecutor,
    /// Answers INFORMATION_SCHEMA queries.
    pub catalog: &'a MySqlInformationSchema,
}

#[derive(Debug, Clone)]
struct PreparedStatement {
    /// The statement as it runs, with its `?` placeholders unbound.
    template: String,
    /// Byte offsets of the `?` placeholders in `template`.
    placeholders: Vec<usize>,
    /// For a statement that reads the INFORMATION_SCHEMA catalog: whether the
    /// catalog provides every table it references.
    catalog_tables_known: Option<bool>,
    /// Parameter types from the last execute that bound types
    /// (type code, unsigned flag), reused when a later execute omits them.
    param_types: Vec<(u8, bool)>,
    /// Values sent with COM_STMT_SEND_LONG_DATA since the last execute or
    /// reset, by parameter index.
    long_data: HashMap<usize, Vec<u8>>,
}

pub struct MySqlBinaryProtocol {
    statements: HashMap<u32, PreparedStatement>,
    next_stmt_id: u32,
}

/// Byte offsets of the `?` placeholders outside string literals, quoted
/// identifiers and comments. `None` when the SQL cannot be tokenized.
fn placeholder_offsets(query: &str) -> Option<Vec<usize>> {
    Some(
        tokenize(query)?
            .into_iter()
            .filter(|t| matches!(&t.token, Token::Placeholder(p) if p == "?"))
            .map(|t| t.start)
            .collect(),
    )
}

/// Replaces the placeholders at `offsets` with `literals`, in order.
fn bind_literals(query: &str, offsets: &[usize], literals: &[String]) -> String {
    let mut bound = String::with_capacity(query.len());
    let mut last = 0usize;
    for (offset, literal) in offsets.iter().zip(literals) {
        bound.push_str(&query[last..*offset]);
        bound.push_str(literal);
        last = offset + 1;
    }
    bound.push_str(&query[last..]);
    bound
}

fn quote_string(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// Cursor over the parameter section of a COM_STMT_EXECUTE payload.
struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let slice = self.data.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_le_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Option<u32> {
        self.take(4)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn lenenc_int(&mut self) -> Option<u64> {
        match self.u8()? {
            n @ 0..=250 => Some(u64::from(n)),
            0xfc => self.u16().map(u64::from),
            0xfd => self
                .take(3)
                .map(|b| u64::from(b[0]) | u64::from(b[1]) << 8 | u64::from(b[2]) << 16),
            0xfe => self.take(8).map(|b| {
                let mut a = [0u8; 8];
                a.copy_from_slice(b);
                u64::from_le_bytes(a)
            }),
            _ => None,
        }
    }

    fn lenenc_str(&mut self) -> Option<&'a str> {
        let len = usize::try_from(self.lenenc_int()?).ok()?;
        std::str::from_utf8(self.take(len)?).ok()
    }
}

/// Renders one binary-protocol parameter value as a SQL literal.
fn read_param_literal(r: &mut Reader, type_code: u8, unsigned: bool) -> Option<String> {
    Some(match type_code {
        MYSQL_TYPE_NULL => "NULL".to_string(),
        MYSQL_TYPE_TINY => {
            let b = r.u8()?;
            if unsigned {
                b.to_string()
            } else {
                (b as i8).to_string()
            }
        }
        MYSQL_TYPE_SHORT | MYSQL_TYPE_YEAR => {
            let v = r.u16()?;
            if unsigned {
                v.to_string()
            } else {
                (v as i16).to_string()
            }
        }
        MYSQL_TYPE_LONG | MYSQL_TYPE_INT24 => {
            let v = r.u32()?;
            if unsigned {
                v.to_string()
            } else {
                (v as i32).to_string()
            }
        }
        MYSQL_TYPE_LONGLONG => {
            let b = r.take(8)?;
            let mut a = [0u8; 8];
            a.copy_from_slice(b);
            let v = u64::from_le_bytes(a);
            if unsigned {
                v.to_string()
            } else {
                (v as i64).to_string()
            }
        }
        MYSQL_TYPE_FLOAT => {
            let v = f32::from_bits(r.u32()?);
            if v.is_finite() {
                v.to_string()
            } else {
                "NULL".to_string()
            }
        }
        MYSQL_TYPE_DOUBLE => {
            let b = r.take(8)?;
            let mut a = [0u8; 8];
            a.copy_from_slice(b);
            let v = f64::from_le_bytes(a);
            if v.is_finite() {
                v.to_string()
            } else {
                "NULL".to_string()
            }
        }
        MYSQL_TYPE_DATE | MYSQL_TYPE_DATETIME | MYSQL_TYPE_TIMESTAMP => {
            let len = r.u8()?;
            let (mut y, mut mo, mut d, mut h, mut mi, mut s, mut us) =
                (0u16, 0u8, 0u8, 0u8, 0u8, 0u8, 0u32);
            if len >= 4 {
                y = r.u16()?;
                mo = r.u8()?;
                d = r.u8()?;
            }
            if len >= 7 {
                h = r.u8()?;
                mi = r.u8()?;
                s = r.u8()?;
            }
            if len >= 11 {
                us = r.u32()?;
            }
            if type_code == MYSQL_TYPE_DATE {
                quote_string(&format!("{y:04}-{mo:02}-{d:02}"))
            } else if us > 0 {
                quote_string(&format!(
                    "{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}"
                ))
            } else {
                quote_string(&format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}"))
            }
        }
        MYSQL_TYPE_TIME => {
            let len = r.u8()?;
            let (mut neg, mut days, mut h, mut mi, mut s, mut us) =
                (0u8, 0u32, 0u8, 0u8, 0u8, 0u32);
            if len >= 8 {
                neg = r.u8()?;
                days = r.u32()?;
                h = r.u8()?;
                mi = r.u8()?;
                s = r.u8()?;
            }
            if len >= 12 {
                us = r.u32()?;
            }
            let hours = days * 24 + u32::from(h);
            let sign = if neg != 0 { "-" } else { "" };
            if us > 0 {
                quote_string(&format!("{sign}{hours:02}:{mi:02}:{s:02}.{us:06}"))
            } else {
                quote_string(&format!("{sign}{hours:02}:{mi:02}:{s:02}"))
            }
        }
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => {
            // Decimal text is numeric; anything else is quoted so it cannot inject SQL.
            let text = r.lenenc_str()?;
            if text.parse::<f64>().is_ok()
                && text
                    .chars()
                    .all(|c| c.is_ascii_digit() || matches!(c, '-' | '.'))
            {
                text.to_string()
            } else {
                quote_string(text)
            }
        }
        MYSQL_TYPE_VARCHAR
        | MYSQL_TYPE_VAR_STRING
        | MYSQL_TYPE_STRING
        | MYSQL_TYPE_JSON
        | MYSQL_TYPE_ENUM
        | MYSQL_TYPE_SET
        | MYSQL_TYPE_BIT
        | MYSQL_TYPE_TINY_BLOB
        | MYSQL_TYPE_MEDIUM_BLOB
        | MYSQL_TYPE_LONG_BLOB
        | MYSQL_TYPE_BLOB => quote_string(r.lenenc_str()?),
        _ => return None,
    })
}

/// Decodes the parameters of a COM_STMT_EXECUTE payload (after the 4-byte
/// statement id) into SQL literals, remembering newly bound types. A parameter
/// sent with COM_STMT_SEND_LONG_DATA takes its value from `long_data` and has
/// none in the payload.
fn decode_params(
    payload: &[u8],
    stmt: &mut PreparedStatement,
    long_data: &HashMap<usize, Vec<u8>>,
) -> Option<Vec<String>> {
    let count = stmt.placeholders.len();
    if count == 0 {
        return Some(Vec::new());
    }

    // flags (1) + iteration count (4)
    let mut r = Reader {
        data: payload,
        pos: 5,
    };
    let bitmap = r.take(count.div_ceil(8))?.to_vec();
    if r.u8()? == 1 {
        let mut types = Vec::with_capacity(count);
        for _ in 0..count {
            let code = r.u8()?;
            let flag = r.u8()?;
            types.push((code, flag & 0x80 != 0));
        }
        stmt.param_types = types;
    }
    if stmt.param_types.len() != count {
        return None;
    }

    let mut literals = Vec::with_capacity(count);
    for (i, (code, unsigned)) in stmt.param_types.iter().enumerate() {
        if bitmap[i / 8] & (1 << (i % 8)) != 0 {
            literals.push("NULL".to_string());
        } else if let Some(bytes) = long_data.get(&i) {
            literals.push(quote_string(std::str::from_utf8(bytes).ok()?));
        } else {
            literals.push(read_param_literal(&mut r, *code, *unsigned)?);
        }
    }
    Some(literals)
}

impl MySqlBinaryProtocol {
    pub fn new() -> Self {
        Self {
            statements: HashMap::new(),
            next_stmt_id: 1,
        }
    }

    pub async fn handle_binary_command(
        &mut self,
        command: u8,
        payload: &[u8],
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        ctx: BinaryContext<'_>,
    ) -> crate::Result<bool> {
        match command {
            COM_STMT_PREPARE => {
                self.handle_stmt_prepare(payload, stream, sequence_id, ctx)
                    .await?;
                Ok(true)
            }
            COM_STMT_EXECUTE => {
                self.handle_stmt_execute(payload, stream, sequence_id, ctx)
                    .await?;
                Ok(true)
            }
            COM_STMT_SEND_LONG_DATA => {
                self.handle_stmt_send_long_data(payload);
                Ok(true)
            }
            COM_STMT_CLOSE => {
                self.handle_stmt_close(payload)?;
                Ok(true)
            }
            COM_STMT_RESET => {
                self.handle_stmt_reset(payload, stream, sequence_id, ctx)
                    .await?;
                Ok(true)
            }
            _ => Ok(false), // Not a binary protocol command
        }
    }

    async fn handle_stmt_prepare(
        &mut self,
        payload: &[u8],
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        ctx: BinaryContext<'_>,
    ) -> crate::Result<()> {
        let query = std::str::from_utf8(payload).map_err(|_| {
            YamlBaseError::Protocol("Invalid UTF-8 in prepared statement".to_string())
        })?;

        debug!("Preparing statement: {}", query);

        let Some(param_count) = placeholder_offsets(query).map(|p| p.len()) else {
            return self
                .send_error(
                    stream,
                    sequence_id,
                    ER_PARSE_ERROR,
                    "42000",
                    "Syntax error: invalid SQL",
                )
                .await;
        };

        // Rewrite and preprocess the statement once, before any value is bound,
        // so neither step can alter a parameter.
        let catalog_query = if query.to_uppercase().contains("INFORMATION_SCHEMA") {
            ctx.catalog.rewrite_query(query)
        } else {
            None
        };
        let template = preprocess_mysql_query(
            catalog_query
                .as_ref()
                .map_or(query, |catalog_query| catalog_query.sql.as_str()),
        );
        let placeholders = match placeholder_offsets(&template) {
            Some(placeholders) if placeholders.len() == param_count => placeholders,
            _ => {
                return self
                    .send_error(
                        stream,
                        sequence_id,
                        ER_UNSUPPORTED_PS,
                        "HY000",
                        "This command is not supported in the prepared statement protocol yet",
                    )
                    .await;
            }
        };

        // Validate the statement now, as MySQL does, with NULL in every parameter slot.
        let nulls = vec!["NULL".to_string(); param_count];
        let probe = bind_literals(&template, &placeholders, &nulls);
        match parse_sql_with_dialect(&probe, SqlDialect::MySQL) {
            Err(e) => {
                return self
                    .send_error(
                        stream,
                        sequence_id,
                        ER_PARSE_ERROR,
                        "42000",
                        &format!("Syntax error: {e}"),
                    )
                    .await;
            }
            Ok(stmts) if stmts.is_empty() => {
                return self
                    .send_error(
                        stream,
                        sequence_id,
                        ER_EMPTY_QUERY,
                        "42000",
                        "Query was empty",
                    )
                    .await;
            }
            Ok(stmts) if stmts.len() > 1 => {
                return self
                    .send_error(
                        stream,
                        sequence_id,
                        ER_UNSUPPORTED_PS,
                        "HY000",
                        "This command is not supported in the prepared statement protocol yet",
                    )
                    .await;
            }
            Ok(_) => {}
        }

        let stmt_id = self.next_stmt_id;
        self.next_stmt_id = self.next_stmt_id.wrapping_add(1).max(1);
        self.statements.insert(
            stmt_id,
            PreparedStatement {
                template,
                placeholders,
                catalog_tables_known: catalog_query
                    .map(|catalog_query| catalog_query.all_tables_known),
                param_types: Vec::new(),
                long_data: HashMap::new(),
            },
        );

        // STMT_PREPARE_OK. The result columns are reported with each execute
        // response, so the prepare response announces none.
        let mut packet = BytesMut::new();
        packet.put_u8(0x00);
        packet.put_u32_le(stmt_id);
        packet.put_u16_le(0); // columns
        packet.put_u16_le(param_count as u16);
        packet.put_u8(0); // reserved
        packet.put_u16_le(0); // warnings
        self.write_packet(stream, sequence_id, &packet).await?;

        // One definition per parameter, then an EOF unless the client negotiated DEPRECATE_EOF.
        if param_count > 0 {
            for _ in 0..param_count {
                let mut def = BytesMut::new();
                for part in ["def", "", "", "", "?", ""] {
                    self.put_lenenc_string(&mut def, part);
                }
                def.put_u8(0x0c);
                def.put_u16_le(63); // binary collation
                def.put_u32_le(0);
                def.put_u8(MYSQL_TYPE_VAR_STRING);
                def.put_u16_le(0);
                def.put_u8(0);
                def.put_u16_le(0);
                self.write_packet(stream, sequence_id, &def).await?;
            }
            if !ctx.deprecate_eof {
                self.write_eof(stream, sequence_id, ctx).await?;
            }
        }

        Ok(())
    }

    async fn handle_stmt_execute(
        &mut self,
        payload: &[u8],
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        ctx: BinaryContext<'_>,
    ) -> crate::Result<()> {
        if payload.len() < 4 {
            return Err(YamlBaseError::Protocol(
                "Invalid STMT_EXECUTE packet".to_string(),
            ));
        }

        let stmt_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
        debug!("Executing prepared statement ID: {}", stmt_id);

        let Some(stmt) = self.statements.get_mut(&stmt_id) else {
            return self
                .send_error(
                    stream,
                    sequence_id,
                    ER_UNKNOWN_STMT_HANDLER,
                    "HY000",
                    &format!("Unknown prepared statement handler ({stmt_id}) given to mysqld_stmt_execute"),
                )
                .await;
        };

        // Long data belongs to one execute, whether or not it succeeds.
        let long_data = std::mem::take(&mut stmt.long_data);
        let Some(literals) = decode_params(&payload[4..], stmt, &long_data) else {
            return self
                .send_error(
                    stream,
                    sequence_id,
                    ER_WRONG_ARGUMENTS,
                    "HY000",
                    "Incorrect arguments to mysqld_stmt_execute",
                )
                .await;
        };

        let catalog_tables_known = stmt.catalog_tables_known;
        if catalog_tables_known == Some(false) {
            // Catalog tables this server does not model answer with no rows.
            let empty = QueryResult {
                columns: vec!["result".to_string()],
                column_types: vec![crate::yaml::schema::SqlType::Text],
                rows: Vec::new(),
            };
            return self
                .send_binary_result_set(stream, sequence_id, &empty, ctx)
                .await;
        }
        let sql = bind_literals(&stmt.template, &stmt.placeholders, &literals);
        let statement = match parse_sql_with_dialect(&sql, SqlDialect::MySQL) {
            Ok(mut stmts) if stmts.len() == 1 => stmts.remove(0),
            Ok(_) => {
                return self
                    .send_error(
                        stream,
                        sequence_id,
                        ER_UNSUPPORTED_PS,
                        "HY000",
                        "This command is not supported in the prepared statement protocol yet",
                    )
                    .await;
            }
            Err(e) => {
                return self
                    .send_error(
                        stream,
                        sequence_id,
                        ER_PARSE_ERROR,
                        "42000",
                        &format!("Syntax error: {e}"),
                    )
                    .await;
            }
        };

        let outcome = if catalog_tables_known.is_some() {
            ctx.catalog.execute(ctx.executor, &statement).await
        } else {
            ctx.executor.execute(&statement).await
        };
        match outcome {
            Ok(result) if result.columns.is_empty() && result.rows.is_empty() => {
                self.send_ok(stream, sequence_id, ctx).await
            }
            Ok(result) => {
                self.send_binary_result_set(stream, sequence_id, &result, ctx)
                    .await
            }
            Err(e) => {
                let err = mysql_error_for(&e);
                self.send_error(stream, sequence_id, err.code, err.sql_state, &err.message)
                    .await
            }
        }
    }

    /// Buffers a chunk of a parameter value for the next execute. MySQL sends
    /// no response to this command, so a chunk for an unknown statement or
    /// parameter is dropped without one.
    fn handle_stmt_send_long_data(&mut self, payload: &[u8]) {
        let Some((header, chunk)) = payload.split_at_checked(6) else {
            return;
        };
        let stmt_id = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let param = usize::from(u16::from_le_bytes([header[4], header[5]]));
        if let Some(stmt) = self.statements.get_mut(&stmt_id)
            && param < stmt.placeholders.len()
        {
            stmt.long_data
                .entry(param)
                .or_default()
                .extend_from_slice(chunk);
        }
    }

    fn handle_stmt_close(&mut self, payload: &[u8]) -> crate::Result<()> {
        if payload.len() < 4 {
            return Err(YamlBaseError::Protocol(
                "Invalid STMT_CLOSE packet".to_string(),
            ));
        }

        let stmt_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);

        debug!("Closing prepared statement ID: {}", stmt_id);

        self.statements.remove(&stmt_id);

        // STMT_CLOSE doesn't send a response
        Ok(())
    }

    async fn handle_stmt_reset(
        &mut self,
        payload: &[u8],
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        ctx: BinaryContext<'_>,
    ) -> crate::Result<()> {
        if payload.len() < 4 {
            return Err(YamlBaseError::Protocol(
                "Invalid STMT_RESET packet".to_string(),
            ));
        }

        let stmt_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);

        debug!("Resetting prepared statement ID: {}", stmt_id);

        let Some(stmt) = self.statements.get_mut(&stmt_id) else {
            return self
                .send_error(
                    stream,
                    sequence_id,
                    ER_UNKNOWN_STMT_HANDLER,
                    "HY000",
                    &format!(
                        "Unknown prepared statement handler ({stmt_id}) given to mysqld_stmt_reset"
                    ),
                )
                .await;
        };
        // Reset discards buffered long data; the bound parameter types stay,
        // since the client does not resend them.
        stmt.long_data.clear();

        self.send_ok(stream, sequence_id, ctx).await
    }

    async fn send_ok(
        &self,
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        ctx: BinaryContext<'_>,
    ) -> crate::Result<()> {
        let mut packet = BytesMut::new();
        packet.put_u8(0x00);
        packet.put_u8(0x00); // affected rows
        packet.put_u8(0x00); // last insert id
        packet.put_u16_le(ctx.status_flags);
        packet.put_u16_le(0); // warnings
        self.write_packet(stream, sequence_id, &packet).await
    }

    async fn send_error(
        &self,
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        code: u16,
        sql_state: &str,
        message: &str,
    ) -> crate::Result<()> {
        let mut packet = BytesMut::new();
        packet.put_u8(0xff);
        packet.put_u16_le(code);
        packet.put_u8(b'#');
        packet.put_slice(sql_state.as_bytes());
        packet.put_slice(message.as_bytes());
        self.write_packet(stream, sequence_id, &packet).await
    }

    async fn write_eof(
        &self,
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        ctx: BinaryContext<'_>,
    ) -> crate::Result<()> {
        let mut packet = BytesMut::new();
        packet.put_u8(0xfe);
        packet.put_u16_le(0); // warnings
        packet.put_u16_le(ctx.status_flags);
        self.write_packet(stream, sequence_id, &packet).await
    }

    /// The wire type for a result column: the declared type when every value
    /// can be encoded as it, otherwise a string type.
    fn column_wire_type(
        &self,
        sql_type: &crate::yaml::schema::SqlType,
        result: &QueryResult,
        index: usize,
    ) -> u8 {
        let declared = self.sql_type_to_mysql_type(sql_type);
        let fits = result
            .rows
            .iter()
            .filter_map(|r| r.get(index))
            .all(|v| match (declared, v) {
                (_, Value::Null) => true,
                (MYSQL_TYPE_TINY, Value::Integer(i)) => i8::try_from(*i).is_ok(),
                (MYSQL_TYPE_TINY, Value::Boolean(_)) => true,
                (MYSQL_TYPE_LONG, Value::Integer(i)) => i32::try_from(*i).is_ok(),
                (MYSQL_TYPE_LONGLONG, Value::Integer(_)) => true,
                (MYSQL_TYPE_FLOAT, Value::Float(_)) => true,
                (MYSQL_TYPE_DOUBLE, Value::Double(_)) => true,
                (MYSQL_TYPE_DATE, Value::Date(_)) => true,
                (MYSQL_TYPE_TIMESTAMP, Value::Timestamp(_)) => true,
                (MYSQL_TYPE_TIME, Value::Time(_)) => true,
                (MYSQL_TYPE_JSON, Value::Json(_) | Value::Text(_)) => true,
                (
                    MYSQL_TYPE_VARCHAR
                    | MYSQL_TYPE_VAR_STRING
                    | MYSQL_TYPE_STRING
                    | MYSQL_TYPE_NEWDECIMAL,
                    _,
                ) => true,
                _ => false,
            });
        if fits {
            declared
        } else {
            MYSQL_TYPE_VAR_STRING
        }
    }

    async fn send_binary_result_set(
        &self,
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        result: &QueryResult,
        ctx: BinaryContext<'_>,
    ) -> crate::Result<()> {
        debug!(
            "Sending binary result set with {} columns and {} rows",
            result.columns.len(),
            result.rows.len()
        );

        let mut packet = BytesMut::new();
        self.put_lenenc_int(&mut packet, result.columns.len() as u64);
        self.write_packet(stream, sequence_id, &packet).await?;

        let wire_types: Vec<u8> = (0..result.columns.len())
            .map(|i| {
                let sql_type = result
                    .column_types
                    .get(i)
                    .unwrap_or(&crate::yaml::schema::SqlType::Text);
                self.column_wire_type(sql_type, result, i)
            })
            .collect();

        for (column_name, wire_type) in result.columns.iter().zip(&wire_types) {
            let mut col = BytesMut::new();
            for part in ["def", "", "", ""] {
                self.put_lenenc_string(&mut col, part);
            }
            self.put_lenenc_string(&mut col, column_name);
            self.put_lenenc_string(&mut col, column_name);
            col.put_u8(0x0c);
            col.put_u16_le(33); // utf8mb4
            col.put_u32_le(255);
            col.put_u8(*wire_type);
            col.put_u16_le(0); // flags
            col.put_u8(0); // decimals
            col.put_u16_le(0);
            self.write_packet(stream, sequence_id, &col).await?;
        }

        if !ctx.deprecate_eof {
            self.write_eof(stream, sequence_id, ctx).await?;
        }

        for row in &result.rows {
            let mut row_packet = BytesMut::new();
            row_packet.put_u8(0x00);

            // NULL bitmap with a 2-bit offset
            let mut null_bitmap = vec![0u8; (result.columns.len() + 7 + 2) / 8];
            for (i, value) in row.iter().enumerate() {
                if matches!(value, Value::Null) {
                    null_bitmap[(i + 2) / 8] |= 1 << ((i + 2) % 8);
                }
            }
            row_packet.put_slice(&null_bitmap);

            for (value, wire_type) in row.iter().zip(&wire_types) {
                self.encode_binary_value(&mut row_packet, value, *wire_type);
            }

            self.write_packet(stream, sequence_id, &row_packet).await?;
        }

        if ctx.deprecate_eof {
            // OK packet with the EOF marker terminates the result set
            let mut ok = BytesMut::new();
            ok.put_u8(0xfe);
            ok.put_u8(0x00);
            ok.put_u8(0x00);
            ok.put_u16_le(ctx.status_flags);
            ok.put_u16_le(0);
            self.write_packet(stream, sequence_id, &ok).await
        } else {
            self.write_eof(stream, sequence_id, ctx).await
        }
    }

    fn sql_type_to_mysql_type(&self, sql_type: &crate::yaml::schema::SqlType) -> u8 {
        match sql_type {
            crate::yaml::schema::SqlType::Integer => MYSQL_TYPE_LONG,
            crate::yaml::schema::SqlType::BigInt => MYSQL_TYPE_LONGLONG,
            crate::yaml::schema::SqlType::Boolean => MYSQL_TYPE_TINY,
            crate::yaml::schema::SqlType::Float => MYSQL_TYPE_FLOAT,
            crate::yaml::schema::SqlType::Double => MYSQL_TYPE_DOUBLE,
            crate::yaml::schema::SqlType::Decimal(_, _) => MYSQL_TYPE_NEWDECIMAL,
            crate::yaml::schema::SqlType::Date => MYSQL_TYPE_DATE,
            crate::yaml::schema::SqlType::Time => MYSQL_TYPE_TIME,
            crate::yaml::schema::SqlType::Timestamp => MYSQL_TYPE_TIMESTAMP,
            crate::yaml::schema::SqlType::Text => MYSQL_TYPE_VAR_STRING,
            crate::yaml::schema::SqlType::Varchar(_) => MYSQL_TYPE_VARCHAR,
            crate::yaml::schema::SqlType::Char(_) => MYSQL_TYPE_STRING,
            crate::yaml::schema::SqlType::Json => MYSQL_TYPE_JSON,
            crate::yaml::schema::SqlType::Uuid => MYSQL_TYPE_STRING,
        }
    }

    /// Encodes a non-NULL value as `wire_type` (chosen by `column_wire_type`,
    /// so the value is known to fit). NULLs are carried by the row bitmap.
    fn encode_binary_value(&self, packet: &mut BytesMut, value: &Value, wire_type: u8) {
        match (wire_type, value) {
            (_, Value::Null) => {}
            (MYSQL_TYPE_TINY, Value::Integer(i)) => packet.put_i8(*i as i8),
            (MYSQL_TYPE_TINY, Value::Boolean(b)) => packet.put_u8(u8::from(*b)),
            (MYSQL_TYPE_LONG, Value::Integer(i)) => packet.put_i32_le(*i as i32),
            (MYSQL_TYPE_LONGLONG, Value::Integer(i)) => packet.put_i64_le(*i),
            (MYSQL_TYPE_FLOAT, Value::Float(f)) => packet.put_f32_le(*f),
            (MYSQL_TYPE_DOUBLE, Value::Double(f)) => packet.put_f64_le(*f),
            (MYSQL_TYPE_DATE, Value::Date(d)) => {
                packet.put_u8(4);
                packet.put_u16_le(d.year() as u16);
                packet.put_u8(d.month() as u8);
                packet.put_u8(d.day() as u8);
            }
            (MYSQL_TYPE_TIMESTAMP, Value::Timestamp(dt)) => {
                let has_micros = dt.nanosecond() != 0;
                let has_time = has_micros || dt.hour() != 0 || dt.minute() != 0 || dt.second() != 0;
                packet.put_u8(if has_micros {
                    11
                } else if has_time {
                    7
                } else {
                    4
                });
                packet.put_u16_le(dt.year() as u16);
                packet.put_u8(dt.month() as u8);
                packet.put_u8(dt.day() as u8);
                if has_time {
                    packet.put_u8(dt.hour() as u8);
                    packet.put_u8(dt.minute() as u8);
                    packet.put_u8(dt.second() as u8);
                }
                if has_micros {
                    packet.put_u32_le(dt.nanosecond() / 1000);
                }
            }
            (MYSQL_TYPE_TIME, Value::Time(t)) => {
                let micros = t.nanosecond() / 1000;
                if micros != 0 {
                    packet.put_u8(12);
                } else if t.num_seconds_from_midnight() != 0 {
                    packet.put_u8(8);
                } else {
                    // 00:00:00 is sent with no fields.
                    packet.put_u8(0);
                    return;
                }
                packet.put_u8(0); // not negative
                packet.put_u32_le(0); // days
                packet.put_u8(t.hour() as u8);
                packet.put_u8(t.minute() as u8);
                packet.put_u8(t.second() as u8);
                if micros != 0 {
                    packet.put_u32_le(micros);
                }
            }
            (_, Value::Text(s)) => self.put_lenenc_string(packet, s),
            (_, Value::Json(j)) => {
                self.put_lenenc_string(packet, &mysql_scalar::json_to_mysql_text(j))
            }
            (_, other) => self.put_lenenc_string(packet, &other.to_string()),
        }
    }

    fn put_lenenc_int(&self, packet: &mut BytesMut, value: u64) {
        if value < 251 {
            packet.put_u8(value as u8);
        } else if value < 65536 {
            packet.put_u8(0xfc);
            packet.put_u16_le(value as u16);
        } else if value < 16777216 {
            packet.put_u8(0xfd);
            packet.put_u8((value & 0xff) as u8);
            packet.put_u8(((value >> 8) & 0xff) as u8);
            packet.put_u8(((value >> 16) & 0xff) as u8);
        } else {
            packet.put_u8(0xfe);
            packet.put_u64_le(value);
        }
    }

    fn put_lenenc_string(&self, packet: &mut BytesMut, s: &str) {
        let bytes = s.as_bytes();
        self.put_lenenc_int(packet, bytes.len() as u64);
        packet.put_slice(bytes);
    }

    async fn write_packet(
        &self,
        stream: &mut TcpStream,
        sequence_id: &mut u8,
        payload: &[u8],
    ) -> crate::Result<()> {
        let mut packet = BytesMut::with_capacity(4 + payload.len());

        // Length (3 bytes)
        packet.put_u8((payload.len() & 0xff) as u8);
        packet.put_u8(((payload.len() >> 8) & 0xff) as u8);
        packet.put_u8(((payload.len() >> 16) & 0xff) as u8);

        // Sequence ID
        packet.put_u8(*sequence_id);
        *sequence_id = sequence_id.wrapping_add(1);

        // Payload
        packet.put_slice(payload);

        stream.write_all(&packet).await?;
        stream.flush().await?;

        Ok(())
    }
}

impl Default for MySqlBinaryProtocol {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stmt(query: &str) -> PreparedStatement {
        PreparedStatement {
            template: query.to_string(),
            placeholders: placeholder_offsets(query).expect("tokenizes"),
            catalog_tables_known: None,
            param_types: Vec::new(),
            long_data: HashMap::new(),
        }
    }

    #[test]
    fn placeholders_skip_literals_comments_and_quoted_identifiers() {
        let q = "SELECT '?', `a?b`, \"?\" FROM t -- why?\nWHERE x = ? /* ? */ AND y = ?";
        let offsets = placeholder_offsets(q).unwrap();
        assert_eq!(offsets.len(), 2);
        assert!(offsets.iter().all(|&o| &q[o..=o] == "?"));
    }

    #[test]
    fn placeholder_offsets_are_byte_offsets_after_multibyte_text() {
        let q = "SELECT 'héllo wörld',\n 'ü' FROM t WHERE a = ?";
        let offsets = placeholder_offsets(q).unwrap();
        assert_eq!(offsets.len(), 1);
        assert_eq!(&q[offsets[0]..], "?");
    }

    #[test]
    fn binding_replaces_only_placeholders() {
        let q = "SELECT '?' WHERE a = ? AND b = ?";
        let offsets = placeholder_offsets(q).unwrap();
        let bound = bind_literals(q, &offsets, &["1".to_string(), "'x'".to_string()]);
        assert_eq!(bound, "SELECT '?' WHERE a = 1 AND b = 'x'");
    }

    #[test]
    fn strings_are_escaped() {
        assert_eq!(quote_string("it's"), "'it''s'");
        assert_eq!(quote_string("a\\b"), "'a\\\\b'");
    }

    fn execute_payload(types: &[(u8, u8)], null_bitmap: &[u8], values: &[u8]) -> Vec<u8> {
        let mut p = vec![0, 1, 0, 0, 0]; // flags, iteration count
        p.extend_from_slice(null_bitmap);
        p.push(1); // new params bound
        for (t, f) in types {
            p.push(*t);
            p.push(*f);
        }
        p.extend_from_slice(values);
        p
    }

    #[test]
    fn decodes_signed_unsigned_null_and_string_parameters() {
        let mut s = stmt("SELECT ?, ?, ?, ?, ?");
        let mut values = Vec::new();
        values.extend_from_slice(&(-5i64).to_le_bytes()); // LONGLONG signed
        values.push(200); // TINY unsigned
        values.push(3); // string "a'b"
        values.extend_from_slice(b"a'b");
        values.extend_from_slice(&2.5f64.to_le_bytes()); // DOUBLE (index 4)
        let payload = execute_payload(
            &[
                (MYSQL_TYPE_LONGLONG, 0),
                (MYSQL_TYPE_TINY, 0x80),
                (MYSQL_TYPE_VAR_STRING, 0),
                (MYSQL_TYPE_NULL, 0),
                (MYSQL_TYPE_DOUBLE, 0),
            ],
            &[0b0000_1000],
            &values,
        );
        let literals = decode_params(&payload, &mut s, &HashMap::new()).unwrap();
        assert_eq!(literals, vec!["-5", "200", "'a''b'", "NULL", "2.5"]);
    }

    #[test]
    fn reuses_types_when_not_rebound() {
        let mut s = stmt("SELECT ?");
        let first = execute_payload(&[(MYSQL_TYPE_LONG, 0)], &[0], &7i32.to_le_bytes());
        assert_eq!(
            decode_params(&first, &mut s, &HashMap::new()).unwrap(),
            vec!["7"]
        );

        let mut second = vec![0, 1, 0, 0, 0, 0, 0]; // bitmap 0, new_params_bound 0
        second.extend_from_slice(&9i32.to_le_bytes());
        assert_eq!(
            decode_params(&second, &mut s, &HashMap::new()).unwrap(),
            vec!["9"]
        );
    }

    #[test]
    fn long_data_supplies_values_absent_from_the_payload() {
        let mut s = stmt("SELECT ?, ?");
        let long_data = HashMap::from([(0, b"it's long".to_vec())]);
        // Parameter 0 comes from long data, so only parameter 1 is in the payload.
        let payload = execute_payload(
            &[(MYSQL_TYPE_BLOB, 0), (MYSQL_TYPE_LONG, 0)],
            &[0],
            &7i32.to_le_bytes(),
        );
        assert_eq!(
            decode_params(&payload, &mut s, &long_data).unwrap(),
            vec!["'it''s long'", "7"]
        );
    }

    #[test]
    fn decodes_temporal_parameters() {
        let mut s = stmt("SELECT ?, ?");
        let mut values = vec![4];
        values.extend_from_slice(&2024u16.to_le_bytes());
        values.extend_from_slice(&[3, 5]);
        values.push(11);
        values.extend_from_slice(&2024u16.to_le_bytes());
        values.extend_from_slice(&[3, 5, 1, 2, 3]);
        values.extend_from_slice(&40u32.to_le_bytes());
        let payload = execute_payload(
            &[(MYSQL_TYPE_DATE, 0), (MYSQL_TYPE_DATETIME, 0)],
            &[0],
            &values,
        );
        assert_eq!(
            decode_params(&payload, &mut s, &HashMap::new()).unwrap(),
            vec!["'2024-03-05'", "'2024-03-05 01:02:03.000040'"]
        );
    }

    #[test]
    fn malformed_parameter_payloads_are_rejected() {
        let mut s = stmt("SELECT ?, ?");
        // Truncated: types announced, values missing.
        let truncated = execute_payload(
            &[(MYSQL_TYPE_LONG, 0), (MYSQL_TYPE_LONG, 0)],
            &[0],
            &[1, 0, 0, 0],
        );
        assert!(decode_params(&truncated, &mut s, &HashMap::new()).is_none());

        // Types never bound.
        let mut fresh = stmt("SELECT ?");
        assert!(decode_params(&[0, 1, 0, 0, 0, 0, 0], &mut fresh, &HashMap::new()).is_none());

        // String length beyond the payload.
        let mut str_stmt = stmt("SELECT ?");
        let oversized = execute_payload(&[(MYSQL_TYPE_VAR_STRING, 0)], &[0], &[200, b'a']);
        assert!(decode_params(&oversized, &mut str_stmt, &HashMap::new()).is_none());
    }
}
