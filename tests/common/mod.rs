#![allow(clippy::uninlined_format_args)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::NamedTempFile;
use yamlbase::config::{Config, Protocol};
use yamlbase::database::Database;

/// Get the path to the yamlbase binary, preferring pre-built binaries over cargo run
fn get_yamlbase_command() -> (String, Vec<String>) {
    // Check if YAMLBASE_TEST_BINARY env var is set (for CI)
    if let Ok(binary_path) = std::env::var("YAMLBASE_TEST_BINARY") {
        return (binary_path, vec![]);
    }

    // Cargo supplies the binary built for these integration tests, including
    // custom target directories. Avoid a stale release binary or nested build.
    if let Some(binary_path) = option_env!("CARGO_BIN_EXE_yamlbase") {
        return (binary_path.to_string(), vec![]);
    }

    // Check for pre-built binaries
    let release_binary = if cfg!(windows) {
        "target/release/yamlbase.exe"
    } else {
        "target/release/yamlbase"
    };
    let debug_binary = if cfg!(windows) {
        "target/debug/yamlbase.exe"
    } else {
        "target/debug/yamlbase"
    };

    if Path::new(release_binary).exists() {
        return (release_binary.to_string(), vec![]);
    }

    if Path::new(debug_binary).exists() {
        return (debug_binary.to_string(), vec![]);
    }

    // Fall back to cargo run
    let cargo_path = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    (cargo_path, vec!["run".to_string(), "--".to_string()])
}

/// Everything the server wrote to stdout and stderr, kept for failure reports.
#[derive(Clone, Default)]
struct ServerLog(Arc<Mutex<Vec<String>>>);

impl ServerLog {
    /// Append every line of `stream` until it closes, calling `on_line` on each.
    fn collect(
        &self,
        stream: impl Read + Send + 'static,
        mut on_line: impl FnMut(&str) + Send + 'static,
    ) {
        let lines = self.0.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                on_line(&line);
                lines.lock().unwrap_or_else(|e| e.into_inner()).push(line);
            }
        });
    }

    fn tail(&self, count: usize) -> String {
        let lines = self.0.lock().unwrap_or_else(|e| e.into_inner());
        lines[lines.len().saturating_sub(count)..].join("\n")
    }
}

/// The server's exit status, if it has exited, and the end of its output.
fn diagnostics(process: &mut Child, log: &ServerLog) -> String {
    const TAIL_LINES: usize = 40;
    let status = match process.try_wait() {
        Ok(Some(status)) => format!("server exited with {status}"),
        Ok(None) => "server is still running".to_string(),
        Err(e) => format!("server state unknown: {e}"),
    };
    format!(
        "{status}; last {TAIL_LINES} lines of server output:\n{}",
        log.tail(TAIL_LINES)
    )
}

/// Start the server on 127.0.0.1 with port 0 and read the port it bound from
/// its log. A port picked in advance can be taken by another process before
/// the server binds it, and a wildcard bind lets another socket on
/// 127.0.0.1 with the same port receive the test's connections.
fn start_server(yaml_file: &str, protocol: &str, extra_args: &[&str]) -> (Child, u16, ServerLog) {
    start_server_in(Path::new("."), yaml_file, protocol, extra_args)
}

/// `start_server` with `dir` as the server's working directory.
fn start_server_in(
    dir: &Path,
    yaml_file: &str,
    protocol: &str,
    extra_args: &[&str],
) -> (Child, u16, ServerLog) {
    let (cmd, args) = get_yamlbase_command();
    let mut command = Command::new(cmd);
    // RUST_LOG takes precedence over --log-level.
    if extra_args.contains(&"--log-level") {
        command.env_remove("RUST_LOG");
    } else {
        command.env("RUST_LOG", "info");
    }
    let mut process = command
        .current_dir(dir)
        .args(args)
        .args([
            "-f",
            yaml_file,
            "--protocol",
            protocol,
            "--bind-address",
            "127.0.0.1",
            "-p",
            "0",
        ])
        .args(extra_args)
        .env("NO_COLOR", "1")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("Failed to start server");

    let log = ServerLog::default();
    let stdout = process
        .stdout
        .take()
        .expect("Test server stdout was not captured");
    let stderr = process
        .stderr
        .take()
        .expect("Test server stderr was not captured");
    let (ready, port) = mpsc::channel();
    log.collect(stdout, move |line| {
        if let Some(address) = line
            .split_once("Server listening on ")
            .and_then(|(_, suffix)| suffix.split_whitespace().next())
            .and_then(|address| address.parse::<SocketAddr>().ok())
        {
            let _ = ready.send(address.port());
        }
    });
    log.collect(stderr, |_| {});

    match port.recv_timeout(Duration::from_secs(10)) {
        Ok(port) if port != 0 => (process, port, log),
        result => {
            let report = diagnostics(&mut process, &log);
            let _ = process.kill();
            let _ = process.wait();
            panic!("Test server did not announce its bound port: {result:?}\n{report}");
        }
    }
}

#[allow(dead_code)]
pub struct TestServer {
    pub port: u16,
    pub config: Arc<Config>,
    process: Option<Child>,
    log: ServerLog,
    _temp_file: Option<NamedTempFile>,
}

#[allow(dead_code)]
impl TestServer {
    pub fn start_mysql(yaml_file: &str) -> Self {
        Self::start_mysql_with_args(yaml_file, &[])
    }

    pub fn start_mysql_with_args(yaml_file: &str, extra_args: &[&str]) -> Self {
        let (process, port, log) = start_server(yaml_file, "mysql", extra_args);

        let config = Arc::new(Config {
            file: PathBuf::from(yaml_file),
            port: Some(port),
            bind_address: "127.0.0.1".to_string(),
            protocol: Protocol::Mysql,
            username: "root".to_string(),
            password: "password".to_string(),
            verbose: false,
            hot_reload: false,
            log_level: "info".to_string(),
            database: None,
            allow_anonymous: extra_args.contains(&"--allow-anonymous"),
            max_connections: None,
            connection_timeout: None,
            idle_timeout: None,
            enable_keepalive: false,
        });

        Self {
            port,
            config,
            process: Some(process),
            log,
            _temp_file: None,
        }
    }

    /// Start a MySQL-protocol server from inline YAML. The YAML is written to a
    /// temporary file that lives as long as the returned server.
    pub fn start_mysql_with_yaml(yaml_content: &str) -> Self {
        Self::start_mysql_with_yaml_and_args(yaml_content, &[])
    }

    pub fn start_mysql_with_yaml_and_args(yaml_content: &str, extra_args: &[&str]) -> Self {
        use std::io::Write as _;
        let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
        temp_file
            .write_all(yaml_content.as_bytes())
            .expect("Failed to write YAML content");
        temp_file.flush().expect("Failed to flush YAML content");
        let path = temp_file
            .path()
            .to_str()
            .expect("Temp path is not UTF-8")
            .to_string();
        let mut server = Self::start_mysql_with_args(&path, extra_args);
        server._temp_file = Some(temp_file);
        server
    }

    /// How many lines of server output so far contain `text`.
    pub fn log_count(&self, text: &str) -> usize {
        let lines = self.log.0.lock().unwrap_or_else(|e| e.into_inner());
        lines.iter().filter(|line| line.contains(text)).count()
    }

    /// The end of the server's output, for failure messages.
    pub fn log_tail(&self) -> String {
        self.log.tail(15)
    }

    /// Wait until `count` lines of server output contain `text`.
    pub fn wait_for_log(&self, text: &str, count: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while self.log_count(text) < count {
            assert!(
                std::time::Instant::now() < deadline,
                "the server did not log {text:?} {count} times:\n{}",
                self.log_tail()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Connect with the `mysql` client crate over TCP.
    pub fn mysql_client(
        &self,
        user: &str,
        password: &str,
        database: Option<&str>,
    ) -> Result<mysql::Conn, mysql::Error> {
        let opts = mysql::OptsBuilder::new()
            .ip_or_hostname(Some("127.0.0.1"))
            .tcp_port(self.port)
            .user(Some(user))
            .pass(Some(password))
            .db_name(database);
        mysql::Conn::new(opts)
    }

    pub fn start_postgres(yaml_file: &str) -> Self {
        Self::start_postgres_with_args(yaml_file, &[])
    }

    pub fn start_postgres_with_args(yaml_file: &str, extra_args: &[&str]) -> Self {
        Self::start_postgres_in(Path::new("."), yaml_file, extra_args)
    }

    /// Start a PostgreSQL-protocol server with `dir` as its working directory.
    pub fn start_postgres_in(dir: &Path, yaml_file: &str, extra_args: &[&str]) -> Self {
        let (process, port, log) = start_server_in(dir, yaml_file, "postgres", extra_args);

        let config = Arc::new(Config {
            file: PathBuf::from(yaml_file),
            port: Some(port),
            bind_address: "127.0.0.1".to_string(),
            protocol: Protocol::Postgres,
            username: "yamlbase".to_string(),
            password: "password".to_string(),
            verbose: false,
            hot_reload: extra_args.contains(&"--hot-reload"),
            log_level: "info".to_string(),
            database: None,
            allow_anonymous: false,
            max_connections: None,
            connection_timeout: None,
            idle_timeout: None,
            enable_keepalive: false,
        });

        Self {
            port,
            config,
            process: Some(process),
            log,
            _temp_file: None,
        }
    }

    pub async fn new_postgres(db: Database) -> Self {
        // Run the blocking operations in a blocking thread
        tokio::task::spawn_blocking(move || {
            // Write database to temp file
            let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
            let yaml_content = format!(
                "database:\n  name: \"{}\"\n  auth:\n    username: \"yamlbase\"\n    password: \"password\"\n\ntables:\n",
                db.name
            );

            // Add tables
            let mut tables_yaml = String::new();
            for table in db.tables.values() {
                tables_yaml.push_str(&format!("  {}:\n    columns:\n", table.name));
                for col in &table.columns {
                    // Map sql_type to a SQL column definition string
                    let type_str = match &col.sql_type {
                        yamlbase::yaml::schema::SqlType::Integer => {
                            if col.primary_key {
                                "INTEGER PRIMARY KEY".to_string()
                            } else {
                                "INTEGER".to_string()
                            }
                        }
                        yamlbase::yaml::schema::SqlType::Text => "TEXT".to_string(),
                        yamlbase::yaml::schema::SqlType::Varchar(n) => format!("VARCHAR({})", n),
                        yamlbase::yaml::schema::SqlType::Char(n) => format!("CHAR({})", n),
                        yamlbase::yaml::schema::SqlType::Boolean => "BOOLEAN".to_string(),
                        yamlbase::yaml::schema::SqlType::Date => "DATE".to_string(),
                        yamlbase::yaml::schema::SqlType::Timestamp => "TIMESTAMP".to_string(),
                        yamlbase::yaml::schema::SqlType::Float => "FLOAT".to_string(),
                        yamlbase::yaml::schema::SqlType::Double => "DOUBLE".to_string(),
                        yamlbase::yaml::schema::SqlType::Decimal(p, s) => format!("DECIMAL({},{})", p, s),
                        yamlbase::yaml::schema::SqlType::BigInt => "BIGINT".to_string(),
                        yamlbase::yaml::schema::SqlType::Time => "TIME".to_string(),
                        yamlbase::yaml::schema::SqlType::Uuid => "UUID".to_string(),
                        yamlbase::yaml::schema::SqlType::Json => "JSON".to_string(),
                    };

                    let mut col_def = type_str.to_string();
                    if col.nullable && !col.primary_key {
                        col_def.push_str(" NULL");
                    } else if !col.primary_key {
                        col_def.push_str(" NOT NULL");
                    }
                    if col.unique && !col.primary_key {
                        col_def.push_str(" UNIQUE");
                    }

                    tables_yaml.push_str(&format!("      {}: \"{}\"\n", col.name, col_def));
                }
                tables_yaml.push_str("    data:\n");
                for row in &table.rows {
                    tables_yaml.push_str("      - ");
                    for (i, (col, val)) in table.columns.iter().zip(row.iter()).enumerate() {
                        if i > 0 {
                            tables_yaml.push_str("        ");
                        }
                        tables_yaml.push_str(&format!("{}: ", col.name));
                        match val {
                            yamlbase::database::Value::Null => tables_yaml.push_str("null"),
                            yamlbase::database::Value::Integer(i) => tables_yaml.push_str(&i.to_string()),
                            yamlbase::database::Value::Text(s) => tables_yaml.push_str(&format!("\"{}\"", s)),
                            yamlbase::database::Value::Boolean(b) => tables_yaml.push_str(&b.to_string()),
                            _ => tables_yaml.push_str(&format!("{:?}", val)),
                        }
                        if i < table.columns.len() - 1 {
                            tables_yaml.push('\n');
                        }
                    }
                    tables_yaml.push('\n');
                }
            }

            let full_yaml = format!("{}{}", yaml_content, tables_yaml);
            temp_file.write_all(full_yaml.as_bytes()).expect("Failed to write temp file");
            temp_file.flush().expect("Failed to flush temp file");

            let yaml_path = temp_file.path().to_str().unwrap().to_string();

            let (process, port, log) = start_server(&yaml_path, "postgres", &[]);

            let config = Arc::new(Config {
                file: PathBuf::from(yaml_path),
                port: Some(port),
                bind_address: "127.0.0.1".to_string(),
                protocol: Protocol::Postgres,
                username: "yamlbase".to_string(),
                password: "password".to_string(),
                verbose: false,
                hot_reload: false,
                log_level: "info".to_string(),
                database: None,
                allow_anonymous: false,
                max_connections: None,
                connection_timeout: None,
                idle_timeout: None,
                enable_keepalive: false,
            });

            Self { port, config, process: Some(process), log, _temp_file: Some(temp_file) }
        }).await.expect("Failed to create test server")
    }

    /// Start a PostgreSQL-protocol server from inline YAML. The YAML is written
    /// to a temporary file that lives as long as the returned server.
    pub fn start_postgres_with_yaml(yaml_content: &str) -> Self {
        let mut temp_file = NamedTempFile::new().expect("Failed to create temp file");
        temp_file
            .write_all(yaml_content.as_bytes())
            .expect("Failed to write YAML content");
        temp_file.flush().expect("Failed to flush YAML content");
        let path = temp_file
            .path()
            .to_str()
            .expect("Temp path is not UTF-8")
            .to_string();
        let mut server = Self::start_postgres(&path);
        server._temp_file = Some(temp_file);
        server
    }

    /// The server's exit status and the end of its output, for a failure message.
    pub fn diagnostics(&mut self) -> String {
        match self.process.as_mut() {
            Some(process) => diagnostics(process, &self.log),
            None => "server process already stopped".to_string(),
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn connect(&self) -> TcpStream {
        TcpStream::connect(format!("127.0.0.1:{}", self.port)).expect("Failed to connect to server")
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.kill();
            let _ = process.wait();
        }
    }
}

// MySQL specific helpers

pub fn _mysql_connect_and_auth(server: &TestServer, username: &str, password: &str) -> TcpStream {
    _mysql_connect_with_eof(server, username, password, false)
}

pub fn _mysql_connect_with_eof(
    server: &TestServer,
    username: &str,
    password: &str,
    deprecate_eof: bool,
) -> TcpStream {
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    // Read handshake
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .expect("Failed to read header");
    let length = u32::from_le_bytes([header[0], header[1], header[2], 0]);
    let sequence = header[3];

    let mut handshake = vec![0u8; length as usize];
    stream
        .read_exact(&mut handshake)
        .expect("Failed to read handshake");

    // Extract auth data
    let pos = handshake.iter().position(|&b| b == 0).unwrap() + 1 + 4;
    let auth_data_1 = &handshake[pos..pos + 8];
    let auth_data_2 =
        &handshake[pos + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10..pos + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10 + 12];
    let mut auth_data = auth_data_1.to_vec();
    auth_data.extend_from_slice(auth_data_2);

    // Send auth response
    let mut response = Vec::new();
    let capabilities = 0x000fa685u32 | if deprecate_eof { 0x01000000 } else { 0 };
    response.extend(&capabilities.to_le_bytes());
    response.extend(&16777216u32.to_le_bytes()); // max packet
    response.push(33); // charset
    response.extend(&[0u8; 23]); // reserved
    response.extend(username.as_bytes());
    response.push(0);

    // Calculate auth response
    let auth_response = _mysql_native_password_auth(&auth_data, password);
    response.push(auth_response.len() as u8);
    response.extend(&auth_response);

    // Send response
    let mut packet = Vec::new();
    packet.extend(&(response.len() as u32).to_le_bytes()[..3]);
    packet.push(sequence + 1);
    packet.extend(&response);

    stream.write_all(&packet).expect("Failed to send auth");

    // Read auth result
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .expect("Failed to read response header");
    let length = u32::from_le_bytes([header[0], header[1], header[2], 0]);

    let mut response_data = vec![0u8; length as usize];
    stream
        .read_exact(&mut response_data)
        .expect("Failed to read response");

    // Check for auth switch request
    if response_data[0] == 0xfe {
        // Server is requesting auth switch, send empty auth response
        let mut packet = Vec::new();
        packet.extend(&[0, 0, 0]); // length = 0
        packet.push(header[3] + 1); // sequence
        stream
            .write_all(&packet)
            .expect("Failed to send empty auth");

        // Read final OK packet
        let mut header = [0u8; 4];
        stream
            .read_exact(&mut header)
            .expect("Failed to read OK header");
        let length = u32::from_le_bytes([header[0], header[1], header[2], 0]);

        let mut ok_packet = vec![0u8; length as usize];
        stream
            .read_exact(&mut ok_packet)
            .expect("Failed to read OK packet");

        if ok_packet[0] != 0x00 {
            panic!("Authentication failed after auth switch");
        }
    } else if response_data[0] != 0x00 {
        panic!("Authentication failed");
    }

    stream
}

fn _mysql_native_password_auth(auth_data: &[u8], password: &str) -> Vec<u8> {
    use sha1::{Digest, Sha1};

    if password.is_empty() {
        return vec![];
    }

    let mut hasher = Sha1::new();
    hasher.update(password.as_bytes());
    let password_hash = hasher.finalize();

    let mut hasher = Sha1::new();
    hasher.update(password_hash);
    let password_double_hash = hasher.finalize();

    let mut hasher = Sha1::new();
    hasher.update(auth_data);
    hasher.update(password_double_hash);
    let result = hasher.finalize();

    password_hash
        .iter()
        .zip(result.iter())
        .map(|(a, b)| a ^ b)
        .collect()
}

pub fn _read_mysql_packet(stream: &mut TcpStream) -> Vec<u8> {
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .expect("Failed to read packet header");
    let length = u32::from_le_bytes([header[0], header[1], header[2], 0]);
    let mut data = vec![0; length as usize];
    stream
        .read_exact(&mut data)
        .expect("Failed to read packet payload");
    assert!(!data.is_empty(), "Unexpected empty packet");
    assert_ne!(data[0], 0xff, "MySQL error: {:?}", data);
    data
}

fn _read_mysql_length(data: &mut &[u8]) -> usize {
    let tag = data[0];
    *data = &data[1..];
    let bytes = match tag {
        0..=250 => return tag as usize,
        252 => 2,
        253 => 3,
        254 => 8,
        _ => panic!("Invalid length-encoded integer: {}", tag),
    };
    let mut value = [0; 8];
    value[..bytes].copy_from_slice(&data[..bytes]);
    *data = &data[bytes..];
    usize::try_from(u64::from_le_bytes(value)).expect("Field length exceeds address space")
}

pub fn _mysql_test_query(stream: &mut TcpStream, query: &str, expected_values: Vec<&str>) {
    _mysql_test_query_with_eof(stream, query, expected_values, false);
}

pub fn _mysql_test_query_with_eof(
    stream: &mut TcpStream,
    query: &str,
    expected_values: Vec<&str>,
    deprecate_eof: bool,
) {
    let mut packet = Vec::new();
    packet.extend(&((query.len() + 1) as u32).to_le_bytes()[..3]);
    packet.push(0); // sequence
    packet.push(0x03); // COM_QUERY
    packet.extend(query.as_bytes());
    stream.write_all(&packet).expect("Failed to send query");

    let response = _read_mysql_packet(stream);
    let column_count = _read_mysql_length(&mut response.as_slice());
    assert!(column_count > 0, "Expected result set for {}", query);
    for _ in 0..column_count {
        _read_mysql_packet(stream);
    }
    // Legacy metadata and rows each have their own EOF. Modern clients omit
    // the metadata EOF and receive a result-set OK after the rows instead.
    if !deprecate_eof {
        let metadata_end = _read_mysql_packet(stream);
        assert_eq!(metadata_end.len(), 5);
        assert_eq!(metadata_end[0], 0xfe);
    }

    let mut values = Vec::new();
    loop {
        let row = _read_mysql_packet(stream);
        if row[0] == 0xfe && row.len() < 9 {
            assert_eq!(row.len(), if deprecate_eof { 7 } else { 5 });
            break;
        }
        let mut fields = row.as_slice();
        for _ in 0..column_count {
            if fields[0] == 0xfb {
                values.push("NULL".to_string());
                fields = &fields[1..];
            } else {
                let length = _read_mysql_length(&mut fields);
                values
                    .push(String::from_utf8(fields[..length].to_vec()).expect("Invalid row UTF-8"));
                fields = &fields[length..];
            }
        }
        assert!(fields.is_empty(), "Unexpected trailing row data");
    }
    assert_eq!(values, expected_values, "Unexpected result for {}", query);
}

pub fn _mysql_test_ping(stream: &mut TcpStream) {
    // For the test, we need to track sequence numbers properly
    // After multiple queries, the sequence number will be higher
    // Let's use a higher sequence number that matches the current state
    let packet = vec![1, 0, 0, 3, 0x0e]; // length=1, seq=3, COM_PING=0x0e
    stream.write_all(&packet).expect("Failed to send ping");

    // Read OK response
    let mut header = [0u8; 4];
    stream
        .read_exact(&mut header)
        .expect("Failed to read response header");
    let length = u32::from_le_bytes([header[0], header[1], header[2], 0]);
    let seq = header[3];

    let mut response = vec![0u8; length as usize];
    stream
        .read_exact(&mut response)
        .expect("Failed to read response");

    // Debug: Print the response
    if response[0] != 0x00 {
        eprintln!(
            "PING response header: {:02x} {:02x} {:02x} {:02x}",
            header[0], header[1], header[2], header[3]
        );
        eprintln!(
            "PING response data: {:?} (length={}, seq={})",
            response, length, seq
        );
        eprintln!("As hex: {:02x?}", response);
    }

    assert_eq!(response[0], 0x00, "Expected OK packet for PING");
    println!("PING successful");
}
