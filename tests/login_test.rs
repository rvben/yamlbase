mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use common::TestServer;
use postgres::{Client, NoTls};

const YAML: &str = r#"
database:
  name: "shop"
  auth:
    username: "admin"
    password: "s3cret-configured"

tables:
  orders:
    columns:
      id: "INTEGER PRIMARY KEY"
    data:
      - id: 1
"#;

fn start(extra_args: &[&str]) -> (TestServer, tempfile::NamedTempFile) {
    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    file.write_all(YAML.as_bytes()).expect("write YAML");
    let path = file.path().to_str().expect("UTF-8 path").to_string();
    (
        TestServer::start_postgres_with_args(&path, extra_args),
        file,
    )
}

fn connect(
    server: &TestServer,
    user: &str,
    password: Option<&str>,
) -> Result<Client, postgres::Error> {
    let mut config = Client::configure();
    config
        .host("127.0.0.1")
        .port(server.port)
        .user(user)
        .dbname("shop");
    if let Some(password) = password {
        config.password(password);
    }
    config.connect(NoTls)
}

fn raw(server: &TestServer) -> TcpStream {
    let stream = TcpStream::connect(("127.0.0.1", server.port)).expect("connect");
    stream.set_nodelay(true).expect("nodelay");
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("timeout");
    stream
}

/// Send `bytes` in two parts that the server reads separately.
fn send_split(stream: &mut TcpStream, bytes: &[u8], at: usize) {
    stream.write_all(&bytes[..at]).expect("first part");
    std::thread::sleep(Duration::from_millis(200));
    stream.write_all(&bytes[at..]).expect("second part");
}

fn receive<const N: usize>(stream: &mut TcpStream) -> [u8; N] {
    let mut answer = [0; N];
    stream.read_exact(&mut answer).expect("answer");
    answer
}

fn startup_packet() -> Vec<u8> {
    let mut packet = Vec::new();
    packet.extend_from_slice(&196608u32.to_be_bytes());
    packet.extend_from_slice(b"user\0admin\0database\0shop\0\0");
    let mut framed = (packet.len() as u32 + 4).to_be_bytes().to_vec();
    framed.extend(packet);
    framed
}

const PASSWORD_REQUEST: [u8; 9] = [b'R', 0, 0, 0, 8, 0, 0, 0, 3];
const LOGIN_OK: [u8; 9] = [b'R', 0, 0, 0, 8, 0, 0, 0, 0];

#[test]
fn allow_anonymous_accepts_a_client_with_any_or_no_password() {
    let (server, _file) = start(&["--allow-anonymous"]);

    for (user, password) in [
        ("admin", None),
        ("someone", None),
        ("someone", Some("wrong")),
        ("admin", Some("s3cret-configured")),
    ] {
        let mut client = connect(&server, user, password)
            .unwrap_or_else(|e| panic!("{user:?}/{password:?} should connect: {e}"));
        let row = client
            .query_one("SELECT id FROM orders", &[])
            .expect("query");
        assert_eq!(row.get::<_, i32>(0), 1);
    }
}

#[test]
fn credentials_are_required_without_allow_anonymous() {
    let (server, _file) = start(&[]);

    assert!(connect(&server, "admin", Some("s3cret-configured")).is_ok());
    assert!(connect(&server, "admin", Some("wrong")).is_err());
    assert!(connect(&server, "someone", Some("s3cret-configured")).is_err());
    assert!(connect(&server, "admin", None).is_err());
}

#[test]
fn login_messages_can_arrive_in_parts() {
    let (server, _file) = start(&[]);
    let mut password = vec![b'p'];
    password.extend_from_slice(&22u32.to_be_bytes());
    password.extend_from_slice(b"s3cret-configured\0");
    let startup = startup_packet();

    // Split inside the length, inside a parameter, and inside the password.
    for (startup_at, password_at) in [(2, 3), (15, 10)] {
        let mut stream = raw(&server);
        send_split(&mut stream, &startup, startup_at);
        assert_eq!(receive(&mut stream), PASSWORD_REQUEST);
        send_split(&mut stream, &password, password_at);
        assert_eq!(receive(&mut stream), LOGIN_OK);
    }
}

#[test]
fn encryption_requests_are_declined_and_the_login_continues() {
    let (server, _file) = start(&[]);
    let mut stream = raw(&server);

    for code in [80877104u32, 80877103] {
        let mut request = 8u32.to_be_bytes().to_vec();
        request.extend_from_slice(&code.to_be_bytes());
        stream.write_all(&request).expect("request");
        assert_eq!(receive(&mut stream), [b'N']);
    }
    stream.write_all(&startup_packet()).expect("startup");
    assert_eq!(receive(&mut stream), PASSWORD_REQUEST);
}
