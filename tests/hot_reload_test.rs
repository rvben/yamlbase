//! `--hot-reload` against the real server binary: edits to the database file
//! reach clients, whichever way the path is written and the file is saved.

mod common;

use common::TestServer;
use std::path::Path;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const TWO_ROWS: &str = "      - id: 1\n        name: Alice\n      - id: 2\n        name: Bob\n";

fn yaml(rows: &str) -> String {
    format!(
        "database:\n  name: d\ntables:\n  users:\n    columns:\n      id: \"INTEGER PRIMARY KEY\"\n      name: \"VARCHAR(20)\"\n    data:\n{rows}"
    )
}

/// A folder holding `db.yaml` with one row.
fn database_dir() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let one_row = yaml("      - id: 1\n        name: Alice\n");
    std::fs::write(dir.path().join("db.yaml"), one_row).unwrap();
    dir
}

fn connect(server: &TestServer) -> postgres::Client {
    postgres::Config::new()
        .host("127.0.0.1")
        .port(server.port)
        .user("admin")
        .password("password")
        .dbname("d")
        .connect(postgres::NoTls)
        .expect("connect")
}

fn rows(server: &TestServer, query: &str) -> Vec<String> {
    connect(server)
        .simple_query(query)
        .expect("query")
        .iter()
        .filter_map(|message| match message {
            postgres::SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap_or("").to_string()),
            _ => None,
        })
        .collect()
}

/// Polls until `query` returns `expected`, for at most 20 seconds.
fn wait_for_rows(server: &TestServer, query: &str, expected: &[&str]) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let actual = rows(server, query);
        if actual == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{query} still returns {actual:?}, not {expected:?}\n{}",
            server.log_tail()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

const NAMES: &str = "SELECT name FROM users ORDER BY id";

#[test]
fn an_edit_in_place_is_served() {
    let dir = database_dir();
    let file = dir.path().join("db.yaml");
    let server = TestServer::start_postgres_with_args(file.to_str().unwrap(), &["--hot-reload"]);
    wait_for_rows(&server, NAMES, &["Alice"]);

    std::fs::write(&file, yaml(TWO_ROWS)).unwrap();
    wait_for_rows(&server, NAMES, &["Alice", "Bob"]);
    // A lookup by primary key goes through the rebuilt index.
    wait_for_rows(&server, "SELECT name FROM users WHERE id = 2", &["Bob"]);
}

#[test]
fn a_relative_path_is_watched() {
    let dir = database_dir();
    let server = TestServer::start_postgres_in(dir.path(), "db.yaml", &["--hot-reload"]);

    std::fs::write(dir.path().join("db.yaml"), yaml(TWO_ROWS)).unwrap();
    wait_for_rows(&server, NAMES, &["Alice", "Bob"]);
}

/// Editors that save by writing a new file and renaming it over the old one
/// replace the file each time, so a second save has to be seen too.
#[test]
fn every_save_by_rename_is_served() {
    let dir = database_dir();
    let file = dir.path().join("db.yaml");
    let server = TestServer::start_postgres_with_args(file.to_str().unwrap(), &["--hot-reload"]);
    let save = |rows: &str| {
        let new = dir.path().join("db.yaml.new");
        std::fs::write(&new, yaml(rows)).unwrap();
        std::fs::rename(&new, &file).unwrap();
    };

    save(TWO_ROWS);
    wait_for_rows(&server, NAMES, &["Alice", "Bob"]);
    save("      - id: 1\n        name: Carol\n");
    wait_for_rows(&server, NAMES, &["Carol"]);
}

#[cfg(unix)]
#[test]
fn an_edit_behind_a_symlink_is_served() {
    let dir = database_dir();
    let links = tempfile::tempdir().unwrap();
    let link = links.path().join("link.yaml");
    std::os::unix::fs::symlink(dir.path().join("db.yaml"), &link).unwrap();
    let server = TestServer::start_postgres_with_args(link.to_str().unwrap(), &["--hot-reload"]);

    std::fs::write(dir.path().join("db.yaml"), yaml(TWO_ROWS)).unwrap();
    wait_for_rows(&server, NAMES, &["Alice", "Bob"]);
}

/// Kubernetes updates a mounted file by switching a symlink to its directory,
/// and deployments switch a `current` link further up the path.
#[cfg(unix)]
#[test]
fn every_switch_of_a_symlinked_directory_is_served() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    // Same size and modification time, so only the path tells them apart.
    let modified = std::time::SystemTime::now();
    for (version, name) in [("v1", "Alice"), ("v2", "Carol"), ("v3", "Heidi")] {
        let version = dir.path().join(version);
        std::fs::create_dir(&version).unwrap();
        let file = version.join("db.yaml");
        std::fs::write(
            &file,
            yaml(&format!("      - id: 1\n        name: {name}\n")),
        )
        .unwrap();
        let file = std::fs::File::options().write(true).open(file).unwrap();
        file.set_modified(modified).unwrap();
    }
    let switch_to = |version: &str| {
        let new = dir.path().join("current.new");
        symlink(version, &new).unwrap();
        std::fs::rename(&new, dir.path().join("current")).unwrap();
    };
    switch_to("v1");
    let file = dir.path().join("current/db.yaml");
    let server = TestServer::start_postgres_with_args(file.to_str().unwrap(), &["--hot-reload"]);
    wait_for_rows(&server, NAMES, &["Alice"]);

    switch_to("v2");
    wait_for_rows(&server, NAMES, &["Carol"]);
    switch_to("v3");
    wait_for_rows(&server, NAMES, &["Heidi"]);
    std::fs::write(dir.path().join("v3/db.yaml"), yaml(TWO_ROWS)).unwrap();
    wait_for_rows(&server, NAMES, &["Alice", "Bob"]);
}

#[test]
fn an_added_table_is_in_the_catalog() {
    let dir = database_dir();
    let file = dir.path().join("db.yaml");
    let server = TestServer::start_postgres_with_args(file.to_str().unwrap(), &["--hot-reload"]);

    let added =
        "  orders:\n    columns:\n      id: \"INTEGER PRIMARY KEY\"\n    data:\n      - id: 7\n";
    std::fs::write(&file, yaml(TWO_ROWS) + added).unwrap();
    server.wait_for_log("Database reloaded successfully", 1);
    wait_for_rows(&server, "SELECT id FROM orders", &["7"]);
    wait_for_rows(
        &server,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name",
        &["orders", "users"],
    );
}

#[test]
fn a_broken_edit_keeps_the_old_data_and_the_next_one_loads() {
    let dir = database_dir();
    let file = dir.path().join("db.yaml");
    let server = TestServer::start_postgres_with_args(file.to_str().unwrap(), &["--hot-reload"]);

    std::fs::write(&file, "tables: [").unwrap();
    server.wait_for_log("Failed to reload database", 1);
    assert_eq!(rows(&server, NAMES), ["Alice"]);

    std::fs::write(&file, yaml(TWO_ROWS)).unwrap();
    wait_for_rows(&server, NAMES, &["Alice", "Bob"]);
}

/// The server itself reads the file to reload it, so a read must not count as
/// a change.
#[test]
fn reading_the_file_does_not_reload_it() {
    let dir = database_dir();
    let file = dir.path().join("db.yaml");
    let server = TestServer::start_postgres_with_args(file.to_str().unwrap(), &["--hot-reload"]);

    std::fs::write(&file, yaml(TWO_ROWS)).unwrap();
    server.wait_for_log("Database reloaded successfully", 1);
    read_for(&file, Duration::from_secs(4));
    assert_eq!(server.log_count("Database reloaded successfully"), 1);
}

fn read_for(file: &Path, duration: Duration) {
    let end = Instant::now() + duration;
    while Instant::now() < end {
        std::fs::read(file).unwrap();
        std::thread::sleep(Duration::from_millis(250));
    }
}
