#[cfg(test)]
use crate::config::{Config, Protocol};
use crate::server::Server;
use std::io::Write;
use tempfile::NamedTempFile;

#[tokio::test]
async fn test_server_uses_yaml_auth() {
    let yaml_content = r#"
database:
  name: "test_db"
  auth:
    username: "yaml_user"
    password: "yaml_pass"

tables:
  test:
    columns:
      id: "INTEGER PRIMARY KEY"
"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(yaml_content.as_bytes()).unwrap();
    temp_file.flush().unwrap();

    let config = Config {
        file: temp_file.path().to_path_buf(),
        port: None,
        bind_address: "127.0.0.1".to_string(),
        protocol: Protocol::Postgres,
        username: "cli_user".to_string(), // These should be overridden
        password: "cli_pass".to_string(), // by YAML auth
        hot_reload: false,
        verbose: false,
        log_level: "error".to_string(),
        database: None,
        allow_anonymous: false,
        max_connections: None,
        connection_timeout: None,
        idle_timeout: None,
        enable_keepalive: false,
    };

    let server = Server::new(config).await.unwrap();

    // Verify that the server's config has been updated with YAML auth
    assert_eq!(server.config.username, "yaml_user");
    assert_eq!(server.config.password, "yaml_pass");
}

#[tokio::test]
async fn test_server_without_yaml_auth() {
    let yaml_content = r#"
database:
  name: "test_db"

tables:
  test:
    columns:
      id: "INTEGER PRIMARY KEY"
"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(yaml_content.as_bytes()).unwrap();
    temp_file.flush().unwrap();

    let config = Config {
        file: temp_file.path().to_path_buf(),
        port: None,
        bind_address: "127.0.0.1".to_string(),
        protocol: Protocol::Postgres,
        username: "cli_user".to_string(),
        password: "cli_pass".to_string(),
        hot_reload: false,
        verbose: false,
        log_level: "error".to_string(),
        database: None,
        allow_anonymous: false,
        max_connections: None,
        connection_timeout: None,
        idle_timeout: None,
        enable_keepalive: false,
    };

    let server = Server::new(config).await.unwrap();

    // Verify that the server's config keeps CLI auth when YAML has none
    assert_eq!(server.config.username, "cli_user");
    assert_eq!(server.config.password, "cli_pass");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_an_edit_made_during_startup_is_loaded() {
    let yaml = |table: &str| {
        format!(
            "database:\n  name: d\ntables:\n  {table}:\n    columns:\n      id: \"INTEGER PRIMARY KEY\"\n"
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("db.yaml");
    std::fs::write(&file, yaml("before")).unwrap();

    let config = Config {
        file: file.clone(),
        port: Some(0),
        bind_address: "127.0.0.1".to_string(),
        protocol: Protocol::Postgres,
        username: "admin".to_string(),
        password: "password".to_string(),
        hot_reload: true,
        verbose: false,
        log_level: "error".to_string(),
        database: None,
        allow_anonymous: false,
        max_connections: None,
        connection_timeout: None,
        idle_timeout: None,
        enable_keepalive: false,
    };

    // The file has been read once the server exists, but nothing is running yet.
    let server = Server::new(config).await.unwrap();
    let storage = server.storage.clone();
    let has_table = async |name: &str| storage.database().read().await.get_table(name).is_some();
    assert!(has_table("before").await);
    std::fs::write(&file, yaml("edited_table")).unwrap();
    let running = tokio::spawn(server.run());

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !has_table("edited_table").await {
        assert!(
            std::time::Instant::now() < deadline && !running.is_finished(),
            "the edit was not loaded"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    running.abort();
}
