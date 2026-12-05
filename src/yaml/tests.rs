#[cfg(test)]
use crate::yaml::schema::{AuthConfig, DatabaseInfo};
use std::io::Write;
use tempfile::NamedTempFile;

#[tokio::test]
async fn test_parse_yaml_with_auth() {
    let yaml_content = r#"
database:
  name: "test_db"
  auth:
    username: "testuser"
    password: "testpass"

tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100)"
    data:
      - id: 1
        name: "Test"
"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(yaml_content.as_bytes()).unwrap();
    temp_file.flush().unwrap();

    let (database, auth_config) = crate::yaml::parse_yaml_database(temp_file.path())
        .await
        .unwrap();

    assert_eq!(database.name, "test_db");
    assert!(auth_config.is_some());

    let auth = auth_config.unwrap();
    assert_eq!(auth.username, "testuser");
    assert_eq!(auth.password, "testpass");
}

#[tokio::test]
async fn test_parse_yaml_without_auth() {
    let yaml_content = r#"
database:
  name: "test_db"

tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
"#;

    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(yaml_content.as_bytes()).unwrap();
    temp_file.flush().unwrap();

    let (database, auth_config) = crate::yaml::parse_yaml_database(temp_file.path())
        .await
        .unwrap();

    assert_eq!(database.name, "test_db");
    assert!(auth_config.is_none());
}

#[test]
fn test_parse_yaml_database_str_builds_rows_and_validates() {
    let yaml_content = r#"
database:
  name: "str_db"
  auth:
    username: "u"
    password: "p"

tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(100) NOT NULL"
    data:
      - id: 1
        name: "Ann"
      - id: 2
        name: "Bo"
"#;

    let (database, auth) = crate::yaml::parse_yaml_database_str(yaml_content).unwrap();
    assert_eq!(database.name, "str_db");
    assert_eq!(auth.unwrap().username, "u");
    let users = database.get_table("users").unwrap();
    assert_eq!(users.rows.len(), 2);

    // A row missing a non-nullable column without a default is rejected,
    // not loaded with an empty value.
    let missing = yaml_content.replace("        name: \"Bo\"\n", "");
    assert!(crate::yaml::parse_yaml_database_str(&missing).is_err());
}

#[test]
fn test_auth_config_serialization() {
    let auth = AuthConfig {
        username: "user".to_string(),
        password: "pass".to_string(),
    };

    let serialized = serde_yaml::to_string(&auth).unwrap();
    assert!(serialized.contains("username: user"));
    assert!(serialized.contains("password: pass"));

    let deserialized: AuthConfig = serde_yaml::from_str(&serialized).unwrap();
    assert_eq!(deserialized.username, "user");
    assert_eq!(deserialized.password, "pass");
}

#[test]
fn test_database_info_with_optional_auth() {
    // Test with auth
    let yaml_with_auth = r#"
name: "db1"
auth:
  username: "user1"
  password: "pass1"
"#;

    let db_info: DatabaseInfo = serde_yaml::from_str(yaml_with_auth).unwrap();
    assert_eq!(db_info.name, "db1");
    assert!(db_info.auth.is_some());
    assert_eq!(db_info.auth.as_ref().unwrap().username, "user1");

    // Test without auth
    let yaml_without_auth = r#"
name: "db2"
"#;

    let db_info: DatabaseInfo = serde_yaml::from_str(yaml_without_auth).unwrap();
    assert_eq!(db_info.name, "db2");
    assert!(db_info.auth.is_none());
}

#[test]
fn test_auth_override_behavior() {
    // This tests the expected behavior that YAML auth should override CLI args
    // The actual override is done in server/mod.rs, but we can test the data structure
    let db_info = DatabaseInfo {
        name: "test_db".to_string(),
        auth: Some(AuthConfig {
            username: "yaml_user".to_string(),
            password: "yaml_pass".to_string(),
        }),
    };

    // Verify auth is properly stored
    assert!(db_info.auth.is_some());
    let auth = db_info.auth.unwrap();
    assert_eq!(auth.username, "yaml_user");
    assert_eq!(auth.password, "yaml_pass");
}

fn base_type(type_def: &str) -> crate::Result<crate::yaml::schema::SqlType> {
    crate::yaml::YamlColumn::parse("c".to_string(), type_def)?.get_base_type()
}

#[test]
fn test_type_parameters_are_read_from_the_whole_definition() {
    use crate::yaml::schema::SqlType;

    let cases = [
        ("DECIMAL(12,4)", SqlType::Decimal(12, 4)),
        ("DECIMAL(12, 4)", SqlType::Decimal(12, 4)),
        ("numeric ( 8 , 3 ) NOT NULL", SqlType::Decimal(8, 3)),
        ("DECIMAL(7)", SqlType::Decimal(7, 0)),
        ("DECIMAL", SqlType::Decimal(10, 2)),
        ("VARCHAR(50) NOT NULL UNIQUE", SqlType::Varchar(50)),
        ("VARCHAR (20)", SqlType::Varchar(20)),
        ("VARCHAR", SqlType::Varchar(255)),
        ("CHAR(3)", SqlType::Char(3)),
        ("CHAR", SqlType::Char(1)),
        ("INTEGER REFERENCES users(id)", SqlType::Integer),
    ];
    for (type_def, expected) in cases {
        assert_eq!(base_type(type_def).unwrap(), expected, "{type_def}");
    }
}

#[test]
fn test_malformed_type_parameters_are_errors() {
    for type_def in [
        "VARCHAR)(",
        "VARCHAR1)0(0 NOT NULL",
        "VARCHAR(10",
        "VARCHAR()",
        "VARCHAR(abc)",
        "VARCHAR(-1)",
        "CHAR(1,2)",
        "DECIMAL(1,2,3)",
        "DECIMAL(a, b)",
        "DECIMAL(10,)",
        "INTEGER(11)",
        "TEXT (5)",
    ] {
        assert!(
            base_type(type_def).is_err(),
            "{type_def} should be rejected"
        );
    }
}

#[test]
fn test_malformed_type_in_database_file_is_an_error() {
    let yaml = "database:\n  name: d\ntables:\n  t:\n    columns:\n      email: \"VARCHAR1)0(0\"\n";
    assert!(crate::yaml::parse_yaml_database_str(yaml).is_err());
}
