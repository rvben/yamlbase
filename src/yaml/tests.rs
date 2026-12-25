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

    let serialized = serde_saphyr::to_string(&auth).unwrap();
    assert!(serialized.contains("username: user"));
    assert!(serialized.contains("password: pass"));

    let deserialized: AuthConfig = serde_saphyr::from_str(&serialized).unwrap();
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

    let db_info: DatabaseInfo = serde_saphyr::from_str(yaml_with_auth).unwrap();
    assert_eq!(db_info.name, "db1");
    assert!(db_info.auth.is_some());
    assert_eq!(db_info.auth.as_ref().unwrap().username, "user1");

    // Test without auth
    let yaml_without_auth = r#"
name: "db2"
"#;

    let db_info: DatabaseInfo = serde_saphyr::from_str(yaml_without_auth).unwrap();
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

fn reference(type_def: &str) -> crate::Result<Option<(String, String)>> {
    let column = crate::yaml::schema::YamlColumn::parse("c".to_string(), type_def)?;
    Ok(column.references.map(|r| (r.table, r.column)))
}

#[test]
fn test_references_are_read_with_any_spacing() {
    let users_id = Some(("users".to_string(), "id".to_string()));
    for type_def in [
        "INTEGER REFERENCES users(id)",
        "INTEGER REFERENCES users (id)",
        "INTEGER references users ( id ) NOT NULL",
        "INTEGER REFERENCES users(id) ON DELETE CASCADE",
        "INTEGER REFERENCES users (id) CHECK (c > 0)",
    ] {
        assert_eq!(reference(type_def).unwrap(), users_id, "{type_def}");
    }
    for type_def in [
        "INTEGER",
        "INTEGER REFERENCES users",
        "INTEGER REFERENCES users CHECK (c > 0)",
    ] {
        assert_eq!(reference(type_def).unwrap(), None, "{type_def}");
    }

    let parse = |type_def| crate::yaml::schema::YamlColumn::parse("c".to_string(), type_def);
    let column = parse("INTEGER REFERENCES users (id) NOT NULL UNIQUE").unwrap();
    assert!(!column.is_nullable && column.is_unique);
    // The referenced column's name is not a constraint of this column.
    let column = parse("INTEGER REFERENCES users ( unique )").unwrap();
    assert!(!column.is_unique);
}

#[test]
fn test_malformed_references_are_errors() {
    for type_def in [
        "INTEGER REFERENCES users)id(",
        "INTEGER REFERENCES users)(id",
        "INTEGER REFERENCES users )id(",
        "INTEGER REFERENCES users(id",
        "INTEGER REFERENCES users()",
        "INTEGER REFERENCES users(id))",
        "INTEGER REFERENCES users((id))",
        "INTEGER REFERENCES users(id, name)",
        "INTEGER REFERENCES (id)",
    ] {
        let error = reference(type_def).expect_err(type_def).to_string();
        assert!(
            error.contains("Column 'c'") && error.contains("REFERENCES"),
            "{type_def}: {error}"
        );
    }

    let yaml = "database:\n  name: d\ntables:\n  t:\n    columns:\n      u: \"INTEGER REFERENCES users)id(\"\n";
    assert!(crate::yaml::parse_yaml_database_str(yaml).is_err());
}

#[test]
fn test_words_in_a_quoted_default_are_not_constraints() {
    let parse = |type_def: &str| crate::yaml::schema::YamlColumn::parse("c".to_string(), type_def);
    for (type_def, default) in [
        (
            "TEXT DEFAULT 'see references (appendix)'",
            "'see references (appendix)'",
        ),
        (
            "TEXT DEFAULT 'it''s unique, references x)y('",
            "'it''s unique, references x)y('",
        ),
        ("TEXT DEFAULT 'pending'", "'pending'"),
        ("TEXT DEFAULT ''", "''"),
        ("INTEGER DEFAULT 5", "5"),
    ] {
        let column = parse(type_def).expect(type_def);
        assert_eq!(column.default_value.as_deref(), Some(default), "{type_def}");
        assert!(column.references.is_none(), "{type_def}");
        assert!(!column.is_unique && column.is_nullable, "{type_def}");

        // Constraints after the default still count.
        let column = parse(&format!("{type_def} NOT NULL REFERENCES users(id)")).unwrap();
        assert_eq!(column.default_value.as_deref(), Some(default), "{type_def}");
        assert!(!column.is_nullable, "{type_def}");
        assert_eq!(column.references.unwrap().table, "users", "{type_def}");
    }
}

/// Loads a one-row table whose `v` column has `column_type` and holds the
/// YAML text `literal`, returning the stored cell.
fn load_cell(column_type: &str, literal: &str) -> crate::Result<crate::database::Value> {
    let yaml = format!(
        "database:\n  name: d\ntables:\n  t:\n    columns:\n      id: \"INTEGER PRIMARY KEY\"\n      v: \"{column_type}\"\n    data:\n      - id: 1\n        v: {literal}\n"
    );
    let (database, _) = crate::yaml::parse_yaml_database_str(&yaml)?;
    Ok(database.get_table("t").unwrap().rows[0][1].clone())
}

/// The value a row gets when it leaves out its `v` column.
fn missing_cell(column_type: &str) -> crate::Result<crate::database::Value> {
    let yaml = format!(
        "database:\n  name: d\ntables:\n  t:\n    columns:\n      id: \"INTEGER PRIMARY KEY\"\n      v: \"{column_type}\"\n    data:\n      - id: 1\n"
    );
    let (database, _) = crate::yaml::parse_yaml_database_str(&yaml)?;
    Ok(database.get_table("t").unwrap().rows[0][1].clone())
}

#[test]
fn test_a_missing_value_takes_the_default() {
    use crate::database::Value;
    let text = |s: &str| Value::Text(s.to_string());
    for (type_def, expected) in [
        ("INTEGER DEFAULT 5", Value::Integer(5)),
        ("INTEGER default 5", Value::Integer(5)),
        ("INTEGER DEFAULT '5'", Value::Integer(5)),
        ("INTEGER DEFAULT -5", Value::Integer(-5)),
        ("INTEGER DEFAULT TRUE", Value::Integer(1)),
        ("VARCHAR(20) DEFAULT 'pending'", text("pending")),
        ("TEXT DEFAULT 'Two Words'", text("Two Words")),
        ("TEXT DEFAULT 'it''s'", text("it's")),
        ("TEXT DEFAULT ''", text("")),
        ("TEXT DEFAULT 'NULL'", text("NULL")),
        ("TEXT DEFAULT 'true'", text("true")),
        (
            "TEXT DEFAULT 'CURRENT_TIMESTAMP'",
            text("CURRENT_TIMESTAMP"),
        ),
        ("TEXT DEFAULT Draft", text("Draft")),
        ("BOOLEAN DEFAULT true", Value::Boolean(true)),
        ("BOOLEAN DEFAULT FALSE", Value::Boolean(false)),
        ("BOOLEAN DEFAULT 1", Value::Boolean(true)),
        ("BOOLEAN DEFAULT 'f'", Value::Boolean(false)),
        ("JSON DEFAULT '{}'", Value::Json(serde_json::json!({}))),
    ] {
        assert_eq!(missing_cell(type_def).unwrap(), expected, "{type_def}");
        let required = format!("{type_def} NOT NULL");
        assert_eq!(missing_cell(&required).unwrap(), expected, "{required}");
    }
    for type_def in ["TEXT", "TEXT DEFAULT NULL"] {
        assert_eq!(missing_cell(type_def).unwrap(), Value::Null, "{type_def}");
    }
}

#[test]
fn test_an_explicit_null_does_not_take_the_default() {
    assert_eq!(
        load_cell("INTEGER DEFAULT 5", "null").unwrap(),
        crate::database::Value::Null
    );
}

#[test]
fn test_the_current_time_as_a_default_fits_the_column_type() {
    use crate::database::Value;
    let matches = |type_def: &str, expected: fn(&Value) -> bool| {
        let value = missing_cell(type_def).unwrap();
        assert!(expected(&value), "{type_def}: {value:?}");
    };
    for default in ["CURRENT_TIMESTAMP", "current_timestamp", "NOW()", "now()"] {
        matches(&format!("TIMESTAMP DEFAULT {default}"), |v| {
            matches!(v, Value::Timestamp(_))
        });
    }
    matches("TIMESTAMP DEFAULT CURRENT_TIMESTAMP(6)", |v| {
        matches!(v, Value::Timestamp(_))
    });
    matches("DATE DEFAULT CURRENT_DATE", |v| matches!(v, Value::Date(_)));
    matches("DATE DEFAULT CURRENT_TIMESTAMP", |v| {
        matches!(v, Value::Date(_))
    });
    matches(
        "TIMESTAMP DEFAULT CURRENT_DATE",
        |v| matches!(v, Value::Timestamp(at) if at.time() == chrono::NaiveTime::MIN),
    );
    matches("TIME DEFAULT CURRENT_TIME", |v| matches!(v, Value::Time(_)));
    matches(
        "TEXT DEFAULT CURRENT_DATE",
        |v| matches!(v, Value::Text(text) if text.len() == "2025-01-31".len()),
    );
}

#[test]
fn test_an_unusable_default_is_null_or_an_error() {
    for type_def in [
        "INTEGER DEFAULT nextval('seq')",
        "INTEGER DEFAULT 'abc'",
        "INTEGER DEFAULT CURRENT_TIMESTAMP",
        "BOOLEAN DEFAULT maybe",
        "JSON DEFAULT '{'",
        "DATE DEFAULT 'soon'",
        "DATE DEFAULT CURRENT_TIME",
        "TIME DEFAULT CURRENT_DATE",
        // Part of an expression is not its value.
        "INTEGER DEFAULT 5 * 60",
        "INTEGER DEFAULT 5 + 1",
        "TEXT DEFAULT lower ('X')",
        "TEXT DEFAULT 'pending' || '_x'",
        "TIMESTAMP DEFAULT CURRENT_TIMESTAMP + INTERVAL '1 day'",
        "TIMESTAMP DEFAULT now() - make_interval(1)",
        "TIMESTAMP DEFAULT now() AT TIME ZONE 'utc'",
        // The quote is never closed.
        "TEXT DEFAULT 'open",
    ] {
        assert_eq!(
            missing_cell(type_def).unwrap(),
            crate::database::Value::Null,
            "{type_def}"
        );
        let error = missing_cell(&format!("{type_def} NOT NULL"))
            .expect_err(type_def)
            .to_string();
        assert!(
            error.contains("'v'") && error.contains("'t'") && error.contains("default"),
            "{type_def}: {error}"
        );
    }
    // A row with a value does not need the default.
    assert_eq!(
        load_cell("INTEGER DEFAULT 5 * 60 NOT NULL", "1").unwrap(),
        crate::database::Value::Integer(1)
    );
}

#[test]
fn test_clauses_after_a_default_are_not_part_of_it() {
    use crate::database::Value;
    for clause in [
        "CHECK (v > 0)",
        "COMMENT 'a number'",
        "UNIQUE",
        "REFERENCES t(id)",
        "AUTO_INCREMENT",
    ] {
        let type_def = format!("INTEGER DEFAULT 5 {clause}");
        assert_eq!(missing_cell(&type_def).unwrap(), Value::Integer(5));
    }
    let value = missing_cell("TIMESTAMP DEFAULT now() ON UPDATE CURRENT_TIMESTAMP").unwrap();
    assert!(matches!(value, Value::Timestamp(_)), "{value:?}");
}

#[test]
fn test_scalars_resolve_under_yaml_1_2() {
    use crate::database::Value;
    // YAML 1.1 booleans, leading-zero and underscored numbers stay text.
    for literal in ["yes", "no", "on", "off", "y", "0755", "1_000", "0x_1F"] {
        assert_eq!(
            load_cell("TEXT", literal).unwrap(),
            Value::Text(literal.to_string()),
            "{literal}"
        );
    }
    assert_eq!(load_cell("BOOLEAN", "true").unwrap(), Value::Boolean(true));
    assert_eq!(load_cell("INTEGER", "0x1F").unwrap(), Value::Integer(31));
    assert_eq!(load_cell("TEXT", "~").unwrap(), Value::Null);
}

#[test]
fn test_decimal_keeps_the_written_scale() {
    use crate::database::Value;
    let Value::Decimal(d) = load_cell("DECIMAL(10,2)", "1.0").unwrap() else {
        panic!("not a decimal");
    };
    assert_eq!(d.to_string(), "1.0");
    let Value::Decimal(d) = load_cell("DECIMAL(25,0)", "18446744073709551615").unwrap() else {
        panic!("not a decimal");
    };
    assert_eq!(d.to_string(), "18446744073709551615");
}

#[test]
fn test_integers_beyond_64_bits_are_errors_not_rounded() {
    use crate::database::Value;
    for column_type in ["INTEGER", "DOUBLE", "DECIMAL(25,0)"] {
        for literal in [
            "18446744073709551616",
            "-9223372036854775809",
            "+99999999999999999999",
        ] {
            let err = load_cell(column_type, literal).unwrap_err().to_string();
            assert!(
                err.contains("outside the 64-bit range") && err.contains("line 10 column 12"),
                "{column_type} {literal}: {err}"
            );
        }
    }
    // Quoted, the same digits load exactly into a DECIMAL column.
    let Value::Decimal(d) = load_cell("DECIMAL(25,0)", "\"18446744073709551617\"").unwrap() else {
        panic!("not a decimal");
    };
    assert_eq!(d.to_string(), "18446744073709551617");
    assert_eq!(
        load_cell("INTEGER", "-9223372036854775808").unwrap(),
        Value::Integer(i64::MIN)
    );
    assert_eq!(
        load_cell("INTEGER", "9223372036854775807").unwrap(),
        Value::Integer(i64::MAX)
    );
}

#[test]
fn test_wide_hex_and_octal_integers_are_errors_not_text() {
    for literal in ["0x10000000000000000", "0o2000000000000000000000"] {
        let err = load_cell("JSON", &format!("[{literal}]"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("outside the 64-bit range"), "{literal}: {err}");
    }
    assert_eq!(
        load_cell("INTEGER", "0xFFFFFFFFFFFFFFF").unwrap(),
        crate::database::Value::Integer(0xFFF_FFFF_FFFF_FFFF)
    );
}

#[test]
fn test_decimal_from_a_float_keeps_the_even_tie_digit() {
    // The float nearest 1000000000000000.2 is ...0.25, equally close to .2 and
    // .3; the shortest spelling with the even last digit is the one stored.
    let crate::database::Value::Decimal(d) =
        load_cell("DECIMAL(20,1)", "1000000000000000.2").unwrap()
    else {
        panic!("not a decimal");
    };
    assert_eq!(d.to_string(), "1000000000000000.2");
}

#[test]
fn test_non_finite_numbers_in_json_are_errors_not_null() {
    for literal in ["[1e999]", "{a: .nan}", "[[-.inf]]"] {
        let err = load_cell("JSON", literal).unwrap_err().to_string();
        assert!(
            err.contains("JSON has no value for the number"),
            "{literal}: {err}"
        );
    }
}

#[test]
fn test_float_at_two_to_the_63_does_not_saturate_into_an_integer() {
    assert!(load_cell("INTEGER", "9223372036854775808.0").is_err());
    assert!(load_cell("INTEGER", "9223372036854775808").is_err());
    assert!(load_cell("INTEGER", "-9223372036854775808.0").is_ok());
}

#[test]
fn test_duplicate_keys_are_errors() {
    let column = "database:\n  name: d\ntables:\n  t:\n    columns:\n      id: \"INTEGER\"\n      id: \"TEXT\"\n";
    assert!(crate::yaml::parse_yaml_database_str(column).is_err());
    let cell = "database:\n  name: d\ntables:\n  t:\n    columns:\n      id: \"INTEGER\"\n    data:\n      - id: 1\n        id: 2\n";
    let err = crate::yaml::parse_yaml_database_str(cell)
        .unwrap_err()
        .to_string();
    assert!(err.contains("duplicate mapping key"), "{err}");
    // Keys spelled differently but resolving to the same value would collapse
    // into one JSON key.
    for literal in ["{True: a, true: b}", "{1: a, 0x1: b}", "{1.0: a, 1.00: b}"] {
        let err = load_cell("JSON", literal).unwrap_err().to_string();
        assert!(err.contains("duplicate mapping key"), "{literal}: {err}");
    }
    assert!(load_cell("JSON", "{1: a, 2: a, true: a, false: a, x: a}").is_ok());
}

#[test]
fn test_unknown_tags_are_errors() {
    assert!(load_cell("TEXT", "!custom foo").is_err());
    assert_eq!(
        load_cell("TEXT", "!!str 12").unwrap(),
        crate::database::Value::Text("12".to_string())
    );
}

#[test]
fn test_keys_without_a_value_load_as_empty() {
    let yaml = "database:\n  name: d\ntables:\n  t:\n    columns:\n    data:\n";
    let (database, _) = crate::yaml::parse_yaml_database_str(yaml).unwrap();
    let table = database.get_table("t").unwrap();
    assert!(table.columns.is_empty() && table.rows.is_empty());
    // Leaving out a required key is still an error.
    assert!(crate::yaml::parse_yaml_database_str("database:\n  name: d\n").is_err());
    assert!(
        crate::yaml::parse_yaml_database_str("database:\n  name: d\ntables:\n  t:\n    data:\n")
            .is_err()
    );
}

#[test]
fn test_a_bare_dash_row_loads_with_defaults_and_nulls() {
    let yaml = "database:\n  name: d\ntables:\n  t:\n    columns:\n      v: \"TEXT\"\n      n: \"INTEGER NOT NULL DEFAULT 7\"\n    data:\n      -\n";
    let (database, _) = crate::yaml::parse_yaml_database_str(yaml).unwrap();
    use crate::database::Value;
    assert_eq!(
        database.get_table("t").unwrap().rows,
        vec![vec![Value::Null, Value::Integer(7)]]
    );
}

#[test]
fn test_one_anchor_can_be_reused_across_many_rows() {
    let rows: String = (0..150)
        .map(|i| format!("      - {{id: {i}, v: *greeting}}\n"))
        .collect();
    let yaml = format!(
        "database:\n  name: d\ntables:\n  t:\n    columns:\n      id: \"INTEGER\"\n      v: \"TEXT\"\n    data:\n      - {{id: -1, v: &greeting hello}}\n{rows}"
    );
    let (database, _) = crate::yaml::parse_yaml_database_str(&yaml).unwrap();
    assert_eq!(database.get_table("t").unwrap().rows.len(), 151);
}

#[test]
fn test_a_merge_key_copies_the_aliased_row() {
    let yaml = "database:\n  name: d\ntables:\n  t:\n    columns:\n      id: \"INTEGER\"\n      role: \"TEXT\"\n    data:\n      - &admin {id: 1, role: admin}\n      - {<<: *admin, id: 2}\n";
    let (database, _) = crate::yaml::parse_yaml_database_str(yaml).unwrap();
    use crate::database::Value;
    let admin = Value::Text("admin".to_string());
    assert_eq!(
        database.get_table("t").unwrap().rows,
        vec![
            vec![Value::Integer(1), admin.clone()],
            vec![Value::Integer(2), admin]
        ]
    );
}

#[test]
fn test_exponential_alias_expansion_is_refused() {
    let mut cell = "{a0: &a0 [x, x, x, x, x, x, x, x, x, x]".to_string();
    for i in 1..10 {
        let refs = vec![format!("*a{}", i - 1); 10].join(", ");
        cell.push_str(&format!(", a{i}: &a{i} [{refs}]"));
    }
    cell.push('}');
    let err = load_cell("JSON", &cell).unwrap_err().to_string();
    assert!(err.contains("budget breached"), "{err}");
}

#[test]
fn test_nesting_is_capped_at_64_levels() {
    let nested = |depth: usize| format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
    // The table, row and cell levels count toward the cap.
    assert!(load_cell("JSON", &nested(50)).is_ok());
    let err = load_cell("JSON", &nested(70)).unwrap_err().to_string();
    assert!(err.contains("budget breached"), "{err}");
}

#[test]
fn test_large_files_are_not_cut_off() {
    // Over 250,000 nodes, past the reader's default node budget.
    let items = vec!["1"; 260_000].join(",");
    let crate::database::Value::Json(json) = load_cell("JSON", &format!("[{items}]")).unwrap()
    else {
        panic!("not JSON");
    };
    assert_eq!(json.as_array().unwrap().len(), 260_000);
}
