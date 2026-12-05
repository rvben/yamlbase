//! Parses the input as SQL in each dialect yamlbase speaks and runs every
//! statement that parses through the query executor against a small fixed
//! database. Errors are expected; panics, hangs and crashes are findings.
#![no_main]

use std::sync::{Arc, LazyLock};

use libfuzzer_sys::fuzz_target;
use tokio::runtime::Runtime;
use yamlbase::database::Storage;
use yamlbase::sql::{QueryExecutor, SqlDialect, parse_sql_with_dialect};
use yamlbase::yaml::parse_yaml_database_str;

const DATABASE: &str = r#"
database:
  name: fuzz
tables:
  users:
    columns:
      id: "INTEGER PRIMARY KEY"
      name: "VARCHAR(50) NOT NULL"
      email: "VARCHAR(100)"
      active: "BOOLEAN"
      balance: "DECIMAL(10,2)"
      created: "TIMESTAMP"
      birthday: "DATE"
    data:
      - {id: 1, name: "Ann", email: "ann@example.com", active: true, balance: 10.50, created: "2024-01-15 10:30:00", birthday: "1990-05-01"}
      - {id: 2, name: "Bo", email: null, active: false, balance: -3.25, created: "2024-02-29 23:59:59", birthday: "2000-02-29"}
      - {id: 3, name: "Cy", email: "cy@example.com", active: true, balance: 0, created: "2023-12-31 00:00:00", birthday: null}
  orders:
    columns:
      id: "INTEGER PRIMARY KEY"
      user_id: "INTEGER REFERENCES users(id)"
      amount: "FLOAT"
      note: "TEXT"
    data:
      - {id: 1, user_id: 1, amount: 9.99, note: "first"}
      - {id: 2, user_id: 1, amount: 100.0, note: ""}
      - {id: 3, user_id: 2, amount: 0.5, note: null}
"#;

struct Harness {
    runtime: Runtime,
    executor: QueryExecutor,
}

static HARNESS: LazyLock<Harness> = LazyLock::new(|| {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let (database, _) = parse_yaml_database_str(DATABASE).expect("fuzz database");
    let storage = Arc::new(Storage::new(database));
    let executor = runtime
        .block_on(QueryExecutor::new(storage))
        .expect("query executor");
    Harness { runtime, executor }
});

fuzz_target!(|data: &[u8]| {
    let Ok(sql) = std::str::from_utf8(data) else {
        return;
    };
    let harness = &*HARNESS;
    for dialect in [SqlDialect::PostgreSQL, SqlDialect::MySQL, SqlDialect::Generic] {
        let Ok(statements) = parse_sql_with_dialect(sql, dialect) else {
            continue;
        };
        for statement in &statements {
            let _ = harness.runtime.block_on(harness.executor.execute(statement));
        }
    }
});
