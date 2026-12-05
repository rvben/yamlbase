//! Loads the input as a yamlbase database file: YAML deserialization, column
//! type definitions, value conversion and row validation. Errors are
//! expected; panics, hangs and crashes are findings.
#![no_main]

use libfuzzer_sys::fuzz_target;
use yamlbase::yaml::parse_yaml_database_str;

fuzz_target!(|data: &[u8]| {
    if let Ok(yaml) = std::str::from_utf8(data) {
        let _ = parse_yaml_database_str(yaml);
    }
});
