//! MySQL scalar functions that work on already evaluated argument values.
//!
//! The executor evaluates arguments differently for constant expressions,
//! single-table rows and joined rows. These functions only depend on the
//! argument values, so every evaluation path shares one implementation.

use rust_decimal::prelude::ToPrimitive;
use serde_json::Value as Json;

use crate::YamlBaseError;
use crate::database::Value;

const FUNCTIONS: &[&str] = &[
    "FIND_IN_SET",
    "INET_ATON",
    "INET_NTOA",
    "SUBSTRING_INDEX",
    "JSON_EXTRACT",
    "JSON_OBJECT",
    "JSON_ARRAY",
    "JSON_UNQUOTE",
];

/// Whether `name` (upper case) is evaluated by [`evaluate`].
pub fn is_scalar_function(name: &str) -> bool {
    FUNCTIONS.contains(&name)
}

/// Evaluate the scalar function `name` (upper case) on evaluated arguments.
pub fn evaluate(name: &str, args: &[Value]) -> crate::Result<Value> {
    match name {
        "FIND_IN_SET" => find_in_set(args),
        "INET_ATON" => inet_aton(args),
        "INET_NTOA" => inet_ntoa(args),
        "SUBSTRING_INDEX" => substring_index(args),
        "JSON_EXTRACT" => json_extract(args),
        "JSON_OBJECT" => json_object(args),
        "JSON_ARRAY" => json_array(args),
        "JSON_UNQUOTE" => json_unquote(args),
        _ => Err(YamlBaseError::NotImplemented(format!(
            "Function '{}' is not implemented",
            name
        ))),
    }
}

fn error(message: impl Into<String>) -> YamlBaseError {
    YamlBaseError::Database {
        message: message.into(),
    }
}

fn expect_args<'a, const N: usize>(name: &str, args: &'a [Value]) -> crate::Result<&'a [Value; N]> {
    args.try_into().map_err(|_| {
        error(format!(
            "{} requires exactly {} argument{}",
            name,
            N,
            if N == 1 { "" } else { "s" }
        ))
    })
}

fn find_in_set(args: &[Value]) -> crate::Result<Value> {
    let [needle, list] = expect_args::<2>("FIND_IN_SET", args)?;
    match (needle, list) {
        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
        // An empty list holds no elements, not one empty element.
        (Value::Text(_), Value::Text(list)) if list.is_empty() => Ok(Value::Integer(0)),
        (Value::Text(needle), Value::Text(list)) => {
            let position = list.split(',').position(|item| item == needle);
            Ok(Value::Integer(position.map_or(0, |p| p as i64 + 1)))
        }
        _ => Err(error("FIND_IN_SET requires string arguments")),
    }
}

fn inet_aton(args: &[Value]) -> crate::Result<Value> {
    let [ip] = expect_args::<1>("INET_ATON", args)?;
    match ip {
        Value::Null => Ok(Value::Null),
        Value::Text(ip) => {
            let octets: Vec<&str> = ip.split('.').collect();
            if octets.len() != 4 {
                return Ok(Value::Null);
            }
            let mut result: i64 = 0;
            for octet in octets {
                // `u8::from_str` also accepts a leading '+'; MySQL does not.
                if !octet.bytes().all(|b| b.is_ascii_digit()) {
                    return Ok(Value::Null);
                }
                match octet.parse::<u8>() {
                    Ok(octet) => result = (result << 8) | i64::from(octet),
                    Err(_) => return Ok(Value::Null),
                }
            }
            Ok(Value::Integer(result))
        }
        _ => Err(error("INET_ATON requires string argument")),
    }
}

fn inet_ntoa(args: &[Value]) -> crate::Result<Value> {
    let [number] = expect_args::<1>("INET_NTOA", args)?;
    match number {
        Value::Null => Ok(Value::Null),
        Value::Integer(n) if (0..=i64::from(u32::MAX)).contains(n) => Ok(Value::Text(format!(
            "{}.{}.{}.{}",
            (n >> 24) & 0xFF,
            (n >> 16) & 0xFF,
            (n >> 8) & 0xFF,
            n & 0xFF
        ))),
        Value::Integer(_) => Ok(Value::Null),
        _ => Err(error("INET_NTOA requires integer argument")),
    }
}

fn substring_index(args: &[Value]) -> crate::Result<Value> {
    let [string, delimiter, count] = expect_args::<3>("SUBSTRING_INDEX", args)?;
    match (string, delimiter, count) {
        (Value::Null, _, _) | (_, Value::Null, _) | (_, _, Value::Null) => Ok(Value::Null),
        (Value::Text(string), Value::Text(delimiter), Value::Integer(count)) => {
            if delimiter.is_empty() || *count == 0 {
                return Ok(Value::Text(String::new()));
            }
            let parts: Vec<&str> = string.split(delimiter.as_str()).collect();
            let wanted = usize::try_from(count.unsigned_abs())
                .unwrap_or(usize::MAX)
                .min(parts.len());
            let result = if *count > 0 {
                parts[..wanted].join(delimiter)
            } else {
                parts[parts.len() - wanted..].join(delimiter)
            };
            Ok(Value::Text(result))
        }
        _ => Err(error(
            "SUBSTRING_INDEX requires string, string, integer arguments",
        )),
    }
}

/// One step of a JSON path such as `$.a[0]."b c"`.
enum PathStep {
    Key(String),
    Index(usize),
}

fn parse_json_path(path: &str) -> crate::Result<Vec<PathStep>> {
    let invalid = || error(format!("Invalid JSON path expression '{}'", path));
    let mut rest = path.trim().strip_prefix('$').ok_or_else(invalid)?;
    let mut steps = Vec::new();
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('.') {
            if let Some(quoted) = after.strip_prefix('"') {
                let end = quoted.find('"').ok_or_else(invalid)?;
                steps.push(PathStep::Key(quoted[..end].to_string()));
                rest = &quoted[end + 1..];
            } else {
                let end = after.find(['.', '[']).unwrap_or(after.len());
                if end == 0 || after[..end].contains('*') {
                    return Err(invalid());
                }
                steps.push(PathStep::Key(after[..end].to_string()));
                rest = &after[end..];
            }
        } else if let Some(after) = rest.strip_prefix('[') {
            let end = after.find(']').ok_or_else(invalid)?;
            let index = after[..end].trim().parse().map_err(|_| invalid())?;
            steps.push(PathStep::Index(index));
            rest = &after[end + 1..];
        } else {
            return Err(invalid());
        }
    }
    Ok(steps)
}

/// Serialize like MySQL: `{"a": 1, "b": [1, 2]}`.
pub fn json_to_mysql_text(json: &Json) -> String {
    match json {
        Json::Array(items) => {
            let items: Vec<String> = items.iter().map(json_to_mysql_text).collect();
            format!("[{}]", items.join(", "))
        }
        Json::Object(map) => {
            let members: Vec<String> = map
                .iter()
                .map(|(key, value)| {
                    format!(
                        "{}: {}",
                        Json::String(key.clone()),
                        json_to_mysql_text(value)
                    )
                })
                .collect();
            format!("{{{}}}", members.join(", "))
        }
        scalar => scalar.to_string(),
    }
}

fn value_to_json(value: &Value) -> Json {
    let number = |f: f64| serde_json::Number::from_f64(f).map_or(Json::Null, Json::Number);
    match value {
        Value::Null => Json::Null,
        Value::Boolean(b) => Json::Bool(*b),
        Value::Integer(n) => Json::Number((*n).into()),
        // Go through the shortest decimal representation so 45.67f32 stays 45.67.
        Value::Float(f) => number(f.to_string().parse().unwrap_or(f64::from(*f))),
        Value::Double(f) => number(*f),
        Value::Decimal(d) => d
            .to_f64()
            .map_or_else(|| Json::String(d.to_string()), number),
        Value::Text(s) => Json::String(s.clone()),
        Value::Date(d) => Json::String(d.to_string()),
        Value::Time(t) => Json::String(t.to_string()),
        Value::Timestamp(t) => Json::String(t.to_string()),
        Value::Uuid(u) => Json::String(u.to_string()),
        Value::Json(j) => j.clone(),
    }
}

fn json_document(name: &str, value: &Value) -> crate::Result<Option<Json>> {
    match value {
        Value::Null => Ok(None),
        Value::Json(json) => Ok(Some(json.clone())),
        Value::Text(text) => serde_json::from_str(text).map(Some).map_err(|e| {
            error(format!(
                "Invalid JSON text in argument 1 to {}: {}",
                name, e
            ))
        }),
        _ => Err(error(format!("{} requires a JSON document", name))),
    }
}

/// Returns the JSON text of the addressed value (strings stay quoted, as in
/// MySQL) or NULL when the path does not exist.
fn json_extract(args: &[Value]) -> crate::Result<Value> {
    let [document, path] = expect_args::<2>("JSON_EXTRACT", args)?;
    let path = match path {
        Value::Null => return Ok(Value::Null),
        Value::Text(path) => parse_json_path(path)?,
        _ => return Err(error("JSON_EXTRACT requires a path string")),
    };
    let Some(document) = json_document("JSON_EXTRACT", document)? else {
        return Ok(Value::Null);
    };
    let mut current = &document;
    for step in &path {
        let next = match step {
            PathStep::Key(key) => current.get(key.as_str()),
            PathStep::Index(index) => current.get(*index),
        };
        match next {
            Some(next) => current = next,
            None => return Ok(Value::Null),
        }
    }
    Ok(Value::Json(current.clone()))
}

fn json_object(args: &[Value]) -> crate::Result<Value> {
    if !args.len().is_multiple_of(2) {
        return Err(error(
            "JSON_OBJECT requires an even number of arguments (key-value pairs)",
        ));
    }
    let mut object = serde_json::Map::new();
    for pair in args.chunks(2) {
        let key = match &pair[0] {
            Value::Text(key) => key.clone(),
            Value::Null => return Err(error("JSON documents may not contain NULL member names")),
            other => match value_to_json(other) {
                Json::String(key) => key,
                key => key.to_string(),
            },
        };
        object.insert(key, value_to_json(&pair[1]));
    }
    Ok(Value::Json(Json::Object(object)))
}

fn json_array(args: &[Value]) -> crate::Result<Value> {
    let items = args.iter().map(value_to_json).collect();
    Ok(Value::Json(Json::Array(items)))
}

fn json_unquote(args: &[Value]) -> crate::Result<Value> {
    let [value] = expect_args::<1>("JSON_UNQUOTE", args)?;
    match value {
        Value::Json(Json::String(text)) => Ok(Value::Text(text.clone())),
        Value::Json(json) => Ok(Value::Text(json_to_mysql_text(json))),
        Value::Text(text) if text.len() >= 2 && text.starts_with('"') && text.ends_with('"') => Ok(
            Value::Text(serde_json::from_str::<String>(text).unwrap_or_else(|_| text.clone())),
        ),
        other => Ok(other.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::Text(s.to_string())
    }

    /// A JSON function result as MySQL prints it.
    fn printed(value: Value) -> String {
        match value {
            Value::Json(json) => json_to_mysql_text(&json),
            other => panic!("expected a JSON value, got {other:?}"),
        }
    }

    #[test]
    fn find_in_set_is_one_based_and_exact() {
        let found = evaluate("FIND_IN_SET", &[text("b"), text("a,b,c")]).unwrap();
        assert_eq!(found, Value::Integer(2));
        let missing = evaluate("FIND_IN_SET", &[text("d"), text("a,b,c")]).unwrap();
        assert_eq!(missing, Value::Integer(0));
        let empty_list = evaluate("FIND_IN_SET", &[text(""), text("")]).unwrap();
        assert_eq!(empty_list, Value::Integer(0));
        let empty_element = evaluate("FIND_IN_SET", &[text(""), text("a,,b")]).unwrap();
        assert_eq!(empty_element, Value::Integer(2));
        let null = evaluate("FIND_IN_SET", &[Value::Null, text("a")]).unwrap();
        assert_eq!(null, Value::Null);
    }

    #[test]
    fn inet_round_trip() {
        let n = evaluate("INET_ATON", &[text("192.168.1.1")]).unwrap();
        assert_eq!(n, Value::Integer(3232235777));
        let ip = evaluate("INET_NTOA", &[n]).unwrap();
        assert_eq!(ip, text("192.168.1.1"));
    }

    #[test]
    fn inet_invalid_input_is_null() {
        assert_eq!(
            evaluate("INET_ATON", &[text("1.2.3")]).unwrap(),
            Value::Null
        );
        assert_eq!(
            evaluate("INET_ATON", &[text("1.2.3.256")]).unwrap(),
            Value::Null
        );
        assert_eq!(
            evaluate("INET_ATON", &[text("+1.2.3.4")]).unwrap(),
            Value::Null
        );
        assert_eq!(
            evaluate("INET_NTOA", &[Value::Integer(-1)]).unwrap(),
            Value::Null
        );
        assert_eq!(
            evaluate("INET_NTOA", &[Value::Integer(4294967296)]).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn substring_index_counts_from_either_end() {
        let call = |count| {
            evaluate(
                "SUBSTRING_INDEX",
                &[text("a.b.c.d"), text("."), Value::Integer(count)],
            )
            .unwrap()
        };
        assert_eq!(call(2), text("a.b"));
        assert_eq!(call(-2), text("c.d"));
        assert_eq!(call(0), text(""));
        assert_eq!(call(10), text("a.b.c.d"));
        assert_eq!(call(-10), text("a.b.c.d"));
    }

    #[test]
    fn json_extract_supports_keys_indexes_and_quoted_keys() {
        let doc = text(r#"{"a": {"b": [10, {"c": "x"}]}, "d e": true}"#);
        let extract = |path: &str| evaluate("JSON_EXTRACT", &[doc.clone(), text(path)]).unwrap();
        let printed_at = |path: &str| printed(extract(path));
        assert_eq!(printed_at("$.a.b[0]"), ("10"));
        assert_eq!(printed_at("$.a.b[1].c"), ("\"x\""));
        assert_eq!(printed_at(r#"$."d e""#), ("true"));
        assert_eq!(extract("$.a.missing"), Value::Null);
        assert_eq!(extract("$.a.b[5]"), Value::Null);
        assert_eq!(printed_at("$.a"), (r#"{"b": [10, {"c": "x"}]}"#));
    }

    #[test]
    fn json_extract_rejects_bad_paths_and_documents() {
        assert!(evaluate("JSON_EXTRACT", &[text("{}"), text("a.b")]).is_err());
        assert!(evaluate("JSON_EXTRACT", &[text("{}"), text("$.a[x]")]).is_err());
        assert!(evaluate("JSON_EXTRACT", &[text("not json"), text("$.a")]).is_err());
        assert_eq!(
            evaluate("JSON_EXTRACT", &[Value::Null, text("$.a")]).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn json_object_and_array_use_mysql_formatting() {
        let object = evaluate(
            "JSON_OBJECT",
            &[text("k"), text("v"), text("n"), Value::Integer(1)],
        )
        .unwrap();
        assert_eq!(printed(object), (r#"{"k": "v", "n": 1}"#));
        let array = evaluate(
            "JSON_ARRAY",
            &[
                text("a"),
                Value::Integer(2),
                Value::Null,
                Value::Boolean(true),
            ],
        )
        .unwrap();
        assert_eq!(printed(array), (r#"["a", 2, null, true]"#));
        assert_eq!(printed(evaluate("JSON_OBJECT", &[]).unwrap()), "{}");
        assert_eq!(printed(evaluate("JSON_ARRAY", &[]).unwrap()), "[]");
        assert!(evaluate("JSON_OBJECT", &[text("odd")]).is_err());
    }

    #[test]
    fn json_unquote_only_strips_json_string_quotes() {
        assert_eq!(
            evaluate("JSON_UNQUOTE", &[text(r#""a \"b\"""#)]).unwrap(),
            text(r#"a "b""#)
        );
        assert_eq!(
            evaluate("JSON_UNQUOTE", &[text("plain")]).unwrap(),
            text("plain")
        );
        assert_eq!(
            evaluate("JSON_UNQUOTE", &[Value::Null]).unwrap(),
            Value::Null
        );
    }
}
