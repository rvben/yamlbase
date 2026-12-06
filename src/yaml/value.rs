//! The value of a table cell as written in the YAML file, before it is
//! converted to its column's SQL type.

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};
use std::collections::HashSet;
use std::fmt;

/// A YAML node: a scalar resolved under the YAML 1.2 core schema, or a
/// collection of nodes.
#[derive(Debug, Clone, PartialEq)]
pub enum YamlValue {
    Null,
    Bool(bool),
    Number(YamlNumber),
    String(String),
    Sequence(Vec<YamlValue>),
    /// Entries in document order. Keys are nodes too, since YAML allows any
    /// scalar as a key.
    Mapping(Vec<(YamlValue, YamlValue)>),
}

/// A YAML number, kept as the integer or float it was written as.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum YamlNumber {
    Integer(i64),
    /// An integer above `i64::MAX`.
    Unsigned(u64),
    Float(f64),
}

impl YamlNumber {
    /// The number as an `i64`, if it is an integer in range.
    pub fn as_i64(&self) -> Option<i64> {
        match *self {
            YamlNumber::Integer(i) => Some(i),
            YamlNumber::Unsigned(_) | YamlNumber::Float(_) => None,
        }
    }

    /// The number as an `f64`, rounding integers that have no exact `f64`.
    pub fn as_f64(&self) -> Option<f64> {
        match *self {
            YamlNumber::Integer(i) => Some(i as f64),
            YamlNumber::Unsigned(u) => Some(u as f64),
            YamlNumber::Float(f) => Some(f),
        }
    }
}

/// Integers print in full. Floats print in their shortest round-trip form
/// with a fractional part kept (`1.0`, `0.1`), switching to an exponent for
/// very large or small magnitudes (`1e20`), and the non-finite floats print
/// in YAML spelling (`.inf`, `-.inf`, `.nan`). A DECIMAL column parses this
/// text, so `1.0` keeps its scale of one. When two shortest spellings are
/// equally close, as `1000000000000000.2` and `.3` are to the float both
/// parse to, `zmij` picks the even one, the same digits the `ryu` formatter
/// of earlier releases chose; Rust's `{:?}` can pick the other.
impl fmt::Display for YamlNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            YamlNumber::Integer(i) => write!(f, "{i}"),
            YamlNumber::Unsigned(u) => write!(f, "{u}"),
            YamlNumber::Float(x) if x.is_nan() => f.write_str(".nan"),
            YamlNumber::Float(x) if x.is_infinite() => f.write_str(if x.is_sign_negative() {
                "-.inf"
            } else {
                ".inf"
            }),
            YamlNumber::Float(x) => f.write_str(zmij::Buffer::new().format_finite(x)),
        }
    }
}

impl<'de> Deserialize<'de> for YamlValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(YamlValueVisitor)
    }
}

struct YamlValueVisitor;

impl<'de> Visitor<'de> for YamlValueVisitor {
    type Value = YamlValue;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any YAML value")
    }

    fn visit_bool<E>(self, b: bool) -> Result<YamlValue, E> {
        Ok(YamlValue::Bool(b))
    }

    fn visit_i64<E>(self, i: i64) -> Result<YamlValue, E> {
        Ok(YamlValue::Number(YamlNumber::Integer(i)))
    }

    fn visit_u64<E>(self, u: u64) -> Result<YamlValue, E> {
        Ok(YamlValue::Number(match i64::try_from(u) {
            Ok(i) => YamlNumber::Integer(i),
            Err(_) => YamlNumber::Unsigned(u),
        }))
    }

    fn visit_f64<E>(self, x: f64) -> Result<YamlValue, E> {
        Ok(YamlValue::Number(YamlNumber::Float(x)))
    }

    fn visit_str<E>(self, s: &str) -> Result<YamlValue, E> {
        Ok(YamlValue::String(s.to_owned()))
    }

    fn visit_string<E>(self, s: String) -> Result<YamlValue, E> {
        Ok(YamlValue::String(s))
    }

    fn visit_unit<E>(self) -> Result<YamlValue, E> {
        Ok(YamlValue::Null)
    }

    fn visit_none<E>(self) -> Result<YamlValue, E> {
        Ok(YamlValue::Null)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<YamlValue, D::Error> {
        YamlValue::deserialize(deserializer)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<YamlValue, A::Error> {
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(4096));
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(YamlValue::Sequence(items))
    }

    /// The reader rejects keys spelled the same; this also rejects keys that
    /// resolve to the same value, such as `True` and `true` or `1` and `0x1`,
    /// which would otherwise collapse into one JSON key.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<YamlValue, A::Error> {
        let mut entries = Vec::with_capacity(map.size_hint().unwrap_or(0).min(4096));
        let mut seen = HashSet::new();
        while let Some((key, value)) = map.next_entry::<YamlValue, YamlValue>()? {
            if !seen.insert(format!("{key:?}")) {
                return Err(de::Error::custom(format_args!(
                    "duplicate mapping key: {key:?}"
                )));
            }
            entries.push((key, value));
        }
        Ok(YamlValue::Mapping(entries))
    }
}

impl Serialize for YamlValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            YamlValue::Null => serializer.serialize_unit(),
            YamlValue::Bool(b) => serializer.serialize_bool(*b),
            YamlValue::Number(YamlNumber::Integer(i)) => serializer.serialize_i64(*i),
            YamlValue::Number(YamlNumber::Unsigned(u)) => serializer.serialize_u64(*u),
            YamlValue::Number(YamlNumber::Float(x)) => serializer.serialize_f64(*x),
            YamlValue::String(s) => serializer.serialize_str(s),
            YamlValue::Sequence(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
            YamlValue::Mapping(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries {
                    map.serialize_entry(key, value)?;
                }
                map.end()
            }
        }
    }
}
