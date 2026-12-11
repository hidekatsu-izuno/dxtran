//! JSON object records with declared SQL types and exact decimal conversion.
use super::csv::CsvRecord;
use crate::{
    error::{Error, Result},
    field::{CompiledField, FieldType, ValueSink, parse_decimal},
    framing::MAX_RECORD,
};
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};
use sonic_rs::{JsonValueTrait, LazyValue};
use std::{
    borrow::Cow,
    collections::{BTreeMap, btree_map::Entry},
    fmt,
    io::{BufRead, Read},
};

struct Object<'a>(BTreeMap<Cow<'a, str>, LazyValue<'a>>);

#[derive(Deserialize)]
#[serde(transparent)]
struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

impl<'de> Deserialize<'de> for Object<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> Visitor<'de> for ObjectVisitor {
            type Value = Object<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("one JSON object per line")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut fields = BTreeMap::new();
                while let Some((Key(key), value)) = map.next_entry::<Key<'de>, LazyValue<'de>>()? {
                    match fields.entry(key) {
                        Entry::Vacant(entry) => {
                            entry.insert(value);
                        }
                        Entry::Occupied(entry) => {
                            return Err(de::Error::custom(format!(
                                "duplicate JSON key {:?}",
                                entry.key()
                            )));
                        }
                    }
                }
                Ok(Object(fields))
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}

// Sonic's lazy validation skips over the four hex digits in Unicode escapes.
fn validate_unicode_escapes(line: &[u8]) -> Result<()> {
    let mut escapes = memchr::memchr_iter(b'\\', line);
    while let Some(index) = escapes.next() {
        match line.get(index + 1) {
            Some(b'\\') => {
                escapes.next();
            }
            Some(b'u')
                if !line
                    .get(index + 2..index + 6)
                    .is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit)) =>
            {
                return Err(Error::input("invalid JSON Unicode escape"));
            }
            _ => {}
        }
    }
    Ok(())
}

pub(super) fn read_record(
    reader: &mut impl BufRead,
    fields: &[CompiledField],
    line: &mut Vec<u8>,
    record: &mut CsvRecord,
) -> Result<usize> {
    line.clear();
    let bytes = reader
        .take(MAX_RECORD as u64 + 1)
        .read_until(b'\n', line)
        .map_err(|e| Error::input(e.to_string()))?;
    if bytes == 0 {
        return Ok(0);
    }
    if bytes > MAX_RECORD {
        return Err(Error::input("JSONL record exceeds 16 MiB"));
    }
    // LazyValue can access raw strings before from_slice finishes validating UTF-8.
    let line = simdutf8::basic::from_utf8(line).map_err(|_| Error::input("invalid UTF-8"))?;
    validate_unicode_escapes(line.as_bytes())?;
    let Object(object) = sonic_rs::from_str(line).map_err(|e| Error::input(e.to_string()))?;
    record.text.clear();
    record.ends.clear();
    for field in fields {
        let name = field.spec.name.as_deref().unwrap();
        let key = field.spec.source_name.as_deref().unwrap_or(name);
        let value = object.get(key).filter(|value| !value.is_null());
        if let Some(value) = value {
            let raw = value.as_raw_str();
            if field.spec.kind.as_deref() == Some("json") {
                record.text.push_str(raw);
            } else {
                match field.kind {
                    FieldType::Boolean if matches!(raw, "true" | "false") => {
                        record.text.push_str(raw)
                    }
                    FieldType::Decimal
                        if raw.starts_with(|c: char| c == '-' || c.is_ascii_digit()) =>
                    {
                        record.text.push_str(raw)
                    }
                    FieldType::Boolean | FieldType::Decimal => {
                        let expected = if field.kind == FieldType::Boolean {
                            "boolean"
                        } else {
                            "number"
                        };
                        return Err(Error::input(format!("expected a JSON {expected}"))
                            .context(format!("column {name}")));
                    }
                    _ => {
                        let text = value.as_str().ok_or_else(|| {
                            Error::input("expected a JSON string").context(format!("column {name}"))
                        })?;
                        record.text.push_str(text);
                    }
                }
            }
        }
        record.ends.push((record.text.len(), value.is_some()));
    }
    Ok(bytes)
}

pub(super) fn decode_record(
    fields: &[CompiledField],
    record: &CsvRecord,
    values: &mut impl ValueSink,
) -> Result<()> {
    for (field, (text, present)) in fields.iter().zip(record.cells()) {
        let result = if present && field.kind == FieldType::Decimal {
            decimal(text, field.precision, field.scale)
                .and_then(|value| values.decimal(Some(value), field.precision(), field.scale))
        } else {
            field.parse_text_to(present.then(|| field.trim_text(text)), values)
        };
        result.map_err(|e| e.context(format!("column {}", field.spec.name.as_deref().unwrap())))?;
    }
    Ok(())
}

fn decimal(text: &str, precision: u8, scale: i8) -> Result<i128> {
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else {
        return parse_decimal(text, precision, scale);
    };
    let digits = mantissa.bytes().filter(u8::is_ascii_digit);
    let significant = digits.clone().skip_while(|&byte| byte == b'0');
    let count = significant.clone().count();
    if count == 0 {
        return Ok(0);
    }
    let trailing_zeros = digits.rev().take_while(|&byte| byte == b'0').count();
    let count = count - trailing_zeros;
    let fractional_digits = mantissa
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let invalid = || {
        Error::input(
            "JSON number exceeds decimal precision or has nonzero excess fractional digits",
        )
    };
    let shift = exponent
        .parse::<i64>()
        .ok()
        .and_then(|exponent| {
            exponent
                .checked_add(i64::from(scale) + trailing_zeros as i64 - fractional_digits as i64)
        })
        .and_then(|shift| usize::try_from(shift).ok())
        .ok_or_else(invalid)?;
    if count.saturating_add(shift) > usize::from(precision) {
        return Err(invalid());
    }
    let value = significant
        .take(count)
        .chain(std::iter::repeat_n(b'0', shift))
        .fold(0i128, |value, byte| value * 10 + i128::from(byte - b'0'));
    Ok(if mantissa.starts_with('-') {
        -value
    } else {
        value
    })
}
