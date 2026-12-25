use crate::bson::Value;
use base64::prelude::*;
use std::fmt::Write;
use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

pub fn to_json(value: &Value) -> String {
    fn inner(value: &Value, buf: &mut String) {
        match value {
            Value::Null => buf.push_str("null"),

            Value::Array(v) => {
                buf.push('[');
                let mut first = true;
                for x in v.as_slice() {
                    if !first {
                        buf.push(',');
                    }
                    inner(x, buf);
                    first = false;
                }
                buf.push(']')
            }

            Value::Document(v) => {
                buf.push('{');
                let mut first = true;
                for (k, v) in v.iter() {
                    if !first {
                        buf.push(',');
                    }
                    // C# LiteDB does not escape keys
                    buf.push('"');
                    buf.push_str(k);
                    buf.push_str("\":");
                    inner(v, buf);
                    first = false;
                }
                buf.push('}')
            }

            &Value::Boolean(v) => buf.push_str(if v { "true" } else { "false" }),

            Value::String(v) => write_string(v, buf),

            Value::Int32(v) => write!(buf, "{}", v).unwrap(),

            &Value::Double(v) => {
                if v.is_finite() {
                    write_double(v, buf);
                } else {
                    buf.push_str("null");
                }
            }

            Value::Binary(v) => write!(
                buf,
                r##"{{"$binary":"{}"}}"##,
                BASE64_STANDARD.encode(v.bytes())
            )
            .unwrap(),
            Value::ObjectId(v) => {
                write!(buf, r##"{{"$oid":"{}"}}"##, hex::encode(v.as_bytes())).unwrap()
            }
            Value::Guid(v) => {
                let b = v.as_bytes();
                write!(
                    buf,
                    r##"{{"$guid":"{}-{}-{}-{}-{}"}}"##,
                    hex::encode([b[3], b[2], b[1], b[0]]),
                    hex::encode([b[5], b[4]]),
                    hex::encode([b[7], b[6]]),
                    hex::encode(&b[8..10]),
                    hex::encode(&b[10..]),
                )
                .unwrap()
            }
            Value::DateTime(v) => write!(buf, r##"{{"$date":"{:?}Z"}}"##, v).unwrap(),
            Value::Int64(v) => write!(buf, r##"{{"$numberLong":"{}"}}"##, v).unwrap(),
            Value::Decimal(v) => write!(buf, r##"{{"$numberDecimal":"{}"}}"##, v).unwrap(),

            Value::MinValue => buf.push_str(r#"{"$minValue":"1"}"#),
            Value::MaxValue => buf.push_str(r#"{"$maxValue":"1"}"#),
        }
    }

    fn write_string(v: &str, buf: &mut String) {
        buf.push('"');
        for c in v.chars() {
            match c {
                '"' => buf.push_str("\\\""),
                '\\' => buf.push_str("\\\\"),
                '\u{8}' => buf.push_str("\\b"),
                '\u{c}' => buf.push_str("\\f"),
                '\n' => buf.push_str("\\n"),
                '\r' => buf.push_str("\\r"),
                '\t' => buf.push_str("\\t"),
                // C# LiteDB escapes each UTF-16 code unit, so characters out of the BMP are
                // escaped as surrogate pairs
                c if c <= '\u{ffff}' && written_as_is(c) => buf.push(c),
                c => {
                    for unit in c.encode_utf16(&mut [0; 2]) {
                        write!(buf, "\\u{unit:04x}").unwrap();
                    }
                }
            }
        }
        buf.push('"');
    }

    fn written_as_is(c: char) -> bool {
        use GeneralCategory::*;
        matches!(
            c.general_category(),
            UppercaseLetter
                | LowercaseLetter
                | TitlecaseLetter
                | OtherLetter
                | DecimalNumber
                | LetterNumber
                | OtherNumber
                | ConnectorPunctuation
                | DashPunctuation
                | OpenPunctuation
                | ClosePunctuation
                | InitialPunctuation
                | FinalPunctuation
                | OtherPunctuation
                | MathSymbol
                | CurrencySymbol
                | ModifierSymbol
                | OtherSymbol
                | SpaceSeparator
        )
    }

    let mut builder = String::new();
    inner(value, &mut builder);
    builder
}

// C# LiteDB writes doubles with "0.0########", and .NET rounds doubles to 15 significant digits
// before applying custom formats
fn write_double(v: f64, buf: &mut String) {
    if v.is_sign_negative() {
        buf.push('-');
    }
    let scientific = format!("{:.14e}", v.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let mut digits: Vec<u8> = mantissa
        .bytes()
        .filter(|&b| b != b'.')
        .map(|b| b - b'0')
        .collect();
    // the value is 0.<digits> * 10^point
    let mut point = exponent.parse::<i32>().unwrap() + 1;

    let kept = point + 9;
    if kept < 0 {
        digits.clear();
    } else if (kept as usize) < digits.len() {
        let round_up = digits[kept as usize] >= 5;
        digits.truncate(kept as usize);
        if round_up {
            match digits.iter().rposition(|&d| d != 9) {
                Some(i) => {
                    digits[i] += 1;
                    digits.truncate(i + 1);
                }
                None => {
                    digits = vec![1];
                    point += 1;
                }
            }
        }
    }

    let digit_at = |i: i32| match usize::try_from(i) {
        Ok(i) => digits.get(i).copied().unwrap_or(0),
        Err(_) => 0,
    };

    if point <= 0 {
        buf.push('0');
    } else {
        buf.extend((0..point).map(|i| (b'0' + digit_at(i)) as char));
    }
    buf.push('.');
    let fraction_end = (digits.len() as i32).max(point + 1);
    let fraction = (point..fraction_end).map(|i| (b'0' + digit_at(i)) as char);
    let fraction = fraction.collect::<String>();
    let fraction = fraction.trim_end_matches('0');
    buf.push_str(if fraction.is_empty() { "0" } else { fraction });
}

#[test]
fn same_as_csharp() {
    // expected values are from LiteDB.JsonSerializer.Serialize
    let double = |v: f64| to_json(&Value::Double(v));
    assert_eq!(double(0.0), "0.0");
    assert_eq!(double(-0.0), "-0.0");
    assert_eq!(double(-1e-10), "-0.0");
    assert_eq!(double(3.0), "3.0");
    assert_eq!(double(0.1 + 0.2), "0.3");
    assert_eq!(double(1.0 / 3.0), "0.333333333");
    assert_eq!(double(0.0000000025), "0.000000003");
    assert_eq!(double(0.9999999995), "1.0");
    assert_eq!(double(123456789.12345679), "123456789.123457");
    assert_eq!(double(123456789012345678.0), "123456789012346000.0");
    assert_eq!(double(f64::NAN), "null");

    assert_eq!(
        to_json(&Value::String(
            "a\"b\\c\n\r\t\u{8}\u{c}/\u{1}\u{7f}\u{e9}あ😀".into()
        )),
        r#""a\"b\\c\n\r\t\b\f/\u0001\u007féあ\ud83d\ude00""#
    );

    let mut guid = hex::decode("0123456789abcdef0123456789abcdef").unwrap();
    guid[0..4].reverse();
    guid[4..6].reverse();
    guid[6..8].reverse();
    let mut doc = crate::bson::Document::new();
    doc.insert("k\"ey", Value::Int32(1));
    doc.insert(
        "oid",
        Value::ObjectId(crate::bson::ObjectId::from_bytes(
            hex::decode("0123456789abcdef01234567")
                .unwrap()
                .try_into()
                .unwrap(),
        )),
    );
    doc.insert(
        "guid",
        Value::Guid(crate::bson::Guid::from_bytes(guid.try_into().unwrap())),
    );
    doc.insert(
        "dec",
        Value::Decimal(
            crate::bson::Decimal128::from_bytes([
                1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0x80,
            ])
            .unwrap(),
        ),
    );
    doc.insert(
        "arr",
        Value::Array(vec![Value::Int32(1), Value::Document(Default::default())].into()),
    );
    assert_eq!(
        to_json(&Value::Document(doc)),
        r#"{"k"ey":1,"oid":{"$oid":"0123456789abcdef01234567"},"guid":{"$guid":"01234567-89ab-cdef-0123-456789abcdef"},"dec":{"$numberDecimal":"-0.0001"},"arr":[1,{}]}"#
    );
}
