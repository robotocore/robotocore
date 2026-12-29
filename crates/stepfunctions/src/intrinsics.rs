//! ASL intrinsic functions (`States.Format`, `States.Array`, ...).
//!
//! A `key.$` payload-template value that starts with `States.` is an
//! intrinsic call: a function name and a comma separated argument list. An
//! argument is a single-quoted string literal (`\'`, `\{`, `\}` and `\\`
//! escape), a number, `true`/`false`/`null`, a `$` / `$$` path (resolved
//! against the state input / the Context Object), or a nested intrinsic call.
//! See <https://docs.aws.amazon.com/step-functions/latest/dg/intrinsic-functions.html>.

use base64::Engine;
use serde_json::{json, Value};
use sha2::Digest;

use crate::asl::resolve_json_path;

/// Evaluate one intrinsic expression. Errors are plain messages; the caller
/// raises them as `States.Runtime`.
pub fn evaluate(expr: &str, input: &Value, context: Option<&Value>) -> Result<Value, String> {
    let mut parser = Parser {
        src: expr.as_bytes(),
        text: expr,
        pos: 0,
        input,
        context,
    };
    let value = parser.call()?;
    parser.skip_ws();
    if parser.pos != parser.src.len() {
        return Err(format!("unexpected trailing input in intrinsic '{expr}'"));
    }
    Ok(value)
}

struct Parser<'a> {
    src: &'a [u8],
    text: &'a str,
    pos: usize,
    input: &'a Value,
    context: Option<&'a Value>,
}

impl Parser<'_> {
    fn skip_ws(&mut self) {
        while self
            .src
            .get(self.pos)
            .is_some_and(|b| b.is_ascii_whitespace())
        {
            self.pos += 1;
        }
    }

    fn eat(&mut self, byte: u8) -> bool {
        self.skip_ws();
        if self.src.get(self.pos) == Some(&byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    /// `States.Name(arg, ...)`, evaluated eagerly (arguments first).
    fn call(&mut self) -> Result<Value, String> {
        self.skip_ws();
        let start = self.pos;
        while self
            .src
            .get(self.pos)
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'.')
        {
            self.pos += 1;
        }
        let name = &self.text[start..self.pos];
        if !name.starts_with("States.") {
            return Err(format!("'{name}' is not an intrinsic function"));
        }
        if !self.eat(b'(') {
            return Err(format!("expected '(' after {name}"));
        }
        let mut args = Vec::new();
        if !self.eat(b')') {
            loop {
                args.push(self.argument()?);
                if self.eat(b')') {
                    break;
                }
                if !self.eat(b',') {
                    return Err(format!("expected ',' or ')' in call to {name}"));
                }
            }
        }
        apply(name, &args)
    }

    fn argument(&mut self) -> Result<Value, String> {
        self.skip_ws();
        match self.src.get(self.pos) {
            Some(b'\'') => self.string_literal(),
            Some(b'$') => {
                let start = self.pos;
                // A path runs to the next argument separator; brackets may
                // hold commas (`$.a[0,1]`) only inside `[...]`.
                let mut depth = 0usize;
                while let Some(b) = self.src.get(self.pos) {
                    match b {
                        b'[' => depth += 1,
                        b']' => depth = depth.saturating_sub(1),
                        b',' | b')' if depth == 0 => break,
                        _ => {}
                    }
                    self.pos += 1;
                }
                let path = self.text[start..self.pos].trim();
                match path.strip_prefix("$$") {
                    Some(rest) => {
                        let ctx = self.context.unwrap_or(&Value::Null);
                        Ok(resolve_json_path(&format!("${rest}"), ctx).unwrap_or(Value::Null))
                    }
                    None => Ok(resolve_json_path(path, self.input).unwrap_or(Value::Null)),
                }
            }
            Some(b'S') => self.call(),
            Some(_) => {
                let start = self.pos;
                while self
                    .src
                    .get(self.pos)
                    .is_some_and(|b| !matches!(b, b',' | b')') && !b.is_ascii_whitespace())
                {
                    self.pos += 1;
                }
                let word = &self.text[start..self.pos];
                match word {
                    "true" => Ok(json!(true)),
                    "false" => Ok(json!(false)),
                    "null" => Ok(Value::Null),
                    _ => serde_json::from_str::<Value>(word)
                        .ok()
                        .filter(Value::is_number)
                        .ok_or_else(|| format!("invalid intrinsic argument '{word}'")),
                }
            }
            None => Err("unexpected end of intrinsic".to_string()),
        }
    }

    fn string_literal(&mut self) -> Result<Value, String> {
        self.pos += 1; // opening quote
        let mut out = String::new();
        let mut chars = self.text[self.pos..].char_indices();
        while let Some((i, c)) = chars.next() {
            match c {
                '\'' => {
                    self.pos += i + 1;
                    return Ok(Value::String(out));
                }
                '\\' => match chars.next() {
                    Some((_, e @ ('\'' | '{' | '}' | '\\'))) => out.push(e),
                    Some((_, e)) => {
                        out.push('\\');
                        out.push(e);
                    }
                    None => break,
                },
                c => out.push(c),
            }
        }
        Err("unterminated string literal in intrinsic".to_string())
    }
}

fn want_str<'v>(name: &str, v: &'v Value) -> Result<&'v str, String> {
    v.as_str()
        .ok_or_else(|| format!("{name}: expected a string argument, got {v}"))
}

fn want_int(name: &str, v: &Value) -> Result<i64, String> {
    v.as_i64()
        .or_else(|| v.as_f64().filter(|f| f.fract() == 0.0).map(|f| f as i64))
        .ok_or_else(|| format!("{name}: expected an integer argument, got {v}"))
}

fn want_array<'v>(name: &str, v: &'v Value) -> Result<&'v Vec<Value>, String> {
    v.as_array()
        .ok_or_else(|| format!("{name}: expected an array argument, got {v}"))
}

fn arity(name: &str, args: &[Value], n: usize) -> Result<(), String> {
    if args.len() == n {
        Ok(())
    } else {
        Err(format!(
            "{name}: expected {n} argument(s), got {}",
            args.len()
        ))
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn apply(name: &str, args: &[Value]) -> Result<Value, String> {
    match name {
        "States.Format" => {
            let template = want_str(name, args.first().ok_or("States.Format: missing template")?)?;
            let mut rest = args[1..].iter();
            let mut out = String::new();
            let mut chars = template.chars().peekable();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => match chars.next() {
                        Some(e) => out.push(e),
                        None => out.push('\\'),
                    },
                    '{' if chars.peek() == Some(&'}') => {
                        chars.next();
                        match rest.next() {
                            Some(Value::String(s)) => out.push_str(s),
                            Some(v) => out.push_str(&v.to_string()),
                            None => return Err("States.Format: fewer arguments than {}".into()),
                        }
                    }
                    c => out.push(c),
                }
            }
            Ok(Value::String(out))
        }
        "States.StringToJson" => {
            arity(name, args, 1)?;
            serde_json::from_str(want_str(name, &args[0])?)
                .map_err(|e| format!("States.StringToJson: invalid JSON: {e}"))
        }
        "States.JsonToString" => {
            arity(name, args, 1)?;
            Ok(Value::String(args[0].to_string()))
        }
        "States.Array" => Ok(Value::Array(args.to_vec())),
        "States.ArrayPartition" => {
            arity(name, args, 2)?;
            let items = want_array(name, &args[0])?;
            let size = want_int(name, &args[1])?;
            if size < 1 {
                return Err("States.ArrayPartition: chunk size must be positive".into());
            }
            Ok(Value::Array(
                items.chunks(size as usize).map(|c| json!(c)).collect(),
            ))
        }
        "States.ArrayContains" => {
            arity(name, args, 2)?;
            Ok(json!(want_array(name, &args[0])?.contains(&args[1])))
        }
        "States.ArrayRange" => {
            arity(name, args, 3)?;
            let (first, last, step) = (
                want_int(name, &args[0])?,
                want_int(name, &args[1])?,
                want_int(name, &args[2])?,
            );
            if step == 0 {
                return Err("States.ArrayRange: step must not be zero".into());
            }
            let mut out = Vec::new();
            let mut n = first;
            while (step > 0 && n <= last) || (step < 0 && n >= last) {
                if out.len() >= 1000 {
                    return Err("States.ArrayRange: more than 1000 elements".into());
                }
                out.push(json!(n));
                n += step;
            }
            Ok(Value::Array(out))
        }
        "States.ArrayGetItem" => {
            arity(name, args, 2)?;
            let items = want_array(name, &args[0])?;
            let idx = want_int(name, &args[1])?;
            usize::try_from(idx)
                .ok()
                .and_then(|i| items.get(i))
                .cloned()
                .ok_or_else(|| format!("States.ArrayGetItem: index {idx} out of range"))
        }
        "States.ArrayLength" => {
            arity(name, args, 1)?;
            Ok(json!(want_array(name, &args[0])?.len()))
        }
        "States.ArrayUnique" => {
            arity(name, args, 1)?;
            let mut out: Vec<Value> = Vec::new();
            for v in want_array(name, &args[0])? {
                if !out.contains(v) {
                    out.push(v.clone());
                }
            }
            Ok(Value::Array(out))
        }
        "States.Base64Encode" => {
            arity(name, args, 1)?;
            let s = want_str(name, &args[0])?;
            Ok(json!(base64::engine::general_purpose::STANDARD.encode(s)))
        }
        "States.Base64Decode" => {
            arity(name, args, 1)?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(want_str(name, &args[0])?)
                .map_err(|e| format!("States.Base64Decode: invalid base64: {e}"))?;
            String::from_utf8(bytes)
                .map(Value::String)
                .map_err(|_| "States.Base64Decode: decoded bytes are not UTF-8".to_string())
        }
        "States.Hash" => {
            arity(name, args, 2)?;
            let data = match &args[0] {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            let digest = match want_str(name, &args[1])? {
                "MD5" => hex(&md5::compute(data.as_bytes()).0),
                "SHA-1" => hex(&sha1::Sha1::digest(data.as_bytes())),
                "SHA-256" => hex(&sha2::Sha256::digest(data.as_bytes())),
                "SHA-384" => hex(&sha2::Sha384::digest(data.as_bytes())),
                "SHA-512" => hex(&sha2::Sha512::digest(data.as_bytes())),
                other => return Err(format!("States.Hash: unsupported algorithm '{other}'")),
            };
            Ok(Value::String(digest))
        }
        "States.JsonMerge" => {
            if args.len() != 3 {
                return Err("States.JsonMerge: expected 3 arguments".into());
            }
            if args[2] != json!(false) {
                return Err("States.JsonMerge: deep merge is not supported".into());
            }
            match (&args[0], &args[1]) {
                (Value::Object(a), Value::Object(b)) => {
                    let mut merged = a.clone();
                    for (k, v) in b {
                        merged.insert(k.clone(), v.clone());
                    }
                    Ok(Value::Object(merged))
                }
                _ => Err("States.JsonMerge: both arguments must be objects".into()),
            }
        }
        "States.MathRandom" => {
            if args.len() < 2 || args.len() > 3 {
                return Err("States.MathRandom: expected 2 or 3 arguments".into());
            }
            let (start, end) = (want_int(name, &args[0])?, want_int(name, &args[1])?);
            if start >= end {
                return Err("States.MathRandom: start must be below end".into());
            }
            let entropy =
                u64::from_le_bytes(uuid::Uuid::new_v4().as_bytes()[..8].try_into().unwrap());
            let span = (end - start) as u64;
            Ok(json!(start + (entropy % span) as i64))
        }
        "States.MathAdd" => {
            arity(name, args, 2)?;
            let (a, b) = (want_int(name, &args[0])?, want_int(name, &args[1])?);
            a.checked_add(b)
                .map(|n| json!(n))
                .ok_or_else(|| "States.MathAdd: integer overflow".to_string())
        }
        "States.StringSplit" => {
            arity(name, args, 2)?;
            let (s, delims) = (want_str(name, &args[0])?, want_str(name, &args[1])?);
            Ok(Value::Array(
                s.split(|c| delims.contains(c))
                    .filter(|p| !p.is_empty())
                    .map(|p| json!(p))
                    .collect(),
            ))
        }
        "States.UUID" => {
            arity(name, args, 0)?;
            Ok(json!(uuid::Uuid::new_v4().to_string()))
        }
        other => Err(format!("unknown intrinsic function '{other}'")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(expr: &str, input: Value) -> Value {
        evaluate(expr, &input, Some(&json!({"Execution": {"Name": "run-1"}}))).unwrap()
    }

    #[test]
    fn format_substitutes_strings_raw_and_values_as_json() {
        let out = ev(
            "States.Format('{} has {} items, ok={}', $.who, $.items, true)",
            json!({"who": "bob", "items": [1, 2]}),
        );
        assert_eq!(out, json!("bob has [1,2] items, ok=true"));
    }

    #[test]
    fn format_unescapes_literals_and_reads_context_paths() {
        let out = ev(
            "States.Format('it\\'s {} \\{x\\}', $$.Execution.Name)",
            json!({}),
        );
        assert_eq!(out, json!("it's run-1 {x}"));
    }

    #[test]
    fn nested_calls_compose() {
        let out = ev(
            "States.ArrayGetItem(States.StringSplit($.csv, ','), States.MathAdd(1, 1))",
            json!({"csv": "a,b,c"}),
        );
        assert_eq!(out, json!("c"));
    }

    #[test]
    fn json_round_trip_and_array_helpers() {
        assert_eq!(
            ev("States.JsonToString($.o)", json!({"o": {"a": 1}})),
            json!("{\"a\":1}")
        );
        assert_eq!(
            ev("States.StringToJson('{\"a\": [1]}')", json!({})),
            json!({"a": [1]})
        );
        assert_eq!(
            ev("States.Array(1, 'x', null)", json!({})),
            json!([1, "x", null])
        );
        assert_eq!(
            ev("States.ArrayPartition($.v, 2)", json!({"v": [1, 2, 3]})),
            json!([[1, 2], [3]])
        );
        assert_eq!(
            ev("States.ArrayRange(1, 9, 4)", json!({})),
            json!([1, 5, 9])
        );
        assert_eq!(
            ev("States.ArrayLength($.v)", json!({"v": [1, 2, 3]})),
            json!(3)
        );
        assert_eq!(
            ev("States.ArrayUnique($.v)", json!({"v": [1, 2, 1, 3, 2]})),
            json!([1, 2, 3])
        );
        assert_eq!(
            ev("States.ArrayContains($.v, 2)", json!({"v": [1, 2]})),
            json!(true)
        );
    }

    #[test]
    fn hash_encode_and_merge() {
        assert_eq!(
            ev("States.Hash('abc', 'MD5')", json!({})),
            json!("900150983cd24fb0d6963f7d28e17f72")
        );
        assert_eq!(
            ev("States.Hash('abc', 'SHA-1')", json!({})),
            json!("a9993e364706816aba3e25717850c26c9cd0d89d")
        );
        assert_eq!(
            ev(
                "States.Base64Decode(States.Base64Encode('hi there'))",
                json!({})
            ),
            json!("hi there")
        );
        assert_eq!(
            ev(
                "States.JsonMerge($.a, $.b, false)",
                json!({"a": {"x": 1, "y": 1}, "b": {"y": 2}})
            ),
            json!({"x": 1, "y": 2})
        );
    }

    #[test]
    fn math_and_uuid() {
        let n = ev("States.MathRandom(5, 7)", json!({}));
        assert!(n == json!(5) || n == json!(6), "got {n}");
        assert_eq!(
            ev("States.UUID()", json!({})).as_str().map(str::len),
            Some(36)
        );
    }

    #[test]
    fn bad_calls_are_errors() {
        for expr in [
            "States.Nope()",
            "States.ArrayGetItem($.v, 9)",
            "States.Format('{}')",
            "States.Format('x'",
            "States.MathAdd('a', 1)",
        ] {
            assert!(evaluate(expr, &json!({"v": [1]}), None).is_err(), "{expr}");
        }
    }
}
