use anyhow::{Context, Result, ensure};
use serde::de::DeserializeOwned;
use std::{fs, path::Path};

pub fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let source = fs::read_to_string(path).with_context(|| format!("Reading {}", path.display()))?;
    parse(source.trim_start_matches('\u{feff}').as_bytes().to_vec())
        .with_context(|| format!("Parsing {}", path.display()))
}

// Preserve byte offsets and line breaks for serde's diagnostics. A trailing
// comma is only legal after a value, even across intervening comments.
fn parse<T: DeserializeOwned>(mut bytes: Vec<u8>) -> Result<T> {
    let mut i = 0;
    let mut comma = None;
    let mut after_value = false;
    while i < bytes.len() {
        let c = bytes[i];
        match c {
            b'"' => {
                comma = None;
                after_value = true;
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                while i < bytes.len() && !matches!(bytes[i], b'\r' | b'\n') {
                    bytes[i] = b' ';
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let end = bytes[i + 2..]
                    .windows(2)
                    .position(|s| s == b"*/")
                    .context("Unterminated block comment")?
                    + i
                    + 4;
                for b in &mut bytes[i..end] {
                    if !matches!(*b, b'\r' | b'\n') {
                        *b = b' ';
                    }
                }
                i = end;
                continue;
            }
            b',' => {
                ensure!(after_value, "Unexpected comma");
                comma = Some(i);
                after_value = false;
            }
            b'}' | b']' => {
                if let Some(at) = comma.take() {
                    bytes[at] = b' ';
                }
                after_value = true;
            }
            b' ' | b'\t' | b'\n' | b'\r' => {}
            _ => {
                comma = None;
                after_value = !matches!(c, b'[' | b'{' | b':');
            }
        }
        i += 1;
    }
    Ok(serde_json::from_slice(&bytes)?)
}
