use anyhow::{Context, Result, ensure};
use std::{
    collections::{HashSet, VecDeque},
    fs,
    path::{Path, PathBuf},
};

pub fn modules(worker: Option<&Path>, modules: &[PathBuf], dir: &Path) -> Result<String> {
    let Some(entry) = worker else {
        ensure!(modules.is_empty(), "--module requires --worker");
        fs::write(dir.join("assets.mjs"), include_str!("../assets.mjs"))?;
        return Ok(r#"(name="assets.mjs",esModule=embed "assets.mjs")"#.into());
    };

    let entry = entry
        .canonicalize()
        .with_context(|| format!("Worker {}", entry.display()))?;
    let root = entry.parent().context("Expected a Worker file")?;
    // workerd treats the first module as the entry point. Keep CLI order, then
    // walk dependencies iteratively so cycles don't recurse or emit duplicates.
    let main = entry.strip_prefix(root)?.to_owned();
    let mut pending = VecDeque::from([main.clone()]);
    let mut seen = HashSet::from([main]);
    for path in modules {
        let file = path
            .canonicalize()
            .with_context(|| format!("Module {}", path.display()))?;
        let name = file
            .strip_prefix(root)
            .with_context(|| format!("Module outside Worker directory: {}", path.display()))?;
        ensure!(
            seen.insert(name.to_owned()),
            "Duplicate module: {}",
            name.display()
        );
        pending.push_back(name.to_owned());
    }

    let mut items = Vec::new();
    while let Some(path) = pending.pop_front() {
        let name = path.to_str().context("Invalid module name")?;
        ensure!(
            !name.is_empty()
                && name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._/-".contains(&c)),
            "Invalid module name: {name:?}"
        );
        // Keep the import's logical name for workerd, but only read the
        // canonical target, including when a parent directory is a symlink.
        let file = root
            .join(&path)
            .canonicalize()
            .with_context(|| format!("Module {name}"))?;
        ensure!(
            file.starts_with(root),
            "Module outside Worker directory: {name}"
        );
        ensure!(file.is_file(), "Expected a module file: {name}");
        let kind = match path.extension().and_then(|ext| ext.to_str()) {
            Some("cjs") => "commonJsModule",
            Some("txt" | "text" | "html" | "sql") => "text",
            Some("bin" | "data") => "data",
            Some("json") => "json",
            Some("wasm") => "wasm",
            _ => "esModule",
        };
        let i = items.len();
        ensure!(
            i != 0 || kind == "esModule",
            "--worker must be an ES module: {name}"
        );
        let bytes = fs::read(&file).with_context(|| format!("Reading module {name}"))?;
        for spec in dependencies(name, kind, &bytes)? {
            if let Some(dep) =
                resolve(&path, spec).with_context(|| format!("Import {spec:?} in {name}"))?
                && seen.insert(dep.clone())
            {
                pending.push_back(dep);
            }
        }
        fs::write(dir.join(format!("module{i}")), bytes)?;
        items.push(format!(r#"(name="{name}",{kind}=embed "module{i}")"#));
    }
    Ok(items.join(","))
}

fn dependencies<'a>(name: &str, kind: &str, bytes: &'a [u8]) -> Result<Vec<&'a str>> {
    match kind {
        "data" => {}
        "wasm" => ensure!(
            bytes.starts_with(b"\0asm\x01\0\0\0"),
            "Invalid Wasm module: {name}"
        ),
        "json" => {
            serde_json::from_slice::<serde_json::Value>(bytes)
                .with_context(|| format!("Invalid JSON module: {name}"))?;
        }
        _ => {
            let source = std::str::from_utf8(bytes)
                .with_context(|| format!("Invalid UTF-8 module: {name}"))?;
            if kind != "text" {
                return Ok(imports(source, kind == "commonJsModule"));
            }
        }
    }
    Ok(Vec::new())
}

fn resolve(importer: &Path, spec: &str) -> Result<Option<PathBuf>> {
    ensure!(
        !spec.starts_with('/') && !spec.starts_with("file:"),
        "Absolute module path"
    );
    if !spec.starts_with("./") && !spec.starts_with("../") {
        // Built-ins such as cloudflare:workers are resolved by workerd.
        return Ok(None);
    }
    let mut path = importer.parent().unwrap().to_owned();
    for segment in spec.split(['?', '#']).next().unwrap().split('/') {
        match segment {
            "" | "." => {}
            ".." => ensure!(path.pop(), "Module outside Worker directory"),
            s => path.push(s),
        }
    }
    Ok(Some(path))
}

// Only declaration specifiers and literal CommonJS require() calls are
// dependencies. Computed and dynamic imports can be supplied with --module.
fn imports(source: &str, common_js: bool) -> Vec<&str> {
    let mut tokens = tokens(source).peekable();
    let mut deps = Vec::new();
    let mut prev = "";
    while let Some(token) = tokens.next() {
        let spec = match token {
            "require" if common_js && prev != "." && tokens.next_if_eq(&"(").is_some() => {
                let arg = tokens.next();
                arg.filter(|_| tokens.peek() == Some(&")"))
            }
            "import" | "export" if !common_js && prev != "." => {
                let Some(&next) = tokens.peek() else { break };
                if token == "import" && next.starts_with(['\'', '"']) {
                    tokens.next()
                } else {
                    if token == "import" && !matches!(next, "{" | "*" | "(" | ".") {
                        tokens.next(); // default binding
                        tokens.next_if_eq(&",");
                    }
                    match tokens.peek() {
                        Some(&"{") => {
                            tokens.find(|s| *s == "}");
                        }
                        Some(&"*") => {
                            tokens.next();
                            if tokens.next_if_eq(&"as").is_some() {
                                tokens.next();
                            }
                        }
                        _ => {}
                    }
                    tokens.next_if_eq(&"from").and_then(|_| tokens.next())
                }
            }
            _ => None,
        };
        if let Some(s) = spec
            && s.starts_with(['\'', '"'])
        {
            deps.push(&s[1..s.len() - 1]);
        }
        prev = token;
    }
    deps
}

// Skip comments and treat quoted text and regular expressions as single
// tokens. Template substitutions can contain further templates or JS.
fn tokens(mut src: &str) -> impl Iterator<Item = &str> {
    let mut templates = Vec::new();
    let mut depth = 0usize;
    let mut regex_allowed = true;
    std::iter::from_fn(move || {
        loop {
            src = src.trim_start();
            if src.starts_with("//") || src.starts_with("#!") {
                src = src.split_once(['\n', '\r', '\u{2028}', '\u{2029}'])?.1;
                continue;
            }
            if let Some(comment) = src.strip_prefix("/*") {
                src = comment.split_once("*/")?.1;
                continue;
            }

            let start = src;
            let mut chars = src.chars();
            let mut ch = chars.next()?;
            if ch == '}' && templates.last() == Some(&depth) {
                templates.pop();
                ch = '`';
            }
            match ch {
                '"' | '\'' | '`' => loop {
                    match chars.next()? {
                        '\\' => {
                            chars.next()?;
                        }
                        c if c == ch => break,
                        '$' if ch == '`' && chars.as_str().starts_with('{') => {
                            chars.next();
                            templates.push(depth);
                            break;
                        }
                        _ => {}
                    }
                },
                '/' if regex_allowed => {
                    let mut class = false;
                    loop {
                        match chars.next()? {
                            '\\' => {
                                chars.next()?;
                            }
                            '[' => class = true,
                            ']' => class = false,
                            '/' if !class => break,
                            _ => {}
                        }
                    }
                }
                '{' => depth += 1,
                '}' => depth = depth.saturating_sub(1),
                c if identifier(c) => chars = chars.as_str().trim_start_matches(identifier).chars(),
                _ => {}
            }
            src = chars.as_str();
            let token = &start[..start.len() - src.len()];
            regex_allowed = "({[=,;:!?|&<>~^%*".contains(ch)
                || matches!(
                    token,
                    "return" | "throw" | "case" | "default" | "await" | "yield"
                );
            return Some(token);
        }
    })
}

fn identifier(ch: char) -> bool {
    ch == '_' || ch == '$' || ch.is_alphanumeric()
}
