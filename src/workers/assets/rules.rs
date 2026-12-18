//! Version-scoped Wrangler _headers and _redirects configuration.
use super::*;
use axum::http::{HeaderName, HeaderValue, uri::Authority};
use regex::{Captures, Regex};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};

static TOKEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\*|:[A-Za-z][A-Za-z0-9_]*").unwrap());

fn pattern(source: &str, host: bool) -> Option<Regex> {
    if source.contains(['?', '#', '\\']) || source.chars().any(char::is_whitespace) {
        return None;
    }
    let host_end = if host {
        let domain = source.strip_prefix("https://")?.split('/').next()?;
        if domain.is_empty() || domain.contains('@') || TOKEN.replace_all(domain, "").contains(':')
        {
            return None;
        }
        "https://".len() + domain.len()
    } else {
        source.strip_prefix('/')?;
        0
    };
    let mut expr = String::from("^");
    let mut pos = 0;
    for token in TOKEN.find_iter(source) {
        expr.push_str(&regex::escape(&source[pos..token.start()]));
        if token.as_str() == "*" {
            expr.push_str("(?P<splat>.*)");
        } else {
            let value = if token.start() < host_end {
                "[^./]+"
            } else {
                "[^/]+"
            };
            expr.push_str(&format!("(?P<{}>{value})", &token.as_str()[1..]));
        }
        pos = token.end();
    }
    expr.push_str(&regex::escape(&source[pos..]));
    expr.push('$');
    // Duplicate placeholders, including multiple splats, are invalid.
    Regex::new(&expr).ok()
}

fn substitute(template: &str, captures: &Captures<'_>) -> String {
    // Replace each token once so a captured value cannot inject placeholders.
    TOKEN
        .replace_all(template, |token: &Captures<'_>| {
            let key = &token[0];
            key.strip_prefix(':')
                .and_then(|k| captures.name(k))
                .map_or(key, |v| v.as_str())
                .to_owned()
        })
        .into_owned()
}

struct HeaderRule {
    pattern: Regex,
    host: bool,
    changes: Vec<(HeaderName, Option<String>)>,
}

struct Redirect {
    status: u16,
    to: String,
}

#[derive(Default)]
pub(super) struct Rules {
    headers: Vec<HeaderRule>,
    exact: BTreeMap<String, Redirect>,
    dynamic: Vec<(Regex, Redirect)>,
}

// Keep the compiled patterns across requests. Key by the actual rule text,
// since multiple versions may legitimately share the same manifest token.
struct Cached {
    headers: String,
    redirects: String,
    html: bool,
    rules: Arc<Rules>,
}
static CACHE: Mutex<VecDeque<Cached>> = Mutex::new(VecDeque::new());

impl Rules {
    pub(super) fn load(options: &Value) -> Arc<Self> {
        let headers = options["_headers"].as_str().unwrap_or("");
        let redirects = options["_redirects"].as_str().unwrap_or("");
        let html = options["html_handling"] != "none";
        if headers.is_empty() && redirects.is_empty() {
            static EMPTY: LazyLock<Arc<Rules>> = LazyLock::new(Arc::default);
            return EMPTY.clone();
        }
        let mut cache = CACHE.lock().unwrap();
        if let Some(entry) = cache
            .iter()
            .find(|e| e.headers == headers && e.redirects == redirects && e.html == html)
        {
            return entry.rules.clone();
        }
        let mut rules = Self::default();
        rules.parse_headers(headers);
        rules.parse_redirects(redirects, html);
        let rules = Arc::new(rules);
        if cache.len() == 4 {
            cache.pop_front();
        }
        cache.push_back(Cached {
            headers: headers.into(),
            redirects: redirects.into(),
            html,
            rules: rules.clone(),
        });
        rules
    }

    fn parse_headers(&mut self, text: &str) {
        let mut current = None;
        for raw in text.lines() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if line.starts_with('/')
                || line.split_once("://").is_some_and(|(scheme, _)| {
                    !scheme.contains(':') && !scheme.contains(char::is_whitespace)
                })
            {
                current = None;
                if self.headers.len() == 100 {
                    break;
                }
                let host = line.starts_with("https://");
                if raw.chars().count() <= 2000
                    && let Some(pattern) = pattern(line, host)
                {
                    self.headers.push(HeaderRule {
                        pattern,
                        host,
                        changes: vec![],
                    });
                    current = self.headers.last_mut();
                }
                continue;
            }
            let Some(rule) = &mut current else { continue };
            if raw.chars().count() > 2000 {
                continue;
            }
            let (name, value) = if let Some(name) = line.strip_prefix("! ") {
                (name, None)
            } else if let Some((name, value)) = line.split_once(':') {
                let value = value.trim();
                if value.is_empty() || HeaderValue::from_str(value).is_err() {
                    continue;
                }
                (name, Some(value.to_owned()))
            } else {
                continue;
            };
            let Ok(name) = HeaderName::from_bytes(name.trim().as_bytes()) else {
                continue;
            };
            // Leave framing and connection management to the HTTP server.
            if !matches!(
                name.as_str(),
                "content-length" | "transfer-encoding" | "connection" | "upgrade" | "trailer"
            ) {
                rule.changes.push((name, value));
            }
        }
    }

    fn parse_redirects(&mut self, text: &str, html: bool) {
        for line in text.lines() {
            if line.chars().count() > 1000 {
                continue;
            }
            let mut fields = line.split_whitespace().take_while(|s| !s.starts_with('#'));
            let (Some(from), Some(to)) = (fields.next(), fields.next()) else {
                continue;
            };
            let Ok(status) = fields.next().unwrap_or("302").parse::<u16>() else {
                continue;
            };
            if fields.next().is_some()
                || !matches!(status, 200 | 301 | 302 | 303 | 307 | 308)
                || !from.starts_with('/')
                || from.contains(['?', '#', '\\'])
                || to.contains('\\')
                || to.starts_with("//")
            {
                continue;
            }
            if to.starts_with('/') {
                if (from.ends_with("/*") || (html && from.ends_with('/')))
                    && (to.ends_with("/index") || to.ends_with("/index.html"))
                {
                    continue;
                }
            } else if status == 200 || !(to.starts_with("https://") || to.starts_with("http://")) {
                continue;
            }
            let rule = Redirect {
                status,
                to: to.into(),
            };
            // After the first wildcard/placeholder every subsequent rule
            // participates in ordered matching, even a literal path.
            if self.dynamic.is_empty() && !TOKEN.is_match(from) {
                if self.exact.len() < 2000 {
                    self.exact.entry(from.into()).or_insert(rule);
                }
            } else if self.dynamic.len() == 100 {
                break;
            } else if let Some(re) = pattern(from, false) {
                self.dynamic.push((re, rule));
            }
        }
    }

    pub(super) fn redirect(&self, uri: &Uri) -> Option<(u16, String)> {
        let (status, to) = if let Some(rule) = self.exact.get(uri.path()) {
            (rule.status, rule.to.clone())
        } else {
            self.dynamic.iter().find_map(|(re, rule)| {
                let captures = re.captures(uri.path())?;
                Some((rule.status, substitute(&rule.to, &captures)))
            })?
        };
        let local = to.starts_with('/');
        // Normalize paths and escape non-ASCII text. Never interpret a path
        // made from substituted captures as a scheme-relative authority.
        let mut url = if local {
            url::Url::parse(&format!("https://assets.invalid{to}")).ok()?
        } else {
            url::Url::parse(&to).ok()?
        };
        if !matches!(url.scheme(), "http" | "https") {
            return None;
        }
        if url.query().is_none_or(str::is_empty) {
            url.set_query(uri.query());
        }
        let target = if local {
            let path = url[url::Position::BeforePath..].trim_start_matches('/');
            format!("/{path}")
        } else {
            url.into()
        };
        Some((status, target))
    }

    pub(super) fn apply(&self, uri: &Uri, headers: &HeaderMap, response: &mut Response) {
        if self.headers.is_empty() {
            return;
        }
        let absolute = headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<Authority>().ok())
            .map(|authority| {
                format!(
                    "https://{}{}",
                    authority.host().to_ascii_lowercase(),
                    uri.path()
                )
            });
        let mut set = HashMap::<&HeaderName, String>::new();
        let out = response.headers_mut();
        for rule in &self.headers {
            let subject = if rule.host {
                absolute.as_deref().unwrap_or("")
            } else {
                uri.path()
            };
            let Some(captures) = rule.pattern.captures(subject) else {
                continue;
            };
            for (name, template) in &rule.changes {
                let Some(template) = template else {
                    out.remove(name);
                    set.remove(name);
                    continue;
                };
                let value = set.entry(name).or_default();
                if !value.is_empty() {
                    value.push_str(", ");
                }
                value.push_str(&substitute(template, &captures));
            }
        }
        for (name, value) in set {
            if let Ok(value) = HeaderValue::from_str(&value) {
                let _ = out.try_insert(name.clone(), value);
            }
        }
    }
}
