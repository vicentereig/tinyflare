use anyhow::{Context, Result, ensure};
use reqwest::{
    Method, StatusCode,
    blocking::{Client, RequestBuilder, Response},
    redirect::Policy,
};
use serde_json::Value;
use std::{io::Write, time::Duration};

pub struct Api {
    client: Client,
    pub origin: String,
}

const LOCAL: &str = "tinyflare-local";

impl Api {
    pub fn new(origin: &str) -> Result<Self> {
        let origin = origin.trim_end_matches('/');
        let port = origin
            .strip_prefix("http://127.0.0.1:")
            .and_then(|s| s.parse::<u16>().ok());
        ensure!(
            port.is_some_and(|p| p != 0 && format!("http://127.0.0.1:{p}") == origin),
            "Use the printed Tinyflare origin http://127.0.0.1:PORT"
        );
        Ok(Self {
            client: Client::builder()
                .no_proxy()
                .redirect(Policy::none())
                .timeout(Duration::from_secs(60))
                .build()?,
            origin: origin.into(),
        })
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client.request(
            method,
            format!("{}/client/v4/accounts/local/{path}", self.origin),
        )
    }

    fn result(response: Response) -> Result<Value> {
        let status = response.status();
        let path = response.url().path().to_owned();
        let mut envelope: Value = response
            .json()
            .with_context(|| format!("{path} returned {status} without a JSON envelope"))?;
        ensure!(
            status.is_success() && envelope["success"] == true,
            "{path} returned {status}: {}",
            envelope["errors"][0]["message"]
                .as_str()
                .unwrap_or("request failed")
        );
        Ok(envelope["result"].take())
    }

    pub fn get(&self, path: &str) -> Result<Value> {
        Self::result(self.request(Method::GET, path).bearer_auth(LOCAL).send()?)
    }

    pub fn json(&self, method: Method, path: &str, body: &Value) -> Result<Value> {
        Self::result(
            self.request(method, path)
                .bearer_auth(LOCAL)
                .json(body)
                .send()?,
        )
    }

    pub fn multipart(
        &self,
        method: Method,
        path: &str,
        mut form: Form,
        token: Option<&str>,
    ) -> Result<Value> {
        write!(form.body, "--{}--\r\n", form.boundary)?;
        Self::result(
            self.request(method, path)
                .bearer_auth(token.unwrap_or(LOCAL))
                .header(
                    "Content-Type",
                    format!("multipart/form-data; boundary={}", form.boundary),
                )
                .body(form.body)
                .send()?,
        )
    }

    pub fn active_version(&self, name: &str) -> Result<Option<Value>> {
        let script = format!("workers/scripts/{name}");
        let response = self
            .request(Method::GET, &format!("{script}/deployments?per_page=1"))
            .bearer_auth(LOCAL)
            .send()?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let result = Self::result(response)?;
        let deployments = result["deployments"]
            .as_array()
            .context("Expected deployments")?;
        let Some(deployment) = deployments.first() else {
            return Ok(None);
        };
        let versions = deployment["versions"]
            .as_array()
            .context("Expected deployed versions")?;
        ensure!(
            versions.len() == 1,
            "Refusing to overwrite a traffic split for {script}"
        );
        let id = versions[0]["version_id"]
            .as_str()
            .context("Expected version_id")?;
        Ok(Some(self.get(&format!(
            "workers/workers/{name}/versions/{id}?include=modules,asset_manifest"
        ))?))
    }
}

// reqwest's multipart feature is not in the locked build. Names are restricted
// to safe ASCII before interpolation. Module bodies can contain arbitrary bytes.
pub struct Form {
    boundary: String,
    body: Vec<u8>,
}

impl Form {
    pub fn new() -> Self {
        Self {
            boundary: uuid::Uuid::new_v4().simple().to_string(),
            body: vec![],
        }
    }

    pub fn add(&mut self, name: &str, mime: &str, data: &[u8]) -> Result<()> {
        ensure!(
            name.bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._/-$".contains(&c)),
            "Invalid upload part name"
        );
        write!(
            self.body,
            "--{}\r\nContent-Disposition: form-data; name=\"{name}\"",
            self.boundary
        )?;
        if name != "metadata" {
            write!(self.body, "; filename=\"{name}\"")?;
        }
        write!(self.body, "\r\nContent-Type: {mime}\r\n\r\n")?;
        self.body.extend_from_slice(data);
        self.body.extend_from_slice(b"\r\n");
        Ok(())
    }
}
