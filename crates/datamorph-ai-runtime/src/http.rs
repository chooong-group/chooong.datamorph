//! Shared HTTP transport for Rust provider adapters.

use std::time::{Duration, Instant};
use std::{fmt, net::IpAddr};

use datamorph_ai_contract::{ErrorCode, Limits};
use futures_util::stream;
use reqwest::header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap};
use reqwest::{Client, ClientBuilder, Url};

use crate::response_stream::read_bounded_body;

/// A failed exchange, with no request URL, headers or response body in diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpError {
    Exchange(ErrorCode),
    /// The provider returned a non-success status. Its adapter decides what it means.
    Status(u16),
}

impl fmt::Display for HttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exchange(code) => code.fmt(formatter),
            Self::Status(status) => write!(formatter, "AI endpoint returned HTTP {status}"),
        }
    }
}

impl std::error::Error for HttpError {}

/// A JSON endpoint selected by trusted host configuration. Clones share a connection pool.
#[derive(Clone)]
pub struct HttpTransport {
    client: Client,
    endpoint: Url,
}

impl HttpTransport {
    /// Bind an HTTPS endpoint or a plaintext endpoint at a literal loopback address.
    ///
    /// Trusted configuration must authorize the endpoint and manage its DNS and egress policy.
    /// Never construct the transport from record data or model output.
    pub fn new(endpoint: &str) -> Result<Self, ErrorCode> {
        Self::from_url(Self::validated_url(endpoint)?)
    }

    pub(crate) fn at_origin(
        origin: &str,
        path: &str,
        require_tls: bool,
    ) -> Result<Self, ErrorCode> {
        let mut endpoint = Self::validated_url(origin)?;
        if endpoint.path() != "/" || (require_tls && endpoint.scheme() != "https") {
            return Err(ErrorCode::SecurityViolation);
        }
        endpoint.set_path(path);
        Self::from_url(endpoint)
    }

    fn validated_url(endpoint: &str) -> Result<Url, ErrorCode> {
        let endpoint = Url::parse(endpoint).map_err(|_| ErrorCode::SecurityViolation)?;
        let loopback = endpoint
            .host_str()
            .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok())
            .is_some_and(|address| address.is_loopback());
        if (endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && loopback))
            || !endpoint.has_host()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(endpoint)
    }

    fn from_url(endpoint: Url) -> Result<Self, ErrorCode> {
        let client = Self::client_builder()
            .build()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        Ok(Self { client, endpoint })
    }

    fn client_builder() -> ClientBuilder {
        Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .pool_idle_timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(8)
    }

    #[cfg(test)]
    pub(crate) fn set_test_tls(
        &mut self,
        peer: std::net::SocketAddr,
        certificate: reqwest::Certificate,
    ) {
        self.client = Self::client_builder()
            .resolve(self.endpoint.host_str().unwrap(), peer)
            .tls_certs_only([certificate])
            .build()
            .unwrap();
    }

    /// Send an adapter-encoded JSON body on a Tokio runtime with I/O and time enabled.
    /// The absolute deadline covers both the request and consumption of the response.
    pub async fn post_json(
        &self,
        body: Vec<u8>,
        limits: Limits,
        deadline: Instant,
    ) -> Result<Vec<u8>, HttpError> {
        self.post_json_with_headers(body, limits, deadline, HeaderMap::new())
            .await
    }

    pub(crate) async fn post_json_with_headers(
        &self,
        body: Vec<u8>,
        limits: Limits,
        deadline: Instant,
        headers: HeaderMap,
    ) -> Result<Vec<u8>, HttpError> {
        if self.endpoint.scheme() != "https" && headers.values().any(|value| value.is_sensitive()) {
            return Err(HttpError::Exchange(ErrorCode::SecurityViolation));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(HttpError::Exchange(ErrorCode::Timeout));
        }
        if body.len() > limits.max_request_bytes.get() as usize {
            return Err(HttpError::Exchange(ErrorCode::BudgetExceeded));
        }
        let response = self
            .client
            .post(self.endpoint.clone())
            .headers(headers)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json")
            .header(ACCEPT_ENCODING, "identity")
            .timeout(remaining)
            .body(body)
            .send()
            .await
            .map_err(|error| HttpError::Exchange(exchange_error(error)))?;
        if !response.status().is_success() {
            return Err(HttpError::Status(response.status().as_u16()));
        }
        if response
            .headers()
            .get_all(CONTENT_ENCODING)
            .iter()
            .any(|value| !value.as_bytes().eq_ignore_ascii_case(b"identity"))
        {
            return Err(HttpError::Exchange(ErrorCode::InvalidOutput));
        }
        let maximum = limits.max_response_bytes.get();
        if response
            .content_length()
            .is_some_and(|size| size > u64::from(maximum))
        {
            return Err(HttpError::Exchange(ErrorCode::BudgetExceeded));
        }
        let chunks = stream::try_unfold(response, |mut response| async move {
            let chunk = response.chunk().await.map_err(exchange_error)?;
            Ok(chunk.map(|bytes| (bytes, response)))
        });
        let body = read_bounded_body(chunks, maximum as usize)
            .await
            .map_err(HttpError::Exchange)?;
        if Instant::now() >= deadline {
            return Err(HttpError::Exchange(ErrorCode::Timeout));
        }
        Ok(body)
    }
}

fn exchange_error(error: reqwest::Error) -> ErrorCode {
    if error.is_timeout() {
        ErrorCode::Timeout
    } else {
        // A dropped connection can occur after the provider began processing.
        ErrorCode::AmbiguousResult
    }
}
