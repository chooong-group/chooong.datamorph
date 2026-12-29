//! Shared HTTP transport for Rust provider adapters.

use std::time::{Duration, Instant};
use std::{
    fmt, io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use datamorph_ai_contract::{ErrorCode, Limits};
use futures_util::stream;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap};
use reqwest::{Certificate, Client, ClientBuilder, Identity, Url};

use crate::response_stream::read_bounded_body;

const MAX_RESPONSE_CHUNK: usize = 256 * 1024;
const MAX_DNS_ADDRESSES: usize = 32;

/// Trusted, endpoint-scoped TLS options. Private destinations require an explicit
/// HTTPS address pin. The URI hostname still determines SNI and certificate checks.
#[derive(Default)]
pub struct EndpointOptions {
    private_peer: Option<IpAddr>,
    identity: Option<Identity>,
    roots: Vec<Certificate>,
}

impl EndpointOptions {
    /// Pin HTTPS resolution to one host-approved, routable address.
    /// This also supports private RFC 1918 and ULA service addresses.
    pub fn pin_peer(mut self, address: IpAddr) -> Result<Self, ErrorCode> {
        if !(public_ip(address) || private_service_ip(address)) {
            return Err(ErrorCode::SecurityViolation);
        }
        self.private_peer = Some(address);
        Ok(self)
    }

    /// The caller loads credentials from an approved secret store.
    pub fn with_client_identity(mut self, pem: &[u8]) -> Result<Self, ErrorCode> {
        if pem.len() > 64 * 1024 {
            return Err(ErrorCode::SecurityViolation);
        }
        self.identity = Some(Identity::from_pem(pem).map_err(|_| ErrorCode::SecurityViolation)?);
        Ok(self)
    }

    /// Replace the system trust store for this endpoint with the supplied CA bundle.
    pub fn with_private_ca(mut self, pem: &[u8]) -> Result<Self, ErrorCode> {
        if pem.len() > 64 * 1024 {
            return Err(ErrorCode::SecurityViolation);
        }
        self.roots = Certificate::from_pem_bundle(pem).map_err(|_| ErrorCode::SecurityViolation)?;
        if self.roots.is_empty() {
            return Err(ErrorCode::SecurityViolation);
        }
        Ok(self)
    }
}

fn private_service_ip(address: IpAddr) -> bool {
    match address.to_canonical() {
        IpAddr::V4(address) => address.is_private(),
        IpAddr::V6(address) => address.is_unique_local(),
    }
}

fn public_ip(address: IpAddr) -> bool {
    // Conservatively exclude special-purpose and transition ranges. Use exact
    // approved peers for legitimate private services. See the IANA registries.
    match address.to_canonical() {
        IpAddr::V4(address) => !matches!(
            address.octets(),
            [0 | 10 | 127 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [169, 254, ..]
                | [172, 16..=31, ..]
                | [192, 0, 0 | 2, _]
                | [192, 88, 99, _]
                | [192, 168, ..]
                | [198, 18 | 19, ..]
                | [198, 51, 100, _]
                | [203, 0, 113, _]
                | [168, 63, 129, 16]
        ),
        IpAddr::V6(address) => {
            let [first, second, ..] = address.segments();
            first & 0xe000 == 0x2000
                && first != 0x2002
                && first != 0x3fff
                && !(first == 0x2001 && (second <= 0x01ff || second == 0x0db8))
        }
    }
}

struct PublicDns;

impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let mut addresses = Vec::new();
            for address in tokio::net::lookup_host((name.as_str(), 0)).await? {
                if !public_ip(address.ip()) || addresses.len() == MAX_DNS_ADDRESSES {
                    return Err(io::Error::other("AI DNS address denied").into());
                }
                addresses.push(address);
            }
            if addresses.is_empty() {
                return Err(io::Error::other("No AI DNS addresses").into());
            }
            // Reqwest connects to these same addresses, with no second resolution.
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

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
        Self::with_options(endpoint, EndpointOptions::default())
    }

    pub fn with_options(endpoint: &str, options: EndpointOptions) -> Result<Self, ErrorCode> {
        Self::from_url(Self::validated_url(endpoint)?, options)
    }

    pub(crate) fn at_origin(
        origin: &str,
        path: &str,
        require_tls: bool,
        options: EndpointOptions,
    ) -> Result<Self, ErrorCode> {
        let mut endpoint = Self::validated_url(origin)?;
        if endpoint.path() != "/" || (require_tls && endpoint.scheme() != "https") {
            return Err(ErrorCode::SecurityViolation);
        }
        endpoint.set_path(path);
        Self::from_url(endpoint, options)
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

    fn from_url(endpoint: Url, options: EndpointOptions) -> Result<Self, ErrorCode> {
        let host = endpoint.host_str().ok_or(ErrorCode::SecurityViolation)?;
        let ip = host.trim_matches(['[', ']']).parse::<IpAddr>().ok();
        let EndpointOptions {
            private_peer,
            identity,
            roots,
        } = options;
        if endpoint.scheme() != "https"
            && (identity.is_some() || !roots.is_empty() || private_peer.is_some())
        {
            return Err(ErrorCode::SecurityViolation);
        }
        if let Some(ip) = ip
            && !(public_ip(ip) || ip.is_loopback() || private_peer == Some(ip))
        {
            return Err(ErrorCode::SecurityViolation);
        }
        let mut builder = Self::client_builder().dns_resolver(Arc::new(PublicDns));
        if let Some(peer) = private_peer {
            if ip.is_some_and(|literal| literal != peer) {
                return Err(ErrorCode::SecurityViolation);
            }
            if ip.is_none() {
                builder = builder.resolve(host, SocketAddr::new(peer, 0));
            }
        }
        if !roots.is_empty() {
            builder = builder.tls_certs_only(roots);
        }
        if let Some(identity) = identity {
            builder = builder.identity(identity);
        }
        let client = builder
            .build()
            .map_err(|_| ErrorCode::ProviderUnavailable)?;
        Ok(Self { client, endpoint })
    }

    fn client_builder() -> ClientBuilder {
        Client::builder()
            .tls_version_min(reqwest::tls::Version::TLS_1_2)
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
            if chunk
                .as_ref()
                .is_some_and(|bytes| bytes.len() > MAX_RESPONSE_CHUNK)
            {
                return Err(ErrorCode::BudgetExceeded);
            }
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
