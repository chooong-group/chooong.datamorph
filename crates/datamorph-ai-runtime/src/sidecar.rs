//! HTTP binding for a separately deployed DataMorph protocol v1 sidecar.

use std::time::Instant;

use datamorph_ai_contract::{
    Capabilities, ErrorCode, Limits, Provider, ProviderFuture, Request, Response,
};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};

use crate::http::{EndpointOptions, HttpError, HttpTransport};
use crate::native_provider::Credential;

pub struct SidecarProvider {
    transport: HttpTransport,
    capabilities: Capabilities,
    credential: Option<Credential>,
}

impl SidecarProvider {
    /// Bind host-approved capabilities and the sidecar's origin. Use bearer auth over HTTPS
    /// or an explicitly local, unauthenticated loopback deployment.
    pub fn bind(
        origin: &str,
        capabilities: Capabilities,
        credential: Option<Credential>,
    ) -> Result<Self, ErrorCode> {
        Self::bind_with_options(origin, capabilities, credential, EndpointOptions::default())
    }

    pub fn bind_with_options(
        origin: &str,
        capabilities: Capabilities,
        credential: Option<Credential>,
        endpoint: EndpointOptions,
    ) -> Result<Self, ErrorCode> {
        let url = reqwest::Url::parse(origin).map_err(|_| ErrorCode::SecurityViolation)?;
        if credential.is_none()
            && !url.host_str().is_some_and(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
            })
        {
            return Err(ErrorCode::SecurityViolation);
        }
        if capabilities.operations.is_empty() {
            return Err(ErrorCode::UnsupportedCapability);
        }
        Ok(Self {
            transport: HttpTransport::at_origin(
                origin,
                "/v1/invoke",
                credential.is_some(),
                endpoint,
            )?,
            capabilities,
            credential,
        })
    }
}

impl Provider for SidecarProvider {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn invoke<'a>(
        &'a self,
        request: &'a Request,
        limits: Limits,
        deadline: Instant,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            if Instant::now() >= deadline {
                return Err(ErrorCode::Timeout);
            }
            if request.version != self.capabilities.version
                || !self.capabilities.operations.contains(&request.operation)
                || request.records.len() > self.capabilities.max_records.get() as usize
            {
                return Err(ErrorCode::UnsupportedCapability);
            }
            request.validate(limits)?;
            let body =
                crate::encode_bounded_json(request, limits.max_request_bytes.get() as usize)?;
            let mut headers = HeaderMap::new();
            if let Some(credential) = &self.credential {
                headers.insert(AUTHORIZATION, credential.bearer_header()?);
            }
            #[cfg(feature = "otel")]
            {
                use opentelemetry::{Context, trace::TraceContextExt};
                let current = Context::current();
                let span = current.span();
                let context = span.span_context();
                if context.is_valid() {
                    let header = format!(
                        "00-{}-{}-{:02x}",
                        context.trace_id(),
                        context.span_id(),
                        u8::from(context.is_sampled())
                    );
                    headers.insert(
                        "traceparent",
                        HeaderValue::from_str(&header).map_err(|_| ErrorCode::SecurityViolation)?,
                    );
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ErrorCode::Timeout);
            }
            let milliseconds = remaining.as_millis().clamp(1, u128::from(u32::MAX));
            headers.insert(
                "datamorph-timeout-ms",
                HeaderValue::from_str(&milliseconds.to_string()).map_err(|_| ErrorCode::Timeout)?,
            );
            headers.insert(
                "datamorph-max-response-bytes",
                HeaderValue::from(limits.max_response_bytes.get()),
            );
            let response = self
                .transport
                .post_json_with_headers(body, limits, deadline, headers)
                .await
                .map_err(|error| match error {
                    HttpError::Exchange(code) => code,
                    HttpError::Status(400 | 401 | 403) => ErrorCode::SecurityViolation,
                    HttpError::Status(413) => ErrorCode::BudgetExceeded,
                    HttpError::Status(422) => ErrorCode::UnsupportedCapability,
                    HttpError::Status(503) => ErrorCode::ProviderUnavailable,
                    HttpError::Status(504) => ErrorCode::Timeout,
                    HttpError::Status(_) => ErrorCode::AmbiguousResult,
                })?;
            Response::from_json(&response, request, limits)
        })
    }
}
