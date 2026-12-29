use std::io::{self, Write};
use std::pin::pin;

use datamorph_ai_contract::{ErrorCode, Limits, Request, Response};
use futures_util::stream::{Stream, StreamExt};

/// Read a streamed provider body under the wire byte limit, then validate its response.
/// The transport supplies decoded body chunks. Its own buffering remains outside this limit.
pub async fn decode_response_stream<Chunk: AsRef<[u8]>>(
    chunks: impl Stream<Item = Result<Chunk, ErrorCode>>,
    request: &Request,
    limits: Limits,
) -> Result<Response, ErrorCode> {
    let body = read_bounded_body(chunks, limits.max_response_bytes.get() as usize).await?;
    Response::from_json(&body, request, limits)
}

pub(crate) async fn read_bounded_body<Chunk: AsRef<[u8]>>(
    chunks: impl Stream<Item = Result<Chunk, ErrorCode>>,
    maximum: usize,
) -> Result<Vec<u8>, ErrorCode> {
    let mut chunks = pin!(chunks);
    let mut body = Vec::new();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk?;
        append_bounded(&mut body, chunk.as_ref(), maximum)?;
    }
    Ok(body)
}

pub(crate) fn append_bounded(
    body: &mut Vec<u8>,
    bytes: &[u8],
    maximum: usize,
) -> Result<(), ErrorCode> {
    if bytes.len() > maximum - body.len() {
        return Err(ErrorCode::BudgetExceeded);
    }
    let required = body.len() + bytes.len();
    if required > body.capacity() {
        let capacity = required.max(body.capacity().saturating_mul(2)).min(maximum);
        body.try_reserve_exact(capacity - body.len())
            .map_err(|_| ErrorCode::BudgetExceeded)?;
    }
    body.extend_from_slice(bytes);
    Ok(())
}

pub(crate) struct BoundedJson {
    bytes: Vec<u8>,
    maximum: usize,
}

impl BoundedJson {
    pub(crate) fn new(maximum: usize) -> Self {
        Self {
            bytes: Vec::new(),
            maximum,
        }
    }

    pub(crate) fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

impl Write for BoundedJson {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        append_bounded(&mut self.bytes, input, self.maximum)
            .map_err(|_| io::ErrorKind::FileTooLarge)?;
        Ok(input.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Encode JSON into a bounded buffer. The buffer never copies bytes above the ceiling.
pub fn encode_bounded_json(
    value: &impl serde::Serialize,
    maximum: usize,
) -> Result<Vec<u8>, ErrorCode> {
    let mut buffer = BoundedJson::new(maximum);
    serde_json::to_writer(&mut buffer, value).map_err(|_| ErrorCode::BudgetExceeded)?;
    Ok(buffer.finish())
}
