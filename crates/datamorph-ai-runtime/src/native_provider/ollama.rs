use std::io::Write;
use std::num::NonZeroU32;

use datamorph_ai_contract::ErrorCode;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::{Completion, Message, ModelSettings, OutputMode, Role, messages, parse_output};

pub(super) fn encode(
    writer: impl Write,
    settings: &ModelSettings,
    schema: &RawValue,
    input: &RawValue,
) -> serde_json::Result<()> {
    serde_json::to_writer(
        writer,
        &ChatRequest {
            model: &settings.model,
            messages: messages(settings, schema, input),
            stream: false,
            format: match settings.output {
                OutputMode::JsonSchema => Format::Schema(schema),
                OutputMode::JsonObject | OutputMode::Tool => Format::Json(Json::Json),
            },
            options: Options {
                num_predict: settings.max_output_tokens,
            },
        },
    )
}

#[derive(Serialize)]
struct ChatRequest<'a> {
    model: &'a str,
    messages: [Message<'a>; 4],
    stream: bool,
    format: Format<'a>,
    options: Options,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Format<'a> {
    Json(Json),
    Schema(&'a RawValue),
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Json {
    Json,
}

#[derive(Serialize)]
struct Options {
    num_predict: NonZeroU32,
}

pub(super) fn decode(reply: &[u8]) -> Result<Completion, ErrorCode> {
    let reply: ChatReply = serde_json::from_slice(reply).map_err(|_| ErrorCode::InvalidOutput)?;
    if reply.message.role != Role::Assistant || !reply.done {
        return Err(ErrorCode::InvalidOutput);
    }
    let output = if reply
        .message
        .tool_calls
        .is_some_and(|calls| !calls.is_empty())
    {
        Err(ErrorCode::SecurityViolation)
    } else {
        match reply.done_reason {
            DoneReason::Stop => parse_output(reply.message.content),
            DoneReason::Length => Err(ErrorCode::OutputTruncated),
            DoneReason::Other => Err(ErrorCode::InvalidOutput),
        }
    };
    Ok(Completion {
        output,
        input_tokens: reply.prompt_eval_count,
        output_tokens: reply.eval_count,
    })
}

#[derive(Deserialize)]
struct ChatReply {
    message: ReplyMessage,
    done: bool,
    done_reason: DoneReason,
    prompt_eval_count: Option<u32>,
    eval_count: Option<u32>,
}

#[derive(Deserialize)]
struct ReplyMessage {
    role: Role,
    content: Option<String>,
    tool_calls: Option<Vec<IgnoredAny>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum DoneReason {
    Stop,
    Length,
    #[serde(other)]
    Other,
}
