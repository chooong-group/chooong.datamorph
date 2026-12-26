use std::io::Write;
use std::num::NonZeroU32;

use datamorph_ai_contract::ErrorCode;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::{
    Completion, Message, ModelSettings, OutputMode, RESULT_TOOL, Role, messages, parse_output,
};

pub(super) fn encode(
    writer: impl Write,
    settings: &ModelSettings,
    schema: &RawValue,
    input: &RawValue,
    legacy_token_limit: bool,
) -> serde_json::Result<()> {
    let (response_format, tools, tool_choice) = match settings.output {
        OutputMode::JsonObject => (Some(Format::JsonObject), None, None),
        OutputMode::JsonSchema => (
            Some(Format::JsonSchema {
                json_schema: NamedSchema {
                    name: RESULT_TOOL,
                    strict: true,
                    schema,
                },
            }),
            None,
            None,
        ),
        OutputMode::Tool => (
            None,
            Some([Function {
                kind: FunctionType::Function,
                function: ToolDefinition {
                    name: RESULT_TOOL,
                    parameters: schema,
                    strict: true,
                },
            }]),
            Some(Function {
                kind: FunctionType::Function,
                function: ToolName { name: RESULT_TOOL },
            }),
        ),
    };
    serde_json::to_writer(
        writer,
        &ChatRequest {
            model: &settings.model,
            messages: messages(settings, schema, input),
            response_format,
            tools,
            tool_choice,
            max_completion_tokens: (!legacy_token_limit).then_some(settings.max_output_tokens),
            max_tokens: legacy_token_limit.then_some(settings.max_output_tokens),
        },
    )
}

#[derive(Serialize)]
struct ChatRequest<'a> {
    model: &'a str,
    messages: [Message<'a>; 4],
    #[serde(skip_serializing_if = "Option::is_none")]
    response_format: Option<Format<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<[Function<ToolDefinition<'a>>; 1]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<Function<ToolName>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_completion_tokens: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<NonZeroU32>,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Format<'a> {
    JsonObject,
    JsonSchema { json_schema: NamedSchema<'a> },
}

#[derive(Serialize)]
struct NamedSchema<'a> {
    name: &'static str,
    strict: bool,
    schema: &'a RawValue,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum FunctionType {
    Function,
}

#[derive(Deserialize, Serialize)]
struct Function<T> {
    #[serde(rename = "type")]
    kind: FunctionType,
    function: T,
}

#[derive(Serialize)]
struct ToolDefinition<'a> {
    name: &'static str,
    parameters: &'a RawValue,
    strict: bool,
}

#[derive(Serialize)]
struct ToolName {
    name: &'static str,
}

pub(super) fn decode(reply: &[u8], mode: OutputMode) -> Result<Completion, ErrorCode> {
    let ChatReply {
        choices: [choice],
        usage,
    } = serde_json::from_slice(reply).map_err(|_| ErrorCode::InvalidOutput)?;
    if choice.index != 0 || choice.message.role != Role::Assistant {
        return Err(ErrorCode::InvalidOutput);
    }
    Ok(Completion {
        output: choice.into_output(mode),
        input_tokens: usage.as_ref().and_then(|counts| counts.prompt_tokens),
        output_tokens: usage.and_then(|counts| counts.completion_tokens),
    })
}

#[derive(Deserialize)]
struct ChatReply {
    choices: [Choice; 1],
    usage: Option<ChatUsage>,
}

#[derive(Deserialize)]
struct Choice {
    index: u32,
    finish_reason: FinishReason,
    message: ReplyMessage,
}

impl Choice {
    fn into_output(self, mode: OutputMode) -> Result<Box<RawValue>, ErrorCode> {
        let message = self.message;
        let calls = message.tool_calls.as_deref().unwrap_or_default();
        if message.function_call.is_some()
            || matches!(self.finish_reason, FinishReason::FunctionCall)
            || (mode != OutputMode::Tool
                && (!calls.is_empty() || matches!(self.finish_reason, FinishReason::ToolCalls)))
        {
            return Err(ErrorCode::SecurityViolation);
        }
        if message.refusal.is_some() || matches!(self.finish_reason, FinishReason::ContentFilter) {
            return Err(ErrorCode::ModelRefusal);
        }
        if matches!(self.finish_reason, FinishReason::Length) {
            return Err(ErrorCode::OutputTruncated);
        }
        if mode == OutputMode::Tool {
            let [call] = calls else {
                return Err(ErrorCode::SecurityViolation);
            };
            let call: Function<ToolArguments> =
                serde_json::from_str(call.get()).map_err(|_| ErrorCode::SecurityViolation)?;
            if call.function.name != RESULT_TOOL {
                return Err(ErrorCode::SecurityViolation);
            }
            return parse_output(Some(call.function.arguments));
        }
        parse_output(message.content)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum FinishReason {
    Stop,
    Length,
    ContentFilter,
    ToolCalls,
    FunctionCall,
}

#[derive(Deserialize)]
struct ReplyMessage {
    role: Role,
    content: Option<String>,
    refusal: Option<IgnoredAny>,
    function_call: Option<IgnoredAny>,
    tool_calls: Option<Vec<Box<RawValue>>>,
}

#[derive(Deserialize)]
struct ToolArguments {
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct ChatUsage {
    prompt_tokens: Option<u32>,
    completion_tokens: Option<u32>,
}
