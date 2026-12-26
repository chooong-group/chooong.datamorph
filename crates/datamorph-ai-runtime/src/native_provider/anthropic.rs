use std::io::Write;
use std::num::NonZeroU32;

use datamorph_ai_contract::ErrorCode;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::{
    Completion, Message, ModelSettings, OutputMode, RESULT_TOOL, Role, parse_output, policy,
};

pub(super) fn encode(
    writer: impl Write,
    settings: &ModelSettings,
    schema: &RawValue,
    input: &RawValue,
) -> serde_json::Result<()> {
    serde_json::to_writer(
        writer,
        &MessagesRequest {
            model: &settings.model,
            max_tokens: settings.max_output_tokens,
            system: [
                TextBlock {
                    kind: BlockType::Text,
                    text: policy(settings.output),
                },
                TextBlock {
                    kind: BlockType::Text,
                    text: &settings.instructions,
                },
                TextBlock {
                    kind: BlockType::Text,
                    text: schema.get(),
                },
            ],
            messages: [Message {
                role: Role::User,
                content: input.get(),
            }],
            output_config: (settings.output == OutputMode::JsonSchema).then_some(OutputConfig {
                format: SchemaFormat {
                    kind: FormatType::JsonSchema,
                    schema,
                },
            }),
            tools: (settings.output == OutputMode::Tool).then_some([Tool {
                name: RESULT_TOOL,
                input_schema: schema,
                strict: true,
            }]),
            tool_choice: (settings.output == OutputMode::Tool).then_some(ToolChoice {
                kind: ChoiceType::Tool,
                name: RESULT_TOOL,
                disable_parallel_tool_use: true,
            }),
        },
    )
}

#[derive(Serialize)]
struct MessagesRequest<'a> {
    model: &'a str,
    max_tokens: NonZeroU32,
    system: [TextBlock<'a>; 3],
    messages: [Message<'a>; 1],
    #[serde(skip_serializing_if = "Option::is_none")]
    output_config: Option<OutputConfig<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<[Tool<'a>; 1]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<ToolChoice>,
}

#[derive(Serialize)]
struct TextBlock<'a> {
    #[serde(rename = "type")]
    kind: BlockType,
    text: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum BlockType {
    Text,
}

#[derive(Serialize)]
struct OutputConfig<'a> {
    format: SchemaFormat<'a>,
}

#[derive(Serialize)]
struct SchemaFormat<'a> {
    #[serde(rename = "type")]
    kind: FormatType,
    schema: &'a RawValue,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum FormatType {
    JsonSchema,
}

#[derive(Serialize)]
struct Tool<'a> {
    name: &'static str,
    input_schema: &'a RawValue,
    strict: bool,
}

#[derive(Serialize)]
struct ToolChoice {
    #[serde(rename = "type")]
    kind: ChoiceType,
    name: &'static str,
    disable_parallel_tool_use: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum ChoiceType {
    Tool,
}

pub(super) fn decode(reply: &[u8], mode: OutputMode) -> Result<Completion, ErrorCode> {
    let reply: MessagesReply =
        serde_json::from_slice(reply).map_err(|_| ErrorCode::InvalidOutput)?;
    if reply.role != Role::Assistant {
        return Err(ErrorCode::InvalidOutput);
    }
    let input_tokens = match &reply.usage {
        Some(usage) => usage.input_total()?,
        None => None,
    };
    Ok(Completion {
        input_tokens,
        output_tokens: reply.usage.as_ref().and_then(|usage| usage.output_tokens),
        output: reply.into_output(mode),
    })
}

#[derive(Deserialize)]
struct MessagesReply {
    role: Role,
    content: Vec<ContentBlock>,
    stop_reason: StopReason,
    usage: Option<MessagesUsage>,
}

impl MessagesReply {
    fn into_output(self, mode: OutputMode) -> Result<Box<RawValue>, ErrorCode> {
        match self.stop_reason {
            StopReason::MaxTokens | StopReason::ModelContextWindowExceeded => {
                return Err(ErrorCode::OutputTruncated);
            }
            StopReason::Refusal => return Err(ErrorCode::ModelRefusal),
            StopReason::EndTurn | StopReason::ToolUse => {}
            StopReason::Other => return Err(ErrorCode::InvalidOutput),
        }
        if mode != OutputMode::Tool
            && self
                .content
                .iter()
                .any(|block| block.kind == ContentKind::ToolUse)
        {
            return Err(ErrorCode::SecurityViolation);
        }
        let mut blocks = self.content.into_iter().filter(|block| {
            !matches!(
                block.kind,
                ContentKind::Thinking | ContentKind::RedactedThinking
            )
        });
        match (mode, self.stop_reason, blocks.next(), blocks.next()) {
            (
                OutputMode::Tool,
                StopReason::ToolUse,
                Some(ContentBlock {
                    kind: ContentKind::ToolUse,
                    name: Some(name),
                    input: Some(input),
                    ..
                }),
                None,
            ) if name == RESULT_TOOL => Ok(input),
            (OutputMode::Tool, _, _, _) | (_, StopReason::ToolUse, _, _) => {
                Err(ErrorCode::SecurityViolation)
            }
            (
                _,
                StopReason::EndTurn,
                Some(ContentBlock {
                    kind: ContentKind::Text,
                    text,
                    ..
                }),
                None,
            ) => parse_output(text),
            _ => Err(ErrorCode::InvalidOutput),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum StopReason {
    EndTurn,
    MaxTokens,
    ModelContextWindowExceeded,
    Refusal,
    ToolUse,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct ContentBlock {
    #[serde(rename = "type")]
    kind: ContentKind,
    text: Option<String>,
    name: Option<String>,
    input: Option<Box<RawValue>>,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ContentKind {
    Text,
    ToolUse,
    Thinking,
    RedactedThinking,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct MessagesUsage {
    input_tokens: Option<u32>,
    output_tokens: Option<u32>,
    cache_creation_input_tokens: Option<u32>,
    cache_read_input_tokens: Option<u32>,
}

impl MessagesUsage {
    fn input_total(&self) -> Result<Option<u32>, ErrorCode> {
        self.input_tokens
            .map(|base| {
                base.checked_add(self.cache_creation_input_tokens.unwrap_or_default())
                    .and_then(|total| {
                        total.checked_add(self.cache_read_input_tokens.unwrap_or_default())
                    })
                    .ok_or(ErrorCode::InvalidOutput)
            })
            .transpose()
    }
}
