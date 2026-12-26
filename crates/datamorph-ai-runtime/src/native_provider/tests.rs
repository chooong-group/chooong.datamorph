use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datamorph_ai_contract::{OutputSchema, Record, Registry};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer};

use super::*;
use crate::{Gate, GateOutcome};

const SCHEMA: &str = r#"{"type":"object","properties":{"total":{"type":"number"}},"required":["total"],"additionalProperties":false}"#;
const RESULT: &str = r#"{"total":9007199254740993.00000000001}"#;
const GENERIC_REPLY: &str = r#"{"choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"{\"total\":9007199254740993.00000000001}"}}],"usage":{"prompt_tokens":70,"completion_tokens":12}}"#;
const LIMITS: Limits = Limits {
    max_records: NonZeroU32::MIN,
    max_request_bytes: NonZeroU32::new(4096).unwrap(),
    max_response_bytes: NonZeroU32::new(4096).unwrap(),
};

fn settings(output: OutputMode) -> ModelSettings {
    ModelSettings {
        model: "fixture-model".into(),
        operation: Operation::Extract,
        instructions: "Extract the invoice total.".into(),
        max_output_tokens: NonZeroU32::new(32).unwrap(),
        output,
    }
}

fn record() -> Record {
    Record {
        id: 17,
        input: RawValue::from_string(r#"{"invoice":"approved source data"}"#.into()).unwrap(),
    }
}

#[derive(Clone, Copy)]
enum Form {
    ChatSchema,
    ChatTool,
    ClaudeSchema,
    ClaudeTool,
    OllamaSchema,
    LegacyChatSchema,
}

struct Exchange<'a> {
    backend: Backend<'a>,
    form: Form,
    path: &'static str,
    authentication: Option<(&'static str, &'static str)>,
    reply: &'static str,
    expected: Result<(u32, u32), ErrorCode>,
}

impl Exchange<'_> {
    async fn assert_round_trip(self, acceptor: TlsAcceptor, root: reqwest::Certificate) {
        let Self {
            backend,
            form,
            path,
            authentication,
            reply,
            expected,
        } = self;
        let output = match form {
            Form::ChatTool | Form::ClaudeTool => OutputMode::Tool,
            Form::ChatSchema | Form::ClaudeSchema | Form::LegacyChatSchema | Form::OllamaSchema => {
                OutputMode::JsonSchema
            }
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = NativeProvider::bind(backend, settings(output)).unwrap();
        assert_eq!(provider.output_mode(), output);
        assert_eq!(provider.max_output_tokens().get(), 32);
        provider
            .transport
            .set_test_tls(listener.local_addr().unwrap(), root);
        let schema_json: Value = serde_json::from_str(SCHEMA).unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(acceptor.accept(socket).await.unwrap());
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(line, format!("POST {path} HTTP/1.1\r\n"));
            let mut headers = BTreeMap::new();
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
            }
            if let Some((name, value)) = authentication {
                assert_eq!(headers[name], value);
            } else {
                assert!(!headers.contains_key("authorization"));
            }
            let mut body = vec![0; headers["content-length"].parse().unwrap()];
            socket.read_exact(&mut body).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["model"], "fixture-model");
            assert!(body.to_string().contains("approved source data"));
            assert!(!body.to_string().contains("synthetic-value"));
            match form {
                Form::ChatSchema => {
                    assert_eq!(body["max_completion_tokens"], 32);
                    assert_eq!(
                        body["response_format"]["json_schema"]["schema"],
                        schema_json
                    );
                    assert_eq!(body["response_format"]["json_schema"]["strict"], true);
                }
                Form::ChatTool => {
                    assert_eq!(body["max_completion_tokens"], 32);
                    assert_eq!(body["tools"][0]["function"]["parameters"], schema_json);
                    assert_eq!(body["tool_choice"]["function"]["name"], RESULT_TOOL);
                }
                Form::ClaudeSchema => {
                    assert_eq!(headers["anthropic-version"], "2023-06-01");
                    assert_eq!(body["max_tokens"], 32);
                    assert_eq!(
                        body["output_config"]["format"],
                        json!({
                            "type": "json_schema", "schema": schema_json
                        })
                    );
                    assert!(body.get("tools").is_none());
                }
                Form::ClaudeTool => {
                    assert_eq!(headers["anthropic-version"], "2023-06-01");
                    assert_eq!(body["max_tokens"], 32);
                    assert_eq!(body["tools"][0]["input_schema"], schema_json);
                    assert_eq!(
                        body["tool_choice"],
                        json!({
                            "type": "tool", "name": RESULT_TOOL, "disable_parallel_tool_use": true
                        })
                    );
                    assert_eq!(body["messages"][0]["role"], "user");
                }
                Form::OllamaSchema => {
                    assert_eq!(body["stream"], false);
                    assert_eq!(body["options"]["num_predict"], 32);
                    assert_eq!(body["format"], schema_json);
                }
                Form::LegacyChatSchema => {
                    assert_eq!(body["max_tokens"], 32);
                    assert!(body.get("max_completion_tokens").is_none());
                    assert_eq!(
                        body["response_format"]["json_schema"]["schema"],
                        schema_json
                    );
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let mut registry = Registry::default();
        registry
            .register("fixture".into(), Box::new(provider))
            .unwrap();
        let (_, capability) = registry.capabilities().next().unwrap();
        assert_eq!(capability.max_records, NonZeroU32::MIN);
        assert!(capability.operations == [Operation::Extract].into());
        let schema = OutputSchema::compile(
            RawValue::from_string(SCHEMA.into()).unwrap(),
            LIMITS.max_response_bytes,
        )
        .unwrap();
        let gate = Gate {
            registry: &registry,
            provider_id: "fixture",
            operation: Operation::Extract,
            output_schema: &schema,
            write_fields: &["total".into()].into(),
            limits: LIMITS,
        };
        let result = gate
            .run(
                41,
                vec![record()],
                Instant::now() + Duration::from_secs(5),
                |_, _| true,
            )
            .await
            .unwrap();
        assert_eq!(result.batch_id, 41);
        match (result.outcomes.as_slice(), expected) {
            ([GateOutcome::Accepted { id: 17, updates }], Ok(counts)) => {
                let output: &str = updates["total"].get();
                assert_eq!(format!("{{\"total\":{output}}}"), RESULT);
                let usage = result.usage.unwrap();
                assert_eq!((usage.input_tokens, usage.output_tokens), counts);
            }
            ([GateOutcome::Rejected { id: 17, error }], Err(expected)) => {
                assert_eq!(*error, expected)
            }
            _ => panic!("unexpected gate outcome"),
        }
        server.await.unwrap();
    }
}

#[test]
fn native_backends_send_their_wire_contract_and_apply_gate_validation() {
    let identity = rcgen::generate_simple_self_signed(vec![
        "api.openai.com".into(),
        "api.anthropic.com".into(),
        "provider.test".into(),
    ])
    .unwrap();
    let certificate = identity.cert.der().clone();
    let root = reqwest::Certificate::from_der(&certificate).unwrap();
    let config = ServerConfig::builder_with_provider(
        tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![certificate],
        PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der()).into(),
    )
    .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let credential = || Credential::new(|| Some("synthetic-value".into()));
    let origin = "https://provider.test";
    let chat_route = "/v1/chat/completions";
    let bearer = Some(("authorization", "Bearer synthetic-value"));
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        tokio::time::timeout(Duration::from_secs(15), async {
            for exchange in [
                Exchange {
                    backend: Backend::OpenAi { credential: credential() },
                    form: Form::ChatSchema, path: chat_route, authentication: bearer,
                    reply: GENERIC_REPLY, expected: Ok((70, 12)),
                },
                Exchange {
                    backend: Backend::Anthropic { credential: credential() },
                    form: Form::ClaudeTool, path: "/v1/messages", authentication: Some(("x-api-key", "synthetic-value")),
                    reply: r#"{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","name":"datamorph_result","input":{"total":9007199254740993.00000000001}}],"usage":{"input_tokens":11,"output_tokens":12,"cache_creation_input_tokens":13,"cache_read_input_tokens":14}}"#,
                    expected: Ok((38, 12)),
                },
                Exchange {
                    backend: Backend::Anthropic { credential: credential() },
                    form: Form::ClaudeSchema, path: "/v1/messages", authentication: Some(("x-api-key", "synthetic-value")),
                    reply: r#"{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"{\"total\":9007199254740993.00000000001}"}],"usage":{"input_tokens":70,"output_tokens":12}}"#,
                    expected: Ok((70, 12)),
                },
                Exchange {
                    backend: Backend::AzureOpenAi { origin, credential: credential() },
                    form: Form::ChatSchema, path: "/openai/v1/chat/completions", authentication: Some(("api-key", "synthetic-value")),
                    reply: GENERIC_REPLY, expected: Ok((70, 12)),
                },
                Exchange {
                    backend: Backend::Ollama { origin },
                    form: Form::OllamaSchema, path: "/api/chat", authentication: None,
                    reply: r#"{"done":true,"done_reason":"stop","message":{"role":"assistant","content":"{\"total\":9007199254740993.00000000001}"},"prompt_eval_count":70,"eval_count":12}"#,
                    expected: Ok((70, 12)),
                },
                Exchange {
                    backend: Backend::Vllm { origin, credential: Some(credential()) },
                    form: Form::ChatTool, path: chat_route, authentication: bearer,
                    reply: r#"{"choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"type":"function","function":{"name":"datamorph_result","arguments":"{\"total\":9007199254740993.00000000001}"}}]}}],"usage":{"prompt_tokens":70,"completion_tokens":12}}"#,
                    expected: Ok((70, 12)),
                },
                Exchange {
                    backend: Backend::LlamaCpp { origin, credential: None },
                    form: Form::LegacyChatSchema, path: chat_route, authentication: None,
                    reply: GENERIC_REPLY, expected: Ok((70, 12)),
                },
                Exchange {
                    backend: Backend::Vllm { origin, credential: None },
                    form: Form::ChatTool, path: chat_route, authentication: None,
                    reply: r#"{"choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"type":"function","function":{"name":"unapproved_tool","arguments":"{\"total\":1}"}}]}}]}"#,
                    expected: Err(ErrorCode::SecurityViolation),
                },
                Exchange {
                    backend: Backend::Ollama { origin },
                    form: Form::OllamaSchema, path: "/api/chat", authentication: None,
                    reply: r#"{"done":true,"done_reason":"stop","message":{"role":"assistant","content":"{\"total\":1}"},"eval_count":33}"#,
                    expected: Err(ErrorCode::BudgetExceeded),
                },
            ] {
                exchange.assert_round_trip(acceptor.clone(), root.clone()).await;
            }
        }).await.unwrap()
    });
}

#[test]
fn native_credentials_fail_closed_and_output_modes_are_checked_before_dispatch() {
    assert!(matches!(
        NativeProvider::bind(
            Backend::Ollama {
                origin: "http://127.0.0.1:11434"
            },
            settings(OutputMode::Tool)
        ),
        Err(ErrorCode::UnsupportedCapability)
    ));
    assert!(matches!(
        NativeProvider::bind(
            Backend::AzureOpenAi {
                origin: "http://127.0.0.1",
                credential: Credential::new(|| panic!("must not resolve"))
            },
            settings(OutputMode::JsonSchema)
        ),
        Err(ErrorCode::SecurityViolation)
    ));

    let resolves = Arc::new(AtomicUsize::new(0));
    let calls = resolves.clone();
    let provider = NativeProvider::bind(
        Backend::OpenAi {
            credential: Credential::new(move || {
                calls.fetch_add(1, Ordering::Relaxed);
                None
            }),
        },
        settings(OutputMode::JsonSchema),
    )
    .unwrap();
    let mut request = Request {
        version: ProtocolVersion::V1,
        operation: Operation::Custom,
        batch_id: 1,
        output_schema: RawValue::from_string(SCHEMA.into()).unwrap(),
        records: vec![record()],
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    assert_eq!(
        runtime
            .block_on(provider.invoke(&request, LIMITS, deadline))
            .err(),
        Some(ErrorCode::UnsupportedCapability)
    );
    assert_eq!(resolves.load(Ordering::Relaxed), 0);
    request.operation = Operation::Extract;
    assert_eq!(
        runtime
            .block_on(provider.invoke(&request, LIMITS, deadline))
            .err(),
        Some(ErrorCode::SecurityViolation)
    );
    assert_eq!(resolves.load(Ordering::Relaxed), 1);
}
