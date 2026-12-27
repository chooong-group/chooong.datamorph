#![cfg(feature = "ai-provider-http")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::{fs, path::Path};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use ring::rand::{SecureRandom, SystemRandom};
use rustls::{ServerConfig, ServerConnection, StreamOwned, pki_types::PrivatePkcs8KeyDer};
use serde_json::{Value, json};

const CREDENTIAL_ENV: &str = "DATAMORPH_AI_FIXTURE";

fn invoke(root: &Path, command: &str, credential: Option<&str>) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_datamorph-native"));
    child.current_dir(root).env_remove(CREDENTIAL_ENV).args([
        command,
        "pipeline.json",
        "--ai-config",
        "host.json",
    ]);
    if let Some(credential) = credential {
        child.env(CREDENTIAL_ENV, credential);
    }
    child.output().unwrap()
}

#[test]
fn cli_authenticates_tls_provider_and_fails_closed_without_a_credential() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let tls = Arc::new(
        ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.cert.der().clone()],
                PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
            )
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let mut pipeline: Value =
        serde_json::from_slice(include_bytes!("../../examples/native-ai/pipeline.json")).unwrap();
    pipeline["steps"].as_array_mut().unwrap().truncate(1);
    pipeline["error_handling"] =
        json!({"action":"reject_row","sink":{"format":"ndjson","path":"errors.ndjson"}});
    fs::write(path.join("pipeline.json"), pipeline.to_string()).unwrap();
    fs::write(
        path.join("input.ndjson"),
        include_bytes!("../../examples/native-ai/input.ndjson"),
    )
    .unwrap();
    let mut host: Value =
        serde_json::from_slice(include_bytes!("../../examples/native-ai/host.json")).unwrap();
    let pem = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        STANDARD.encode(cert.cert.der())
    );
    host["steps"].as_array_mut().unwrap().truncate(1);
    host["registry"]["providers"] = json!([]);
    host["http_providers"] = json!([{
        "id":"sample",
        "backend":{"vllm":{"origin":origin,"private_ca_pem":pem}},
        "model":"fixture","operation":"classify","instructions":"Classify the listing.",
        "max_output_tokens":16,"credential_env":CREDENTIAL_ENV
    }]);
    fs::write(path.join("host.json"), host.to_string()).unwrap();
    let mut insecure = host.clone();
    insecure["http_providers"][0]["backend"]["vllm"]["origin"] =
        json!(origin.replace("https://", "http://"));
    fs::write(path.join("host.json"), insecure.to_string()).unwrap();
    let denied = invoke(path, "validate", None);
    assert_eq!(denied.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&denied.stderr).contains(&origin));
    fs::write(path.join("host.json"), host.to_string()).unwrap();
    let validation = invoke(path, "validate", None);
    assert!(validation.status.success(), "{validation:?}");
    let missing = invoke(path, "run", None);
    assert!(missing.status.success(), "{missing:?}");
    let errors: Value =
        serde_json::from_slice(&fs::read(path.join("errors.ndjson")).unwrap()).unwrap();
    assert_eq!(errors["code"], "AI_SECURITY_VIOLATION");
    assert_eq!(errors["record_index"], 0);
    assert_eq!(errors["raw_value"], Value::Null);
    assert!(fs::read(path.join("result.ndjson")).unwrap().is_empty());
    assert!(!String::from_utf8_lossy(&missing.stderr).contains(CREDENTIAL_ENV));
    fs::remove_file(path.join("result.ndjson")).unwrap();
    fs::remove_file(path.join("errors.ndjson")).unwrap();

    let mut nonce = [0; 24];
    SystemRandom::new().fill(&mut nonce).unwrap();
    let credential = nonce
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let expected_auth = format!("Bearer {credential}");
    let row = include_bytes!("../../examples/native-ai/input.ndjson");
    fs::write(
        path.join("input.ndjson"),
        [row.as_slice(), row.as_slice()].concat(),
    )
    .unwrap();
    let server = thread::spawn(move || {
        for completion_tokens in [4, 17] {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut stream = BufReader::new(StreamOwned::new(
                ServerConnection::new(Arc::clone(&tls)).unwrap(),
                socket,
            ));
            let mut line = String::new();
            stream.read_line(&mut line).unwrap();
            assert_eq!(line, "POST /v1/chat/completions HTTP/1.1\r\n");
            let mut authorized = false;
            let mut bytes = 0;
            loop {
                line.clear();
                assert!(stream.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("authorization") {
                    authorized = value.trim() == expected_auth;
                }
                if name.eq_ignore_ascii_case("content-length") {
                    bytes = value.trim().parse().unwrap();
                }
            }
            assert!(authorized);
            assert!(bytes <= 2048);
            let mut body = vec![0; bytes];
            stream.read_exact(&mut body).unwrap();
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(request["max_completion_tokens"], 16);
            assert_eq!(request["response_format"]["type"], "json_schema");
            let messages = request["messages"].as_array().unwrap();
            let input: Value =
                serde_json::from_str(messages.last().unwrap()["content"].as_str().unwrap())
                    .unwrap();
            assert_eq!(input, json!({"description": "A sample listing"}));
            let response = json!({
                "choices":[{"index":0,"finish_reason":"stop",
                    "message":{"role":"assistant","content":"{\"category\":\"verified\"}"}}],
                "usage":{"prompt_tokens":12,"completion_tokens":completion_tokens}
            })
            .to_string();
            let stream = stream.get_mut();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
            stream.flush().unwrap();
        }
    });
    let accepted = invoke(path, "run", Some(&credential));
    assert!(accepted.status.success(), "authenticated CLI run failed");
    let row: Value =
        serde_json::from_slice(&fs::read(path.join("result.ndjson")).unwrap()).unwrap();
    assert_eq!(row["category"], "verified");
    assert_eq!(row["internal_note"], "Kept in the file pipeline");
    let errors: Value =
        serde_json::from_slice(&fs::read(path.join("errors.ndjson")).unwrap()).unwrap();
    assert_eq!(errors["code"], "AI_BUDGET_EXCEEDED");
    assert_eq!(errors["record_index"], 1);
    for output in [&accepted.stdout, &accepted.stderr] {
        assert!(!String::from_utf8_lossy(output).contains(&credential));
    }
    server.join().unwrap();
}
