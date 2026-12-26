#![cfg(feature = "provider-http")]

use std::future::{Future, pending};
use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use datamorph_ai_runtime::contract::{ErrorCode, Limits};
use datamorph_ai_runtime::http::{HttpError, HttpTransport};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const LIMITS: Limits = Limits {
    max_records: NonZeroU32::MIN,
    max_request_bytes: NonZeroU32::new(2).unwrap(),
    max_response_bytes: NonZeroU32::new(2).unwrap(),
};

fn run_test(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(10), test)
                .await
                .unwrap()
        });
}

async fn local_endpoint() -> (TcpListener, HttpTransport) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/inference", listener.local_addr().unwrap());
    (listener, HttpTransport::new(&endpoint).unwrap())
}

async fn read_request(connection: &mut BufReader<TcpStream>) {
    let mut line = String::new();
    connection.read_line(&mut line).await.unwrap();
    assert_eq!(line, "POST /inference HTTP/1.1\r\n");
    let mut content_length = None;
    loop {
        line.clear();
        assert_ne!(connection.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = Some(value.trim().parse::<usize>().unwrap());
        }
    }
    assert_eq!(content_length, Some(2));
    let mut body = [0; 2];
    connection.read_exact(&mut body).await.unwrap();
    assert_eq!(&body, b"{}");
}

#[test]
fn cloned_transport_reuses_tcp_connection_and_does_not_follow_redirects() {
    run_test(async {
        let (listener, transport) = local_endpoint().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            for response in [
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}".as_slice(),
                b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /redirected\r\nContent-Length: 0\r\n\r\n",
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]",
            ] {
                read_request(&mut socket).await;
                socket.write_all(response).await.unwrap();
            }
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(
            transport.post_json(b"123".to_vec(), LIMITS, deadline).await,
            Err(HttpError::Exchange(ErrorCode::BudgetExceeded))
        );
        assert_eq!(
            transport
                .post_json(b"{}".to_vec(), LIMITS, Instant::now())
                .await,
            Err(HttpError::Exchange(ErrorCode::Timeout))
        );
        assert_eq!(
            transport
                .post_json(b"{}".to_vec(), LIMITS, deadline)
                .await
                .unwrap(),
            b"{}"
        );
        assert_eq!(
            transport
                .clone()
                .post_json(b"{}".to_vec(), LIMITS, deadline)
                .await,
            Err(HttpError::Status(307))
        );
        assert_eq!(
            transport
                .post_json(b"{}".to_vec(), LIMITS, deadline)
                .await
                .unwrap(),
            b"[]"
        );
        server.await.unwrap();
    });
}

#[test]
fn chunked_response_respects_body_budget_and_deadline() {
    run_test(async {
        let (listener, transport) = local_endpoint().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            read_request(&mut socket).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n1\r\nx\r\n",
                )
                .await
                .unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            read_request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n")
                .await
                .unwrap();
            pending::<()>().await;
        });
        assert_eq!(
            transport
                .post_json(
                    b"{}".to_vec(),
                    LIMITS,
                    Instant::now() + Duration::from_secs(5)
                )
                .await,
            Err(HttpError::Exchange(ErrorCode::BudgetExceeded))
        );
        assert_eq!(
            transport
                .post_json(
                    b"{}".to_vec(),
                    LIMITS,
                    Instant::now() + Duration::from_millis(200)
                )
                .await,
            Err(HttpError::Exchange(ErrorCode::Timeout))
        );
        server.abort();
    });
}

#[test]
fn endpoint_rejects_plaintext_off_loopback_and_embedded_credentials() {
    for endpoint in [
        "http://example.test/inference",
        "https://synthetic-user:synthetic-password@example.test/inference",
        "https://example.test/inference?synthetic-query",
    ] {
        assert!(matches!(
            HttpTransport::new(endpoint),
            Err(ErrorCode::SecurityViolation)
        ));
    }
}
