use crate::common;

use std::{
    convert::Infallible,
    future::pending,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use bytes::Bytes;
use common::{IO_TIMEOUT, TestServer, gateway_settings, node_config, spawn_gateway, test_client};
use estuary::{
    Gateway,
    config::{ModelCapabilityConfig, NodeConfig},
};
use futures_util::stream;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};

fn node(
    id: &str,
    upstream: &TestServer,
    models: impl IntoIterator<Item = (&'static str, &'static str)>,
) -> NodeConfig {
    node_config(id, &upstream.base_url, models)
}

#[tokio::test]
async fn models_are_openai_shaped_sorted_and_deduplicated() {
    let upstream = TestServer::spawn(Router::new()).await;
    let gateway = spawn_gateway(vec![
        node(
            "node-b",
            &upstream,
            [("public-b", "internal-b"), ("shared", "shared-b")],
        ),
        node(
            "node-a",
            &upstream,
            [("public-a", "internal-a"), ("shared", "shared-a")],
        ),
    ])
    .await;

    let response = test_client()
        .get(gateway.url("/v1/models"))
        .send()
        .await
        .expect("models response");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.expect("models JSON");
    assert_eq!(
        body,
        json!({
            "object": "list",
            "data": [
                {"id": "public-a", "object": "model", "created": 0, "owned_by": "estuary"},
                {"id": "public-b", "object": "model", "created": 0, "owned_by": "estuary"},
                {"id": "shared", "object": "model", "created": 0, "owned_by": "estuary"}
            ]
        })
    );

    let response = test_client()
        .get(gateway.url("/v1/models/public-a"))
        .send()
        .await
        .expect("model response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.expect("model JSON"),
        json!({
            "id": "public-a",
            "object": "model",
            "created": 0,
            "owned_by": "estuary"
        })
    );
}

struct CapturedRequest {
    headers: HeaderMap,
    body: Bytes,
}

async fn capture_request(
    State(sender): State<mpsc::UnboundedSender<CapturedRequest>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    sender
        .send(CapturedRequest { headers, body })
        .expect("capture request");
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"id":"chatcmpl_1","object":"chat.completion","model":"internal-model","choices":[],"vendor_response":{"kept":true}}"#,
        ))
        .expect("upstream response")
}

#[tokio::test]
async fn maps_model_preserves_unknown_fields_and_replaces_credentials() {
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let upstream = TestServer::spawn(
        Router::new()
            .route("/v1/chat/completions", post(capture_request))
            .with_state(sender),
    )
    .await;
    let mut upstream_node = node("only-node", &upstream, [("public-model", "internal-model")]);
    upstream_node.api_key = Some("upstream-secret".to_owned());
    let gateway = spawn_gateway(vec![upstream_node]).await;
    let request = json!({
        "model": "public-model",
        "system": [
            {"type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.220.8a5; cc_entrypoint=sdk-cli;"},
            {"type": "text", "text": "Keep this system instruction", "cache_control": {"type": "ephemeral"}}
        ],
        "messages": [
            {"role": "system", "content": "x-anthropic-billing-header: cc_version=2.1.219.7f1; cc_entrypoint=cli;"},
            {"role": "user", "content": "hello", "vendor_part": 17}
        ],
        "vendor_extension": {"nested": [true, null, {"answer": 42}]}
    });

    let response = test_client()
        .post(gateway.url("/v1/chat/completions"))
        .header(CONTENT_TYPE, "application/json")
        .header("authorization", "Bearer client-secret")
        .header("openai-organization", "client-org")
        .header("openai-project", "client-project")
        .header("x-api-key", "client-provider-key")
        .header("openai-beta", "responses=v1")
        .json(&request)
        .send()
        .await
        .expect("gateway response");
    assert_eq!(response.status(), StatusCode::OK);
    let response_body: Value = response.json().await.expect("response JSON");
    assert_eq!(response_body["vendor_response"]["kept"], true);

    let captured = timeout(IO_TIMEOUT, receiver.recv())
        .await
        .expect("upstream request timeout")
        .expect("upstream request missing");
    assert_eq!(
        captured
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok()),
        Some("Bearer upstream-secret")
    );
    assert!(!captured.headers.contains_key("openai-organization"));
    assert!(!captured.headers.contains_key("openai-project"));
    assert!(!captured.headers.contains_key("x-api-key"));
    assert!(!captured.headers.contains_key("anthropic-version"));
    assert_eq!(
        captured
            .headers
            .get("openai-beta")
            .and_then(|value| value.to_str().ok()),
        Some("responses=v1")
    );
    assert!(captured.headers.contains_key("x-gateway-request-id"));

    let upstream_body: Value = serde_json::from_slice(&captured.body).expect("upstream JSON");
    assert_eq!(upstream_body["model"], "internal-model");
    assert_eq!(upstream_body["messages"].as_array().unwrap().len(), 1);
    assert_eq!(upstream_body["messages"][0]["vendor_part"], 17);
    assert_eq!(upstream_body["system"].as_array().unwrap().len(), 1);
    assert_eq!(
        upstream_body["system"][0]["text"],
        "Keep this system instruction"
    );
    assert_eq!(
        upstream_body["vendor_extension"],
        request["vendor_extension"]
    );
}

#[tokio::test]
async fn text_only_model_omits_openai_images_before_forwarding() {
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let upstream = TestServer::spawn(
        Router::new()
            .route("/v1/chat/completions", post(capture_request))
            .with_state(sender),
    )
    .await;
    let mut upstream_node = node(
        "text-only-node",
        &upstream,
        [("text-model", "internal-model")],
    );
    upstream_node.model_capabilities.insert(
        "text-model".to_owned(),
        ModelCapabilityConfig { multimodal: false },
    );
    let gateway = spawn_gateway(vec![upstream_node]).await;

    let response = test_client()
        .post(gateway.url("/v1/chat/completions"))
        .json(&json!({
            "model": "text-model",
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "describe this"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,private-image"}}
            ]}]
        }))
        .send()
        .await
        .expect("gateway response");
    assert_eq!(response.status(), StatusCode::OK);

    let captured = timeout(IO_TIMEOUT, receiver.recv())
        .await
        .expect("upstream request timeout")
        .expect("upstream request missing");
    let body: Value = serde_json::from_slice(&captured.body).expect("upstream JSON");
    let serialized = body.to_string();
    assert!(!serialized.contains("private-image"));
    assert_eq!(body["messages"][0]["content"][1]["type"], "text");
    assert!(
        body["messages"][0]["content"][1]["text"]
            .as_str()
            .unwrap()
            .contains("text-model")
    );
}

async fn converted_chat(
    State(capture): State<Arc<Mutex<Vec<Value>>>>,
    Json(body): Json<Value>,
) -> Response {
    capture.lock().unwrap().push(body.clone());
    let message = json!({"role":"assistant","content":"hello","reasoning_content":"plan"});
    let usage = json!({"prompt_tokens":1000,"prompt_tokens_details":{"cached_tokens":880},"completion_tokens":7});
    if body["stream"] == true {
        let delta = json!({"choices":[{"index":0,"delta":message,"finish_reason":"stop"}]});
        Response::builder()
            .header(CONTENT_TYPE, "text/event-stream")
            .body(Body::from(format!(
                "data: {delta}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"choices":[],"usage":usage})
            )))
            .unwrap()
    } else {
        Json(json!({"id":"upstream","choices":[{"index":0,"message":message,"finish_reason":"stop"}],"usage":usage})).into_response()
    }
}

#[tokio::test]
async fn all_client_protocols_use_chat_for_every_model() {
    let capture = Arc::new(Mutex::new(Vec::<Value>::new()));
    let upstream = TestServer::spawn(
        Router::new()
            .route("/v1/chat/completions", post(converted_chat))
            .with_state(capture.clone()),
    )
    .await;
    for model in ["qwen-generic", "deepseek-generic"] {
        let config = node("n", &upstream, [("public", model)]);
        let gateway = spawn_gateway(vec![config]).await;
        for endpoint in ["messages", "responses", "chat/completions"] {
            for streaming in [false, true] {
                let mut body = json!({"model":"public","stream":streaming});
                if endpoint == "responses" {
                    body["input"] = "hello".into();
                    body["reasoning"] = json!({"effort":"medium"});
                } else {
                    body["messages"] = json!([{"role":"user","content":"hello"}]);
                    if endpoint == "messages" {
                        body["max_tokens"] = 32.into();
                        body["thinking"] = json!({"type":"enabled","budget_tokens":16});
                    }
                }
                let response = test_client()
                    .post(gateway.url(&format!("/v1/{endpoint}")))
                    .json(&body)
                    .send()
                    .await
                    .unwrap();
                let status = response.status();
                let text = response.text().await.unwrap();
                assert_eq!(status, StatusCode::OK, "{text}");
                if streaming {
                    assert!(
                        text.contains(match endpoint {
                            "messages" => "message_stop",
                            "responses" => "response.completed",
                            _ => "[DONE]",
                        }),
                        "{text}"
                    );
                } else {
                    let value: Value = serde_json::from_str(&text).unwrap();
                    if endpoint == "messages" {
                        assert_eq!(value["usage"]["input_tokens"], 120);
                        assert_eq!(value["usage"]["cache_read_input_tokens"], 880);
                    } else if endpoint == "responses" {
                        assert_eq!(value["usage"]["input_tokens"], 1000);
                        assert_eq!(value["usage"]["input_tokens_details"]["cached_tokens"], 880);
                    }
                }
                let captured = capture.lock().unwrap().last().unwrap().clone();
                assert_eq!(captured["model"], model);
                assert!(captured["messages"].is_array());
                assert!(captured.get("input").is_none());
            }
        }
    }
}

#[tokio::test]
async fn message_count_tokens_renders_chat_without_inference() {
    let upstream = TestServer::spawn(Router::new().route(
        "/v1/chat/completions/render",
        post(|Json(body): Json<Value>| async move {
            assert_eq!(body["model"], "upstream");
            assert_eq!(body["messages"][0]["content"], "hello");
            assert_eq!(body["return_mm_kwargs"], false);
            Json(json!({"token_ids":[1,2,3,4]}))
        }),
    ))
    .await;
    let gateway = spawn_gateway(vec![node("n", &upstream, [("public", "upstream")])]).await;
    let response = test_client()
        .post(gateway.url("/v1/messages/count_tokens"))
        .json(&json!({"model":"public","messages":[{"role":"user","content":"hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"input_tokens":4})
    );
}

#[tokio::test]
async fn messages_validation_errors_keep_the_client_envelope() {
    let gateway = spawn_gateway(vec![]).await;
    let response = test_client()
        .post(gateway.url("/v1/messages"))
        .json(&json!({"model":"m","messages":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(response.json::<Value>().await.unwrap()["type"], "error");
}

static CHAT_SSE: &[u8] = b": upstream comment\r\n\r\ndata: { \"id\": \"chatcmpl_1\", \"object\": \"chat.completion.chunk\", \"vendor\": [1,2], \"choices\": [{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}] }\r\n\r\ndata: [DONE]\r\n\r\n";

async fn chat_sse() -> Response {
    let chunks = vec![
        Bytes::from_static(&CHAT_SSE[..7]),
        Bytes::from_static(&CHAT_SSE[7..71]),
        Bytes::from_static(&CHAT_SSE[71..CHAT_SSE.len() - 3]),
        Bytes::from_static(&CHAT_SSE[CHAT_SSE.len() - 3..]),
    ];
    let body = Body::from_stream(stream::iter(chunks.into_iter().map(Ok::<_, Infallible>)));
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header("cache-control", "no-cache")
        .header("x-request-id", "upstream-request-1")
        .body(body)
        .expect("SSE response")
}

#[tokio::test]
async fn chat_sse_bytes_are_forwarded_unchanged() {
    let upstream =
        TestServer::spawn(Router::new().route("/v1/chat/completions", post(chat_sse))).await;
    let gateway = spawn_gateway(vec![node(
        "sse-node",
        &upstream,
        [("chat-model", "chat-model")],
    )])
    .await;

    let response = test_client()
        .post(gateway.url("/v1/chat/completions"))
        .json(&json!({
            "model": "chat-model",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": true
        }))
        .send()
        .await
        .expect("SSE response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(
        response
            .headers()
            .get("x-upstream-request-id")
            .and_then(|value| value.to_str().ok()),
        Some("upstream-request-1")
    );
    assert_eq!(
        response
            .headers()
            .get("x-accel-buffering")
            .and_then(|value| value.to_str().ok()),
        Some("no")
    );
    assert_eq!(response.bytes().await.expect("SSE body").as_ref(), CHAT_SSE);
}

#[tokio::test]
async fn oversized_request_returns_openai_413_with_request_id() {
    let upstream = TestServer::spawn(Router::new()).await;
    let mut settings = gateway_settings(vec![node(
        "unused-node",
        &upstream,
        [("chat-model", "chat-model")],
    )]);
    settings.server.max_request_body_bytes = 128;
    let gateway = Gateway::build(settings).expect("build limited gateway");
    let gateway = TestServer::spawn(gateway.public_router()).await;

    let response = test_client()
        .post(gateway.url("/v1/chat/completions"))
        .json(&json!({
            "model": "chat-model",
            "messages": [{"role": "user", "content": "x".repeat(512)}]
        }))
        .send()
        .await
        .expect("oversized response");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(
        response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("application/json"))
    );
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .expect("413 x-request-id");
    assert_ne!(request_id, "");

    let body: Value = response.json().await.expect("413 OpenAI error JSON");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "request_too_large");
    assert_eq!(body["error"]["param"], Value::Null);
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|message| !message.is_empty())
    );
}

#[tokio::test]
async fn stateful_responses_parameters_return_openai_400() {
    let upstream = TestServer::spawn(Router::new()).await;
    let gateway = spawn_gateway(vec![node(
        "unused-node",
        &upstream,
        [("responses-model", "responses-model")],
    )])
    .await;

    for request in [
        json!({"model": "responses-model", "input": "hello", "background": true}),
        json!({
            "model": "responses-model",
            "input": "hello",
            "previous_response_id": "resp_previous"
        }),
    ] {
        let response = test_client()
            .post(gateway.url("/v1/responses"))
            .json(&request)
            .send()
            .await
            .expect("stateful Responses rejection");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(response.headers().contains_key("x-request-id"));
        let body: Value = response.json().await.expect("OpenAI error JSON");
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert_eq!(body["error"]["code"], "unsupported_feature");
        assert_eq!(body["error"]["param"], Value::Null);
    }
}

static OPENAI_ERROR: &[u8] = br#"{ "error": { "message": "slow down", "type": "rate_limit_error", "param": null, "code": "rate_limit_exceeded", "vendor": true } }"#;

async fn valid_openai_error() -> Response {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header(CONTENT_TYPE, "application/json")
        .header("retry-after", "7")
        .header("x-request-id", "upstream-error-request")
        .body(Body::from(OPENAI_ERROR))
        .expect("error response")
}

#[tokio::test]
async fn valid_upstream_openai_error_is_forwarded() {
    let upstream =
        TestServer::spawn(Router::new().route("/v1/chat/completions", post(valid_openai_error)))
            .await;
    let gateway = spawn_gateway(vec![node(
        "error-node",
        &upstream,
        [("chat-model", "chat-model")],
    )])
    .await;

    let response = test_client()
        .post(gateway.url("/v1/chat/completions"))
        .json(&json!({
            "model": "chat-model",
            "messages": [{"role": "user", "content": "hello"}]
        }))
        .send()
        .await
        .expect("error response");
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok()),
        Some("7")
    );
    assert_eq!(
        response.bytes().await.expect("error body").as_ref(),
        OPENAI_ERROR
    );
}

async fn fixed_length_success() -> Response {
    const BODY: &str = r#"{"id":"chatcmpl_fixed","object":"chat.completion","model":"internal-model","choices":[],"usage":{"prompt_tokens":42,"completion_tokens":7,"prompt_tokens_details":{"cached_tokens":32}}}"#;
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/json")
        .header("content-length", BODY.len())
        .body(Body::from(BODY))
        .expect("fixed-length response")
}

#[tokio::test]
async fn complete_content_length_body_is_not_counted_as_cancelled() {
    let upstream =
        TestServer::spawn(Router::new().route("/v1/chat/completions", post(fixed_length_success)))
            .await;
    let gateway = Gateway::build(gateway_settings(vec![node(
        "fixed-length-node",
        &upstream,
        [("public-model", "internal-model")],
    )]))
    .expect("build gateway");
    let public = TestServer::spawn(gateway.public_router()).await;
    let admin = TestServer::spawn(gateway.admin_router()).await;

    let response = test_client()
        .post(public.url("/v1/chat/completions"))
        .json(&json!({
            "model": "public-model",
            "messages": [{"role": "user", "content": "hello"}]
        }))
        .send()
        .await
        .expect("fixed-length gateway response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.expect("fixed-length JSON")["id"],
        "chatcmpl_fixed"
    );

    let metrics = test_client()
        .get(admin.url("/metrics"))
        .send()
        .await
        .expect("metrics response")
        .text()
        .await
        .expect("metrics body");
    assert!(!metrics.contains("estuary_stream_cancellations_total{node=\"fixed-length-node\"}"));
    assert!(metrics.contains("estuary_node_active{node=\"fixed-length-node\"} 0"));
    assert!(metrics.contains("estuary_inference_input_tokens_sum 42"));
    assert!(metrics.contains("estuary_inference_cached_tokens_sum 32"));
    assert!(metrics.contains("estuary_inference_output_tokens_sum 7"));
}

async fn read_metrics(admin: &TestServer) -> String {
    test_client()
        .get(admin.url("/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

async fn receive_exact(response: &mut reqwest::Response, expected: &[u8]) -> Vec<u8> {
    timeout(IO_TIMEOUT, async {
        let mut received = Vec::new();
        while received.len() < expected.len() {
            received
                .extend_from_slice(&response.chunk().await.unwrap().expect("stream ended early"));
        }
        assert_eq!(received, expected);
        received
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn stream_observation_preserves_bytes_and_transitions_prefill_at_real_output() {
    const ROLE: &[u8] =
        b": ping\r\n\r\ndata: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\r\n\r\n";
    const TEXT: &[u8] = b"data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\r\n\r\n";
    const USAGE: &[u8] = b"data: {\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":7,\"prompt_tokens_details\":{\"cached_tokens\":80}}}\n\ndata: [DONE]\n\n";
    let (sender, receiver) = mpsc::channel::<Bytes>(4);
    let receiver = Arc::new(Mutex::new(Some(receiver)));
    let upstream = TestServer::spawn(Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let receiver = receiver.lock().unwrap().take().unwrap();
            async move {
                Response::builder()
                    .header(CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(stream::unfold(
                        receiver,
                        |mut receiver| async {
                            receiver
                                .recv()
                                .await
                                .map(|bytes| (Ok::<_, Infallible>(bytes), receiver))
                        },
                    )))
                    .unwrap()
            }
        }),
    ))
    .await;
    let gateway = Gateway::build(gateway_settings(vec![node(
        "observed",
        &upstream,
        [("model", "model")],
    )]))
    .unwrap();
    let public = TestServer::spawn(gateway.public_router()).await;
    let admin = TestServer::spawn(gateway.admin_router()).await;
    sender.send(Bytes::from_static(ROLE)).await.unwrap();
    let mut response = test_client().post(public.url("/v1/chat/completions"))
        .json(&json!({"model":"model","stream":true,"messages":[{"role":"user","content":"x".repeat(4_096)}]}))
        .send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut forwarded = receive_exact(&mut response, ROLE).await;
    let before = read_metrics(&admin).await;
    assert!(before.contains("estuary_upstream_first_token_duration_seconds_count 0"));
    assert!(before.contains("estuary_node_pending_decode_tokens{node=\"observed\"} 256"));
    assert!(!before.contains("estuary_node_pending_prefill_tokens{node=\"observed\"} 0"));

    sender.send(Bytes::from_static(TEXT)).await.unwrap();
    forwarded.extend(receive_exact(&mut response, TEXT).await);
    let during = read_metrics(&admin).await;
    assert!(during.contains("estuary_upstream_first_token_duration_seconds_count 1"));
    assert!(during.contains("estuary_node_pending_prefill_tokens{node=\"observed\"} 0"));
    assert!(during.contains("estuary_node_active{node=\"observed\"} 1"));
    sender.send(Bytes::from_static(USAGE)).await.unwrap();
    drop(sender);
    forwarded.extend(
        timeout(IO_TIMEOUT, response.bytes())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(forwarded, [ROLE, TEXT, USAGE].concat());
    let after = read_metrics(&admin).await;
    assert!(after.contains("estuary_node_pending_decode_tokens{node=\"observed\"} 0"));
    assert!(after.contains("estuary_node_active{node=\"observed\"} 0"));
    assert!(after.contains("estuary_inference_input_tokens_sum 100"));
    assert!(after.contains("estuary_inference_cached_tokens_sum 80"));
    assert!(after.contains("estuary_inference_output_tokens_sum 7"));
    assert!(after.contains("estuary_upstream_first_token_duration_seconds_count 1"));
}

#[derive(Clone)]
struct FirstStreamState {
    requests: Arc<AtomicUsize>,
}

fn successful_followup() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"id":"chatcmpl_followup","object":"chat.completion","model":"internal-model","choices":[]}"#,
        ))
        .expect("follow-up response")
}

async fn first_error_body_hangs(State(state): State<FirstStreamState>) -> Response {
    if state.requests.fetch_add(1, Ordering::SeqCst) > 0 {
        return successful_followup();
    }

    let body = Body::from_stream(async_stream::stream! {
        yield Ok::<Bytes, Infallible>(Bytes::from_static(b"{\"error\":"));
        pending::<()>().await;
    });
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .header(CONTENT_TYPE, "application/json")
        .body(body)
        .expect("hanging error response")
}

#[tokio::test]
async fn hanging_error_body_times_out_and_releases_node_permit() {
    let state = FirstStreamState {
        requests: Arc::new(AtomicUsize::new(0)),
    };
    let upstream = TestServer::spawn(
        Router::new()
            .route("/v1/chat/completions", post(first_error_body_hangs))
            .with_state(state.clone()),
    )
    .await;
    let mut upstream_node = node(
        "error-body-node",
        &upstream,
        [("public-model", "internal-model")],
    );
    upstream_node.max_concurrency = 1;
    let mut settings = gateway_settings(vec![upstream_node]);
    settings.server.stream_idle_timeout_ms = 75;
    settings.server.upstream_body_timeout_ms = 500;
    let gateway = Gateway::build(settings).expect("build gateway");
    let gateway = TestServer::spawn(gateway.public_router()).await;
    let client = test_client();
    let payload = json!({
        "model": "public-model",
        "messages": [{"role": "user", "content": "hello"}]
    });

    let first = timeout(
        IO_TIMEOUT,
        client
            .post(gateway.url("/v1/chat/completions"))
            .json(&payload)
            .send(),
    )
    .await
    .expect("hanging error body did not time out")
    .expect("gateway error response");
    assert_eq!(first.status(), StatusCode::BAD_GATEWAY);
    let error: Value = first.json().await.expect("gateway error JSON");
    assert_eq!(error["error"]["code"], "invalid_upstream_response");

    let second = timeout(
        IO_TIMEOUT,
        client
            .post(gateway.url("/v1/chat/completions"))
            .json(&payload)
            .send(),
    )
    .await
    .expect("node permit was not released after error body timeout")
    .expect("follow-up response");
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(
        second.json::<Value>().await.expect("follow-up JSON")["id"],
        "chatcmpl_followup"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);
}

async fn first_body_floods(State(state): State<FirstStreamState>) -> Response {
    if state.requests.fetch_add(1, Ordering::SeqCst) > 0 {
        return successful_followup();
    }

    let body = Body::from_stream(async_stream::stream! {
        let chunk = Bytes::from(vec![b'x'; 1024 * 1024]);
        loop {
            yield Ok::<Bytes, Infallible>(chunk.clone());
            tokio::task::yield_now().await;
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/octet-stream")
        .body(body)
        .expect("continuous response")
}

#[tokio::test]
async fn unpolled_downstream_body_stalls_then_releases_node_permit() {
    let state = FirstStreamState {
        requests: Arc::new(AtomicUsize::new(0)),
    };
    let upstream = TestServer::spawn(
        Router::new()
            .route("/v1/chat/completions", post(first_body_floods))
            .with_state(state.clone()),
    )
    .await;
    let mut upstream_node = node(
        "downstream-stall-node",
        &upstream,
        [("public-model", "internal-model")],
    );
    upstream_node.max_concurrency = 1;
    let mut settings = gateway_settings(vec![upstream_node]);
    settings.server.stream_idle_timeout_ms = 1_000;
    settings.server.upstream_body_timeout_ms = 10_000;
    settings.server.downstream_stall_timeout_ms = 75;
    let gateway = Gateway::build(settings).expect("build gateway");
    let gateway = TestServer::spawn(gateway.public_router()).await;

    let payload = json!({
        "model": "public-model",
        "messages": [{"role": "user", "content": "hello"}],
        "stream": true
    })
    .to_string();
    let authority = gateway
        .base_url
        .strip_prefix("http://")
        .expect("gateway HTTP URL");
    let mut unread_client = TcpStream::connect(authority)
        .await
        .expect("connect unread downstream");
    let request = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len(),
    );
    unread_client
        .write_all(request.as_bytes())
        .await
        .expect("send unread downstream request");

    timeout(IO_TIMEOUT, async {
        while state.requests.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first upstream request was not observed");

    let followup_payload = json!({
        "model": "public-model",
        "messages": [{"role": "user", "content": "follow up"}]
    });
    let second = timeout(
        IO_TIMEOUT,
        test_client()
            .post(gateway.url("/v1/chat/completions"))
            .json(&followup_payload)
            .send(),
    )
    .await
    .expect("node permit was not released after downstream stall")
    .expect("follow-up response");
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(
        second.json::<Value>().await.expect("follow-up JSON")["id"],
        "chatcmpl_followup"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    let mut raw_response = Vec::new();
    let read_result = timeout(IO_TIMEOUT, unread_client.read_to_end(&mut raw_response))
        .await
        .expect("stalled downstream did not terminate after reading resumed");
    assert!(
        read_result.is_err() || !raw_response.ends_with(b"0\r\n\r\n"),
        "stalled downstream ended as a complete chunked response"
    );
}

async fn first_body_runs_past_deadline(State(state): State<FirstStreamState>) -> Response {
    if state.requests.fetch_add(1, Ordering::SeqCst) > 0 {
        return successful_followup();
    }

    let body = Body::from_stream(async_stream::stream! {
        loop {
            yield Ok::<Bytes, Infallible>(Bytes::from_static(b"data: tick\n\n"));
            sleep(Duration::from_millis(10)).await;
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .body(body)
        .expect("long-running response")
}

#[tokio::test]
async fn whole_body_deadline_is_observable_and_releases_node_permit() {
    let state = FirstStreamState {
        requests: Arc::new(AtomicUsize::new(0)),
    };
    let upstream = TestServer::spawn(
        Router::new()
            .route("/v1/chat/completions", post(first_body_runs_past_deadline))
            .with_state(state.clone()),
    )
    .await;
    let mut upstream_node = node(
        "body-deadline-node",
        &upstream,
        [("public-model", "internal-model")],
    );
    upstream_node.max_concurrency = 1;
    let mut settings = gateway_settings(vec![upstream_node]);
    settings.server.stream_idle_timeout_ms = 200;
    settings.server.upstream_body_timeout_ms = 250;
    settings.server.downstream_stall_timeout_ms = 1_000;
    let gateway = Gateway::build(settings).expect("build gateway");
    let gateway = TestServer::spawn(gateway.public_router()).await;
    let client = test_client();
    let payload = json!({
        "model": "public-model",
        "messages": [{"role": "user", "content": "hello"}],
        "stream": true
    });

    let mut first = client
        .post(gateway.url("/v1/chat/completions"))
        .json(&payload)
        .send()
        .await
        .expect("streaming response");
    assert_eq!(first.status(), StatusCode::OK);
    let mut received = 0usize;
    let body_result = timeout(IO_TIMEOUT, async {
        loop {
            match first.chunk().await {
                Ok(Some(chunk)) => received += chunk.len(),
                Ok(None) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    })
    .await
    .expect("whole body deadline did not terminate the response");
    assert!(body_result.is_err(), "body deadline ended as a clean EOF");
    assert!(received > 0, "upstream produced no bytes before deadline");
    drop(first);

    let second = timeout(
        IO_TIMEOUT,
        client
            .post(gateway.url("/v1/chat/completions"))
            .json(&payload)
            .send(),
    )
    .await
    .expect("node permit was not released after whole body deadline")
    .expect("follow-up response");
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(
        second.json::<Value>().await.expect("follow-up JSON")["id"],
        "chatcmpl_followup"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);
}

#[derive(Clone)]
struct HangingState {
    requests: Arc<AtomicUsize>,
    dropped: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

struct DropSignal(Option<oneshot::Sender<()>>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

async fn first_response_hangs(State(state): State<HangingState>) -> Response {
    let request = state.requests.fetch_add(1, Ordering::SeqCst);
    if request > 0 {
        return Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"id":"chatcmpl_2","object":"chat.completion","model":"internal-model","choices":[]}"#,
            ))
            .expect("second response");
    }

    let signal = state.dropped.lock().expect("drop signal lock").take();
    let body = Body::from_stream(async_stream::stream! {
        let _signal = DropSignal(signal);
        yield Ok::<Bytes, Infallible>(Bytes::from_static(
            b"data: {\"id\":\"chatcmpl_hanging\",\"object\":\"chat.completion.chunk\",\"choices\":[]}\n\n",
        ));
        pending::<()>().await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .body(body)
        .expect("hanging response")
}

#[tokio::test]
async fn dropping_downstream_body_releases_node_permit() {
    let (dropped_sender, dropped_receiver) = oneshot::channel();
    let state = HangingState {
        requests: Arc::new(AtomicUsize::new(0)),
        dropped: Arc::new(Mutex::new(Some(dropped_sender))),
    };
    let upstream = TestServer::spawn(
        Router::new()
            .route("/v1/chat/completions", post(first_response_hangs))
            .with_state(state.clone()),
    )
    .await;
    let mut upstream_node = node(
        "single-slot-node",
        &upstream,
        [("public-model", "internal-model")],
    );
    upstream_node.max_concurrency = 1;
    let gateway = spawn_gateway(vec![upstream_node]).await;
    let client = test_client();
    let payload = json!({
        "model": "public-model",
        "messages": [{"role": "user", "content": "hello"}],
        "stream": true
    });

    let mut first = client
        .post(gateway.url("/v1/chat/completions"))
        .json(&payload)
        .send()
        .await
        .expect("first response");
    let first_chunk = timeout(IO_TIMEOUT, first.chunk())
        .await
        .expect("first chunk timeout")
        .expect("first chunk error")
        .expect("first chunk missing");
    assert!(first_chunk.starts_with(b"data:"));
    drop(first);

    timeout(IO_TIMEOUT, dropped_receiver)
        .await
        .expect("upstream body was not cancelled")
        .expect("drop signal sender disappeared");

    let second = timeout(
        IO_TIMEOUT,
        client
            .post(gateway.url("/v1/chat/completions"))
            .json(&payload)
            .send(),
    )
    .await
    .expect("second request remained queued")
    .expect("second response");
    assert_eq!(second.status(), StatusCode::OK);
    let body: Value = timeout(IO_TIMEOUT, second.json())
        .await
        .expect("second body timeout")
        .expect("second body JSON");
    assert_eq!(body["id"], "chatcmpl_2");
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn admin_drain_and_resume_change_readiness() {
    let upstream = TestServer::spawn(Router::new()).await;
    let gateway = Gateway::build(gateway_settings(vec![node(
        "drainable",
        &upstream,
        [("model", "model")],
    )]))
    .expect("build gateway");
    let admin = TestServer::spawn(gateway.admin_router()).await;
    let client = test_client();

    let drained = client
        .put(admin.url("/admin/nodes/drainable/drain"))
        .send()
        .await
        .expect("drain response");
    assert_eq!(drained.status(), StatusCode::OK);
    let drained: Value = drained.json().await.expect("drain JSON");
    assert_eq!(drained["lifecycle"], "draining");
    assert_eq!(drained["drained"], true);
    assert_eq!(drained["revision"], 2);
    let persisted: Value = client
        .get(admin.url("/admin/api/nodes/drainable"))
        .send()
        .await
        .expect("load drained node")
        .json()
        .await
        .expect("node JSON");
    assert_eq!(persisted["config"]["draining"], true);
    assert_eq!(persisted["revision"], drained["revision"]);

    let readiness = client
        .get(admin.url("/health/ready"))
        .send()
        .await
        .expect("readiness response");
    assert_eq!(readiness.status(), StatusCode::SERVICE_UNAVAILABLE);

    let resumed = client
        .delete(admin.url("/admin/nodes/drainable/drain"))
        .send()
        .await
        .expect("resume response");
    assert_eq!(resumed.status(), StatusCode::OK);
    let resumed: Value = resumed.json().await.expect("resume JSON");
    assert_eq!(resumed["lifecycle"], "serving");
    assert_eq!(resumed["routable"], true);
    assert_eq!(resumed["revision"], 3);
    let persisted: Value = client
        .get(admin.url("/admin/api/nodes/drainable"))
        .send()
        .await
        .expect("load resumed node")
        .json()
        .await
        .expect("node JSON");
    assert_eq!(persisted["config"]["draining"], false);
    assert_eq!(persisted["revision"], resumed["revision"]);
}

#[tokio::test]
async fn non_streaming_body_failure_retries_before_downstream_commit() {
    let broken_requests = Arc::new(AtomicUsize::new(0));
    let broken_counter = Arc::clone(&broken_requests);
    let broken = TestServer::spawn(Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let broken_counter = Arc::clone(&broken_counter);
            async move {
                broken_counter.fetch_add(1, Ordering::SeqCst);
                let chunks = async_stream::stream! {
                    yield Ok::<_, io::Error>(Bytes::from_static(b"{\"partial\":"));
                    sleep(Duration::from_millis(20)).await;
                    yield Err(io::Error::other("truncated upstream body"));
                };
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from_stream(chunks))
                    .unwrap()
            }
        }),
    ))
    .await;
    let fallback_requests = Arc::new(AtomicUsize::new(0));
    let fallback_counter = Arc::clone(&fallback_requests);
    let fallback = TestServer::spawn(Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let fallback_counter = Arc::clone(&fallback_counter);
            async move {
                fallback_counter.fetch_add(1, Ordering::SeqCst);
                Json(json!({
                    "id": "chatcmpl_fallback",
                    "object": "chat.completion",
                    "choices": []
                }))
            }
        }),
    ))
    .await;
    let mut settings = gateway_settings(vec![
        node("broken", &broken, [("model", "model")]),
        node("fallback", &fallback, [("model", "model")]),
    ]);
    settings.retry.max_attempts = 2;
    let gateway = TestServer::spawn(
        Gateway::build(settings)
            .expect("build gateway")
            .public_router(),
    )
    .await;

    let response = test_client()
        .post(gateway.url("/v1/chat/completions"))
        .json(&json!({
            "model": "model",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": false
        }))
        .send()
        .await
        .expect("gateway response");
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.expect("complete fallback JSON");
    assert_eq!(body["id"], "chatcmpl_fallback");
    assert_eq!(broken_requests.load(Ordering::SeqCst), 1);
    assert_eq!(fallback_requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn streaming_body_failure_never_switches_nodes_after_headers() {
    let broken = TestServer::spawn(Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            let chunks = async_stream::stream! {
                yield Ok::<_, io::Error>(Bytes::from_static(b"data: {\"partial\":true}\n\n"));
                sleep(Duration::from_millis(20)).await;
                yield Err(io::Error::other("stream failed"));
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(chunks))
                .unwrap()
        }),
    ))
    .await;
    let fallback_requests = Arc::new(AtomicUsize::new(0));
    let fallback_counter = Arc::clone(&fallback_requests);
    let fallback = TestServer::spawn(Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let fallback_counter = Arc::clone(&fallback_counter);
            async move {
                fallback_counter.fetch_add(1, Ordering::SeqCst);
                "data: [DONE]\n\n"
            }
        }),
    ))
    .await;
    let mut settings = gateway_settings(vec![
        node("broken", &broken, [("model", "model")]),
        node("fallback", &fallback, [("model", "model")]),
    ]);
    settings.retry.max_attempts = 2;
    let gateway = TestServer::spawn(
        Gateway::build(settings)
            .expect("build gateway")
            .public_router(),
    )
    .await;

    let response = test_client()
        .post(gateway.url("/v1/chat/completions"))
        .json(&json!({
            "model": "model",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": true
        }))
        .send()
        .await
        .expect("streaming response headers");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.bytes().await.is_err());
    assert_eq!(fallback_requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn responses_does_not_leak_anthropic_upstream_error_envelopes() {
    async fn upstream_error(Json(body): Json<Value>) -> Response {
        assert_eq!(body["model"], "upstream-chat");
        assert!(body["messages"].is_array() || body["input"].is_string());
        Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(CONTENT_TYPE, "application/json")
            .header("retry-after", "2")
            .body(Body::from(
                json!({"type":"error", "error":{"type":"rate_limit_error", "message":"upstream is busy"}, "request_id":"anthropic-request"}).to_string(),
            ))
            .unwrap()
    }
    let upstream =
        TestServer::spawn(Router::new().route("/v1/chat/completions", post(upstream_error))).await;
    let config = node("openai", &upstream, [("public-chat", "upstream-chat")]);
    let gateway = spawn_gateway(vec![config]).await;
    for streaming in [false, true] {
        let response = test_client()
            .post(gateway.url("/v1/responses"))
            .header("user-agent", "codex_cli_rs/1.0")
            .json(&json!({"model":"public-chat", "input":"hello", "stream":streaming}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "2");
        let body: Value = response.json().await.unwrap();
        assert!(
            body.get("type").is_none(),
            "Responses received Anthropic envelope: {body}"
        );
        assert!(body.get("request_id").is_none());
        assert_eq!(body["error"]["message"], "upstream is busy");
        assert_eq!(body["error"]["type"], "rate_limit_error");
        assert_eq!(body["error"]["code"], "rate_limit_error");
        assert!(body["error"]["param"].is_null());

        let response = test_client()
            .post(gateway.url("/v1/messages"))
            .json(&json!({"model":"public-chat", "max_tokens":32,
                          "messages":[{"role":"user","content":"hello"}], "stream":streaming}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "2");
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "rate_limit_error");
        assert_eq!(body["error"]["message"], "upstream is busy");
    }
}

#[tokio::test]
async fn retired_model_family_does_not_override_chat_conversion() {
    let upstream = TestServer::spawn(Router::new().route(
        "/v1/chat/completions",
        post(|Json(body): Json<Value>| async move {
            assert_eq!(body["model"], "generic-upstream");
            assert_eq!(body["messages"][0]["content"], "hello");
            Json(json!({"choices":[{"message":{"content":"hello"},"finish_reason":"stop"}]}))
        }),
    ))
    .await;
    let config = node("openai", &upstream, [("public-chat", "generic-upstream")]);
    let mut legacy = serde_json::to_value(config).unwrap();
    legacy["model_capabilities"] = json!({"public-chat":{"family":"deepseek","multimodal":false}});
    let config: NodeConfig = serde_json::from_value(legacy).unwrap();
    let gateway = spawn_gateway(vec![config]).await;
    let response = test_client()
        .post(gateway.url("/v1/responses"))
        .header("user-agent", "claude-code/1.0")
        .json(&json!({"model":"public-chat", "input":"hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap()["output"][0]["content"][0]["text"],
        "hello"
    );
}

#[tokio::test]
async fn message_count_tokens_does_not_reserve_generation_workload() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let upstream = TestServer::spawn(Router::new().route(
        "/v1/chat/completions/render",
        post({
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            move || {
                let started = Arc::clone(&started);
                let release = Arc::clone(&release);
                async move {
                    started.notify_one();
                    release.notified().await;
                    Json(json!({"token_ids": [1, 2, 3, 4]}))
                }
            }
        }),
    ))
    .await;
    let gateway = Gateway::build(gateway_settings(vec![node(
        "n",
        &upstream,
        [("public", "upstream")],
    )]))
    .expect("build gateway");
    let public = TestServer::spawn(gateway.public_router()).await;
    let admin = TestServer::spawn(gateway.admin_router()).await;
    let client = test_client();

    let count_task = tokio::spawn({
        let client = client.clone();
        let url = public.url("/v1/messages/count_tokens");
        async move {
            client
                .post(url)
                .json(&json!({
                    "model": "public",
                    "messages": [{"role": "user", "content": "x".repeat(4_096)}]
                }))
                .send()
                .await
                .unwrap()
        }
    });

    timeout(IO_TIMEOUT, started.notified())
        .await
        .expect("count_tokens request should reach upstream");
    let nodes: Value = client
        .get(admin.url("/admin/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let runtime = &nodes["nodes"][0];
    assert_eq!(runtime["active"], 1);
    assert_eq!(runtime["pending_prefill_tokens"], 0);
    assert_eq!(runtime["pending_decode_tokens"], 0);

    release.notify_one();
    let response = timeout(IO_TIMEOUT, count_task).await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn configured_4xx_retry_status_does_not_record_success_after_overload() {
    let upstream = TestServer::spawn(Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                StatusCode::REQUEST_TIMEOUT,
                Json(json!({"error": {"message": "slow client", "type": "timeout"}})),
            )
        }),
    ))
    .await;
    let mut settings = gateway_settings(vec![node("n", &upstream, [("public", "upstream")])]);
    settings.retry.max_attempts = 1;
    settings.retry.statuses = vec![408];
    let gateway = Gateway::build(settings).expect("build gateway");
    let public = TestServer::spawn(gateway.public_router()).await;
    let admin = TestServer::spawn(gateway.admin_router()).await;
    let client = test_client();

    let response = client
        .post(public.url("/v1/chat/completions"))
        .json(&json!({"model": "public", "messages": [{"role": "user", "content": "hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);

    let nodes: Value = client
        .get(admin.url("/admin/nodes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let error_ewma = nodes["nodes"][0]["error_ewma"].as_f64().unwrap();
    assert!(
        (error_ewma - 0.1).abs() < 1e-6,
        "408 configured as retryable should keep overload error_ewma (0.1), got {error_ewma}"
    );
    assert_eq!(nodes["nodes"][0]["latency_ewma_ms"].as_f64().unwrap(), 0.0);
}
