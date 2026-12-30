use super::kv_events::*;
use super::monitor::*;
use super::tokenization::*;
use crate::{
    kv_cache::{BlockHash, CacheMutation, ExactCacheDirectory},
    prefix::PrefixDirectory,
};
use rmpv::Value;
use std::{
    collections::HashMap,
    sync::atomic::{AtomicUsize, Ordering},
};
use zeromq::{Socket, SocketSend, ZmqMessage};

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use rmpv::encode::write_value;
use serde_json::json;
use tokio::{net::TcpListener, task::JoinHandle};
use zeromq::PubSocket;

use super::*;
use crate::config::{HealthConfig, NodeConfig, PrefixConfig, ProviderConfig, VllmKvEventsConfig};

fn test_client() -> Client {
    crate::ensure_crypto_provider();
    // Local test servers must not depend on the host proxy configuration.
    Client::builder().no_proxy().build().unwrap()
}

async fn management_server(version: &'static str) -> (String, JoinHandle<()>) {
    let router = Router::new()
        .route(
            "/version",
            get(move || async move { json!({"version": version}).to_string() }),
        )
        .route(
            "/metrics",
            get(|| async {
                "# TYPE vllm:num_requests_running gauge\n\
                 vllm:num_requests_running 2\n\
                 # TYPE vllm:num_requests_waiting gauge\n\
                 vllm:num_requests_waiting 3\n\
                 # TYPE vllm:kv_cache_usage_perc gauge\n\
                 vllm:kv_cache_usage_perc 0.5\n"
            }),
        )
        .route(
            "/tokenize",
            post(|| async { axum::Json(json!({"tokens": [1, 2, 3]})) }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{address}"), handle)
}

async fn counted_tokenize(
    State((calls, success, delay)): State<(Arc<AtomicUsize>, bool, Duration)>,
) -> Response {
    calls.fetch_add(1, Ordering::Relaxed);
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    if success {
        Json(json!({"tokens": [1, 2, 3]})).into_response()
    } else {
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    }
}

async fn tokenize_server(
    success: bool,
    delay: Duration,
) -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route("/tokenize", post(counted_tokenize))
        .with_state((Arc::clone(&calls), success, delay));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{address}"), calls, handle)
}

#[test]
fn tokenization_lru_access_log_remains_bounded_on_hot_hits() {
    let mut cache = TokenizationCache::new(4);
    let key = [7; 32];
    cache.insert(key, Arc::from([1, 2, 3]));
    for _ in 0..10_000 {
        assert_eq!(cache.get(&key).as_deref(), Some(&[1, 2, 3][..]));
    }
    assert_eq!(cache.values.len(), 1);
    assert_eq!(cache.values.cap().get(), 4);
}

#[test]
fn tokenization_lru_enforces_its_byte_budget() {
    let mut cache = TokenizationCache::with_max_bytes(10, 300);
    cache.insert([1; 32], Arc::from(vec![1; 10]));
    cache.insert([2; 32], Arc::from(vec![2; 10]));
    assert!(cache.used_bytes <= cache.max_bytes);
    assert_eq!(cache.values.len(), 1);
    assert!(cache.get(&[1; 32]).is_none());
    assert!(cache.get(&[2; 32]).is_some());
}

#[test]
fn provider_task_restart_delay_is_exponential_and_bounded() {
    assert_eq!(task_restart_delay(1), Duration::from_secs(1));
    assert_eq!(task_restart_delay(3), Duration::from_secs(4));
    assert_eq!(task_restart_delay(100), TASK_MAX_BACKOFF);
}

#[tokio::test]
async fn management_response_is_rejected_while_streaming_past_limit() {
    let router = Router::new().route(
        "/large",
        get(|| async {
            Body::from_stream(futures_util::stream::iter([
                Ok::<_, std::io::Error>(Bytes::from(vec![0; MAX_MANAGEMENT_BODY_BYTES])),
                Ok(Bytes::from_static(b"x")),
            ]))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let response = test_client()
        .get(format!("http://{address}/large"))
        .send()
        .await
        .unwrap();
    let error = read_bounded_response(response, "test body")
        .await
        .expect_err("response must be bounded");
    assert!(error.to_string().contains("too large"));
    server.abort();
}

fn vllm_node(base_url: &str) -> Arc<Node> {
    vllm_node_with_id("vllm", base_url, 2_000)
}

fn vllm_node_with_id(id: &str, base_url: &str, request_timeout_ms: u64) -> Arc<Node> {
    Node::from_config(&NodeConfig {
        id: id.to_owned(),
        base_url: format!("{base_url}/v1"),
        models: HashMap::from([("public".to_owned(), "upstream".to_owned())]),
        provider: ProviderConfig {
            kind: ProviderKind::Vllm,
            request_timeout_ms,
            kv_events: Some(VllmKvEventsConfig::default()),
            ..ProviderConfig::default()
        },
        ..NodeConfig::default()
    })
    .unwrap()
}

#[test]
fn parses_vllm_metrics() {
    let body = br#"
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running{model_name="a"} 2
# TYPE vllm:num_requests_waiting gauge
vllm:num_requests_waiting{model_name="a"} 3
# TYPE vllm:kv_cache_usage_perc gauge
vllm:kv_cache_usage_perc{model_name="a"} 0.75
# TYPE vllm:prompt_tokens_total counter
vllm:prompt_tokens_total{model_name="a",engine="0"} 1200
vllm:prompt_tokens_total{model_name="a",engine="1"} 300
# TYPE vllm:generation_tokens_total counter
vllm:generation_tokens_total{model_name="a"} 450
# TYPE vllm:request_success_total counter
vllm:request_success_total{model_name="a",finished_reason="stop"} 9
vllm:request_success_total{model_name="a",finished_reason="length"} 1
# TYPE vllm:prefix_cache_queries_total counter
vllm:prefix_cache_queries_total{model_name="a"} 1000
# TYPE vllm:prefix_cache_hits_total counter
vllm:prefix_cache_hits_total{model_name="a"} 625
# TYPE vllm:num_preemptions_total counter
vllm:num_preemptions_total{model_name="a"} 2
"#;
    let telemetry = parse_metrics(body).unwrap();
    assert_eq!(telemetry.running, 2);
    assert_eq!(telemetry.waiting, 3);
    assert_eq!(telemetry.kv_cache_usage, Some(0.75));
    assert_eq!(
        crate::node::sum_counter_kind(
            &telemetry.counter_series,
            crate::node::CounterKind::PromptTokens
        ),
        Some(1500.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &telemetry.counter_series,
            crate::node::CounterKind::GenerationTokens
        ),
        Some(450.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &telemetry.counter_series,
            crate::node::CounterKind::Requests
        ),
        Some(10.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &telemetry.counter_series,
            crate::node::CounterKind::PrefixQueries
        ),
        Some(1000.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &telemetry.counter_series,
            crate::node::CounterKind::PrefixHits
        ),
        Some(625.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &telemetry.counter_series,
            crate::node::CounterKind::Preemptions
        ),
        Some(2.0)
    );
}

#[test]
fn decodes_v025_event_shape_and_ignores_optional_extensions() {
    let stored = Value::Map(vec![
        (Value::from("type"), Value::from("BlockStored")),
        (
            Value::from("block_hashes"),
            Value::Array(vec![Value::from(7)]),
        ),
        (Value::from("parent_block_hash"), Value::Nil),
        (
            Value::from("token_ids"),
            Value::Array(vec![Value::from(1), Value::from(2)]),
        ),
        (Value::from("block_size"), Value::from(2)),
        (Value::from("lora_id"), Value::Nil),
        (Value::from("medium"), Value::from("GPU")),
        (Value::from("lora_name"), Value::Nil),
        (Value::from("extra_keys"), Value::Array(vec![Value::Nil])),
        (Value::from("group_idx"), Value::from(0)),
    ]);
    let batch = Value::Array(vec![Value::F64(1.0), Value::Array(vec![stored])]);
    let mut encoded = Vec::new();
    write_value(&mut encoded, &batch).unwrap();
    let mutations = decode_event_batch(&encoded).unwrap();
    assert_eq!(mutations.len(), 1);
    assert!(matches!(
        mutations[0],
        CacheMutation::Store { block_size: 2, .. }
    ));
}

#[test]
fn skips_lora_and_remote_cache_events() {
    let event = Value::Map(vec![
        (Value::from("type"), Value::from("BlockRemoved")),
        (
            Value::from("block_hashes"),
            Value::Array(vec![Value::from(1)]),
        ),
        (Value::from("medium"), Value::from("GPU")),
        (Value::from("locality"), Value::from("REMOTE")),
    ]);
    assert!(decode_event(&event).is_none());
}

fn stored_event_payload() -> Vec<u8> {
    let stored = Value::Map(vec![
        (Value::from("type"), Value::from("BlockStored")),
        (
            Value::from("block_hashes"),
            Value::Array(vec![Value::from(7)]),
        ),
        (Value::from("parent_block_hash"), Value::Nil),
        (
            Value::from("token_ids"),
            Value::Array(vec![Value::from(1), Value::from(2)]),
        ),
        (Value::from("block_size"), Value::from(2)),
        (Value::from("lora_id"), Value::Nil),
        (Value::from("medium"), Value::from("GPU")),
        (Value::from("lora_name"), Value::Nil),
        (Value::from("extra_keys"), Value::Array(vec![Value::Nil])),
        (Value::from("group_idx"), Value::from(0)),
    ]);
    let batch = Value::Array(vec![Value::F64(1.0), Value::Array(vec![stored])]);
    let mut encoded = Vec::new();
    write_value(&mut encoded, &batch).unwrap();
    encoded
}

fn cleared_event_payload() -> Vec<u8> {
    let cleared = Value::Map(vec![(Value::from("type"), Value::from("AllBlocksCleared"))]);
    let batch = Value::Array(vec![Value::F64(1.0), Value::Array(vec![cleared])]);
    let mut encoded = Vec::new();
    write_value(&mut encoded, &batch).unwrap();
    encoded
}

#[test]
fn unsynchronized_events_stay_degraded_until_an_explicit_clear() {
    let node = vllm_node("http://127.0.0.1:1");
    let exact = ExactCacheDirectory::default();
    exact.configure_node_owned(node.id(), 10, usize::MAX, node.instance_id());
    let prefix = PrefixDirectory::new(&PrefixConfig::default());
    let config = VllmKvEventsConfig::default();

    let synchronized = apply_payload(
        &node,
        &exact,
        &prefix,
        &config,
        &stored_event_payload(),
        false,
    )
    .unwrap();
    assert!(!synchronized);
    assert!(!exact.snapshot(node.id()).authoritative);
    assert_eq!(exact.snapshot(node.id()).blocks, 0);

    let synchronized = apply_payload(
        &node,
        &exact,
        &prefix,
        &config,
        &cleared_event_payload(),
        false,
    )
    .unwrap();
    assert!(synchronized);
    assert!(exact.snapshot(node.id()).authoritative);

    apply_payload(
        &node,
        &exact,
        &prefix,
        &config,
        &stored_event_payload(),
        true,
    )
    .unwrap();
    assert_eq!(exact.snapshot(node.id()).blocks, 1);
}

#[test]
fn unsynchronized_replay_restarts_from_zero() {
    assert_eq!(replay_start_sequence(Some(41), false), 0);
    assert_eq!(replay_start_sequence(Some(41), true), 42);
}

#[test]
fn successful_empty_replay_establishes_an_authoritative_empty_directory() {
    let node = vllm_node("http://127.0.0.1:1");
    let exact = ExactCacheDirectory::default();
    exact.configure_node_owned(node.id(), 10, usize::MAX, node.instance_id());
    exact
        .apply_owned(
            node.id(),
            node.instance_id(),
            vec![CacheMutation::Store {
                hashes: vec![BlockHash::Integer(1)],
                parent: None,
                token_ids: vec![1, 2],
                block_size: 2,
                group: 0,
            }],
        )
        .unwrap();
    let prefix = PrefixDirectory::new(&PrefixConfig::default());
    let mut synchronized = false;

    synchronize_empty_replay(&node, &exact, &prefix, &mut synchronized).unwrap();

    let snapshot = exact.snapshot(node.id());
    assert!(synchronized);
    assert!(snapshot.authoritative);
    assert_eq!(snapshot.blocks, 0);
}

#[tokio::test]
async fn unhealthy_upstream_invalidates_a_silent_subscriber_session() {
    let mut publisher = PubSocket::new();
    let endpoint = publisher
        .bind("tcp://127.0.0.1:0")
        .await
        .unwrap()
        .to_string();
    let node = vllm_node("http://127.0.0.1:1");
    let health = HealthConfig {
        healthy_threshold: 1,
        unhealthy_threshold: 1,
        ..HealthConfig::default()
    };
    node.record_probe_success(&health);
    let exact = Arc::new(ExactCacheDirectory::default());
    exact.configure_node_owned(node.id(), 10, usize::MAX, node.instance_id());
    exact
        .apply_owned(
            node.id(),
            node.instance_id(),
            vec![CacheMutation::Store {
                hashes: vec![BlockHash::Integer(1)],
                parent: None,
                token_ids: vec![1, 2],
                block_size: 2,
                group: 0,
            }],
        )
        .unwrap();
    let prefix = Arc::new(PrefixDirectory::new(&PrefixConfig::default()));
    let config = VllmKvEventsConfig {
        endpoint,
        reconnect_ms: 10,
        ..VllmKvEventsConfig::default()
    };
    let (_shutdown, mut receiver) = watch::channel(false);
    let task_node = Arc::clone(&node);
    let task_exact = Arc::clone(&exact);
    let task_prefix = Arc::clone(&prefix);
    let task = tokio::spawn(async move {
        let mut sync = KvSyncState {
            last_seq: Some(0),
            synchronized: true,
        };
        run_event_session(
            &task_node,
            &task_exact,
            &task_prefix,
            &config,
            &mut sync,
            &mut receiver,
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    node.record_probe_failure("upstream stopped", &health);
    let error = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("silent ZMQ subscriber should observe unhealthy upstream")
        .unwrap()
        .unwrap_err();

    assert!(error.is::<KvUpstreamUnhealthy>());
    let snapshot = exact.snapshot(node.id());
    assert!(!snapshot.authoritative);
    assert_eq!(snapshot.blocks, 0);
    assert_eq!(node.provider_generation(), 1);
}

#[tokio::test]
async fn consumes_the_vllm_pub_sub_frame_layout() {
    let mut publisher = PubSocket::new();
    let endpoint = publisher
        .bind("tcp://127.0.0.1:0")
        .await
        .unwrap()
        .to_string();
    let node = vllm_node("http://127.0.0.1:1");
    let exact = Arc::new(ExactCacheDirectory::default());
    exact.configure_node_owned(node.id(), 10, usize::MAX, node.instance_id());
    let prefix = Arc::new(PrefixDirectory::new(&PrefixConfig::default()));
    let config = VllmKvEventsConfig {
        endpoint,
        ..VllmKvEventsConfig::default()
    };
    let (shutdown, receiver) = watch::channel(false);
    let task_node = Arc::clone(&node);
    let task_exact = Arc::clone(&exact);
    let task_prefix = Arc::clone(&prefix);
    let task_config = config.clone();
    let task = tokio::spawn(async move {
        let mut sync = KvSyncState::default();
        let mut receiver = receiver;
        run_event_session(
            &task_node,
            &task_exact,
            &task_prefix,
            &task_config,
            &mut sync,
            &mut receiver,
        )
        .await
    });

    let payload = stored_event_payload();
    for _ in 0..30 {
        let message = ZmqMessage::try_from(vec![
            Bytes::from_static(b"kv-events"),
            Bytes::copy_from_slice(&0_u64.to_be_bytes()),
            Bytes::copy_from_slice(&payload),
        ])
        .unwrap();
        publisher.send(message).await.unwrap();
        if exact.snapshot(node.id()).blocks == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(exact.snapshot(node.id()).blocks, 1);
    shutdown.send(true).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn accepts_supported_vllm_versions_in_monitor_and_preflight() {
    let client = test_client();
    for version in [
        "0.25.0",
        "0.25",
        " v0.25.0 ",
        "0.25.0.dev123+gabcdef",
        "0.25.0-rc1",
        "0.25.0rc1",
        "0.25.dev123",
        "0.26.0+custom/build",
        "1.0.0",
        "dev",
        "main+gabcdef",
    ] {
        let (base_url, server) = management_server(version).await;
        let node = vllm_node(&base_url);
        poll_node(&client, &node, true).await;
        assert_eq!(node.provider_state(), ProviderState::Ready, "{version}");
        assert_eq!(node.scheduling_load(), 5, "{version}");
        assert_eq!(node.snapshot().provider_version.as_deref(), Some(version),);

        let candidate = vllm_node(&base_url);
        preflight_vllm(&client, &candidate).await.unwrap();
        assert_eq!(
            candidate.provider_state(),
            ProviderState::Ready,
            "{version}"
        );
        assert_eq!(candidate.scheduling_load(), 5, "{version}");
        assert_eq!(
            candidate.snapshot().provider_version.as_deref(),
            Some(version),
        );
        server.abort();
    }
}

#[tokio::test]
async fn rejects_vllm_below_v025() {
    let client = test_client();
    for version in ["0.24.1", "0.24", "v0.24.9", "0.24.1.dev123", "0.24.1-rc1"] {
        let (base_url, server) = management_server(version).await;
        let node = vllm_node(&base_url);
        poll_node(&client, &node, true).await;
        assert_eq!(
            node.provider_state(),
            ProviderState::Incompatible,
            "{version}"
        );
        assert!(!node.provider_is_ready());

        let candidate = vllm_node(&base_url);
        let error = preflight_vllm(&client, &candidate).await.unwrap_err();
        assert!(error.to_string().contains("requires >= 0.25.0"), "{error}");
        assert!(!candidate.provider_is_ready());
        server.abort();
    }
}

#[tokio::test]
async fn rejects_empty_vllm_versions() {
    let client = test_client();
    for version in ["", " \t\n"] {
        let (base_url, server) = management_server(version).await;
        let node = vllm_node(&base_url);
        poll_node(&client, &node, true).await;
        assert!(!node.provider_is_ready());

        let candidate = vllm_node(&base_url);
        let error = preflight_vllm(&client, &candidate).await.unwrap_err();
        assert!(error.to_string().contains("version is empty"), "{error}");
        assert!(!candidate.provider_is_ready());
        server.abort();
    }
}

#[tokio::test]
async fn tokenizes_chat_with_the_upstream_model_name() {
    let (base_url, server) = management_server("0.25.0").await;
    let node = vllm_node(&base_url);
    node.record_vllm_ready("0.25.0".to_owned());
    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&node)],
        crate::config::RoutingConfig::default(),
    ));
    scheduler.exact_cache_directory().configure_node_owned(
        node.id(),
        10,
        usize::MAX,
        node.instance_id(),
    );
    scheduler
        .exact_cache_directory()
        .apply_owned(
            node.id(),
            node.instance_id(),
            vec![CacheMutation::Store {
                hashes: vec![BlockHash::Integer(1)],
                parent: None,
                token_ids: vec![1, 2],
                block_size: 2,
                group: 0,
            }],
        )
        .unwrap();
    let manager = VllmManager::new(scheduler);
    let tokens = manager
        .tokenize_for_routing(
            &test_client(),
            "chat/completions",
            "public",
            &json!({"messages": [{"role": "user", "content": "hello"}]}),
            true,
        )
        .await;
    assert_eq!(tokens.tokens.as_deref(), Some(&[1, 2, 3][..]));
    assert_eq!(tokens.outcome, "upstream_success");
    server.abort();
}

fn seed_exact_cache(scheduler: &Scheduler, node: &Node) {
    scheduler.exact_cache_directory().configure_node_owned(
        node.id(),
        10,
        usize::MAX,
        node.instance_id(),
    );
    scheduler
        .exact_cache_directory()
        .apply_owned(
            node.id(),
            node.instance_id(),
            vec![CacheMutation::Store {
                hashes: vec![BlockHash::Integer(1)],
                parent: None,
                token_ids: vec![1, 2],
                block_size: 2,
                group: 0,
            }],
        )
        .unwrap();
}

#[tokio::test]
async fn chat_versions_share_render_cache_gating_and_exact_routing() {
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut router = Router::new();
    {
        let endpoint = "chat/completions";
        let sender = sender.clone();
        router = router.route(
            &format!("/v1/{endpoint}/render"),
            post(move |Json(body): Json<JsonValue>| {
                let sender = sender.clone();
                async move {
                    sender.send((endpoint, body)).unwrap();
                    Json(json!({"token_ids":[1,2,3]}))
                }
            }),
        );
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let node = vllm_node(&format!("http://{address}"));
    node.record_vllm_ready("0.30.0".into());
    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&node)],
        crate::config::RoutingConfig::default(),
    ));
    let manager = VllmManager::new(Arc::clone(&scheduler));
    seed_exact_cache(&scheduler, &node);
    let client = test_client();
    for (endpoint, version) in [
        ("chat/completions", "0.29.0"),
        ("chat/completions", "0.30.0"),
        ("chat/completions", "0.25.0"),
    ] {
        node.record_vllm_ready(version.into());
        let body = if endpoint == "responses" {
            json!({"model":"public", "instructions":"system", "input":"hello"})
        } else {
            json!({"model":"public", "max_tokens":128, "messages":[{"role":"user", "content":"hello"}]})
        };
        let skipped = manager
            .tokenize_for_routing(&client, endpoint, "public", &body, false)
            .await;
        assert_eq!(skipped.outcome, "prefix_gate");
        assert!(receiver.try_recv().is_err());
        let result = manager
            .tokenize_for_routing(&client, endpoint, "public", &body, true)
            .await;
        assert_eq!(result.outcome, "upstream_success");
        assert_eq!(result.tokens.as_deref(), Some(&[1, 2, 3][..]));
        assert_eq!(result.node_ids, Some(vec![node.id().to_owned()]));
        let (actual_endpoint, payload) = receiver.try_recv().unwrap();
        assert_eq!(actual_endpoint, endpoint);
        assert_eq!(payload["model"], "upstream");
        let cached = manager
            .tokenize_for_routing(&client, endpoint, "public", &body, true)
            .await;
        assert_eq!(cached.outcome, "cache_hit");
        assert!(receiver.try_recv().is_err());
        let mut input = crate::prefix::routing_text(
            endpoint,
            Some("public"),
            Some(&body),
            &PrefixConfig::default(),
        );
        input.set_shared_token_ids(result.tokens.unwrap(), result.node_ids);
        let selected = scheduler
            .acquire(
                Some("public"),
                input,
                &std::collections::HashSet::new(),
                128,
            )
            .await
            .unwrap();
        assert_eq!(selected.prefix_match_tokens, 2);
    }
    server.abort();
}

#[tokio::test]
async fn unconverted_client_protocols_do_not_call_native_renderers() {
    let (base_url, calls, server) = tokenize_server(true, Duration::ZERO).await;
    let node = vllm_node(&base_url);
    node.record_vllm_ready("0.31.0".into());
    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&node)],
        crate::config::RoutingConfig::default(),
    ));
    let manager = VllmManager::new(Arc::clone(&scheduler));
    seed_exact_cache(&scheduler, &node);
    for endpoint in ["messages", "responses"] {
        let result = manager
            .tokenize_for_routing(
                &test_client(),
                endpoint,
                "public",
                &json!({"input":"hello"}),
                true,
            )
            .await;
        assert_eq!(result.outcome, "unsupported");
        assert!(result.tokens.is_none());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    server.abort();
}

#[tokio::test]
async fn token_ids_are_shared_by_normalized_model_pool_candidates() {
    let (base_url, server) = management_server("0.25.0").await;
    let first = vllm_node_with_id("a-chat", &base_url, 500);
    let other = vllm_node_with_id("b-chat", &base_url, 500);
    for node in [&first, &other] {
        node.record_vllm_ready("0.25.0".into());
    }
    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&first), Arc::clone(&other)],
        crate::config::RoutingConfig::default(),
    ));
    let manager = VllmManager::new(Arc::clone(&scheduler));
    for node in [&first, &other] {
        seed_exact_cache(&scheduler, node);
    }
    let body = json!({"messages":[{"role":"user", "content":"hello"}]});
    let result = manager
        .tokenize_for_routing(&test_client(), "chat/completions", "public", &body, true)
        .await;
    assert_eq!(result.tokens.as_deref(), Some(&[1, 2, 3][..]));
    assert_eq!(
        result.node_ids,
        Some(vec!["a-chat".into(), "b-chat".into()])
    );
    server.abort();
}

#[test]
fn multimodal_prompts_do_not_claim_exact_token_only_cache_matches() {
    let body = json!({"messages":[{"role":"user", "content":[{"type":"image_url","image_url":{"url":"https://example.com/image.png"}}]}]});
    assert!(prepare_tokenization("chat/completions", &body, "/tokenize").is_none());
}

#[test]
fn chat_tokenization_fallback_requires_representable_prompt_options() {
    let body = json!({"messages":[{"role":"user","content":"hello"}]});
    assert!(
        prepare_tokenization("chat/completions", &body, "/tokenize")
            .unwrap()
            .fallback
            .is_some()
    );
    for (key, value) in [
        ("reasoning_effort", json!("high")),
        ("tool_choice", json!("none")),
        ("response_format", json!({"type":"json_object"})),
        ("truncate_prompt_tokens", json!(10)),
    ] {
        let mut body = body.clone();
        body[key] = value;
        let prompt = prepare_tokenization("chat/completions", &body, "/tokenize").unwrap();
        assert_eq!(prompt.path, "/v1/chat/completions/render");
        assert!(prompt.fallback.is_none(), "{key}");
    }
}

#[tokio::test]
async fn chat_keeps_legacy_tokenization_when_renderer_is_disabled() {
    for status in [403, 404, 405, 501] {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let render_sender = sender.clone();
        let router = Router::new()
            .route(
                "/v1/chat/completions/render",
                post(move || {
                    let sender = render_sender.clone();
                    async move {
                        sender.send("render").unwrap();
                        StatusCode::from_u16(status).unwrap()
                    }
                }),
            )
            .route(
                "/tokenize",
                post(move |Json(body): Json<JsonValue>| {
                    let sender = sender.clone();
                    async move {
                        assert_eq!(body["model"], "upstream");
                        assert_eq!(body["messages"][0]["content"], "hello");
                        sender.send("tokenize").unwrap();
                        Json(json!({"tokens":[1,2,3]}))
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let node = vllm_node(&format!("http://{address}"));
        node.record_vllm_ready("0.30.0".into());
        let scheduler = Arc::new(Scheduler::new(
            vec![Arc::clone(&node)],
            crate::config::RoutingConfig::default(),
        ));
        let manager = VllmManager::new(Arc::clone(&scheduler));
        seed_exact_cache(&scheduler, &node);
        let body = json!({"messages":[{"role":"user", "content":"hello"}]});
        for expected in ["upstream_success", "cache_hit"] {
            let result = manager
                .tokenize_for_routing(&test_client(), "chat/completions", "public", &body, true)
                .await;
            assert_eq!(result.outcome, expected);
            assert_eq!(result.tokens.as_deref(), Some(&[1, 2, 3][..]));
        }
        assert_eq!(receiver.try_recv().unwrap(), "render");
        assert_eq!(receiver.try_recv().unwrap(), "tokenize");
        assert!(receiver.try_recv().is_err());
        server.abort();
    }
}

#[tokio::test]
async fn tokenization_failure_does_not_fan_out_to_other_nodes() {
    let (first_url, first_calls, first_server) = tokenize_server(false, Duration::ZERO).await;
    let (second_url, second_calls, second_server) = tokenize_server(true, Duration::ZERO).await;
    let first = vllm_node_with_id("a", &first_url, 500);
    let second = vllm_node_with_id("b", &second_url, 500);
    first.record_vllm_ready("0.25.0".to_owned());
    second.record_vllm_ready("0.25.0".to_owned());
    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&first), Arc::clone(&second)],
        crate::config::RoutingConfig::default(),
    ));
    for node in [&first, &second] {
        scheduler.exact_cache_directory().configure_node_owned(
            node.id(),
            10,
            usize::MAX,
            node.instance_id(),
        );
        scheduler
            .exact_cache_directory()
            .apply_owned(
                node.id(),
                node.instance_id(),
                vec![CacheMutation::Store {
                    hashes: vec![BlockHash::Integer(1)],
                    parent: None,
                    token_ids: vec![1, 2],
                    block_size: 2,
                    group: 0,
                }],
            )
            .unwrap();
    }
    let manager = VllmManager::new(scheduler);

    let result = manager
        .tokenize_for_routing(
            &test_client(),
            "chat/completions",
            "public",
            &json!({"messages": [{"role": "user", "content": "hello"}]}),
            true,
        )
        .await;

    assert_eq!(result.outcome, "upstream_error");
    assert_eq!(first_calls.load(Ordering::Relaxed), 1);
    assert_eq!(second_calls.load(Ordering::Relaxed), 0);
    first_server.abort();
    second_server.abort();
}

#[tokio::test]
async fn tokenization_uses_one_total_deadline() {
    let (base_url, calls, server) = tokenize_server(true, Duration::from_millis(200)).await;
    let node = vllm_node_with_id("slow", &base_url, 25);
    node.record_vllm_ready("0.25.0".to_owned());
    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&node)],
        crate::config::RoutingConfig::default(),
    ));
    scheduler.exact_cache_directory().configure_node_owned(
        node.id(),
        10,
        usize::MAX,
        node.instance_id(),
    );
    scheduler
        .exact_cache_directory()
        .apply_owned(
            node.id(),
            node.instance_id(),
            vec![CacheMutation::Store {
                hashes: vec![BlockHash::Integer(1)],
                parent: None,
                token_ids: vec![1, 2],
                block_size: 2,
                group: 0,
            }],
        )
        .unwrap();
    let manager = VllmManager::new(scheduler);

    let result = manager
        .tokenize_for_routing(
            &test_client(),
            "chat/completions",
            "public",
            &json!({"messages": [{"role": "user", "content": "hello"}]}),
            true,
        )
        .await;

    assert_eq!(result.outcome, "deadline");
    // The shared deadline may expire before the legacy fallback starts.
    assert!(calls.load(Ordering::Relaxed) <= 1);
    assert!(result.elapsed < Duration::from_millis(150));
    server.abort();
}

#[tokio::test]
async fn tokenization_prefix_gate_avoids_the_upstream_request() {
    let (base_url, calls, server) = tokenize_server(true, Duration::ZERO).await;
    let node = vllm_node_with_id("gated", &base_url, 500);
    node.record_vllm_ready("0.25.0".to_owned());
    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&node)],
        crate::config::RoutingConfig::default(),
    ));
    scheduler.exact_cache_directory().configure_node_owned(
        node.id(),
        10,
        usize::MAX,
        node.instance_id(),
    );
    scheduler
        .exact_cache_directory()
        .apply_owned(
            node.id(),
            node.instance_id(),
            vec![CacheMutation::Store {
                hashes: vec![BlockHash::Integer(1)],
                parent: None,
                token_ids: vec![1, 2],
                block_size: 2,
                group: 0,
            }],
        )
        .unwrap();
    let manager = VllmManager::new(scheduler);

    let result = manager
        .tokenize_for_routing(
            &test_client(),
            "chat/completions",
            "public",
            &json!({"messages": [{"role": "user", "content": "first request"}]}),
            false,
        )
        .await;

    assert_eq!(result.outcome, "prefix_gate");
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    server.abort();
}

#[test]
fn multimodal_chunked_followup_preserves_exact_kv_authority() {
    let node = vllm_node("http://127.0.0.1:1");
    let exact = ExactCacheDirectory::default();
    exact.configure_node_owned(node.id(), 10, usize::MAX, node.instance_id());
    let prefix = PrefixDirectory::new(&PrefixConfig::default());
    let config = VllmKvEventsConfig::default();

    apply_payload(
        &node,
        &exact,
        &prefix,
        &config,
        &stored_event_payload(),
        true,
    )
    .unwrap();
    assert_eq!(exact.snapshot(node.id()).blocks, 1);

    let encode_batch = |event: Value| {
        let batch = Value::Array(vec![Value::F64(1.0), Value::Array(vec![event])]);
        let mut encoded = Vec::new();
        write_value(&mut encoded, &batch).unwrap();
        encoded
    };
    let multimodal_chunk = encode_batch(Value::Map(vec![
        (Value::from("type"), Value::from("BlockStored")),
        (
            Value::from("block_hashes"),
            Value::Array(vec![Value::from(50)]),
        ),
        (Value::from("parent_block_hash"), Value::Nil),
        (
            Value::from("token_ids"),
            Value::Array(vec![Value::from(10), Value::from(11)]),
        ),
        (Value::from("block_size"), Value::from(2)),
        (Value::from("medium"), Value::from("GPU")),
        (
            Value::from("extra_keys"),
            Value::Array(vec![Value::from("img-hash-1")]),
        ),
        (Value::from("group_idx"), Value::from(0)),
    ]));
    let text_followup = encode_batch(Value::Map(vec![
        (Value::from("type"), Value::from("BlockStored")),
        (
            Value::from("block_hashes"),
            Value::Array(vec![Value::from(51)]),
        ),
        (Value::from("parent_block_hash"), Value::from(50)),
        (
            Value::from("token_ids"),
            Value::Array(vec![Value::from(12), Value::from(13)]),
        ),
        (Value::from("block_size"), Value::from(2)),
        (Value::from("medium"), Value::from("GPU")),
        (Value::from("extra_keys"), Value::Array(vec![Value::Nil])),
        (Value::from("group_idx"), Value::from(0)),
    ]));

    apply_payload(&node, &exact, &prefix, &config, &multimodal_chunk, true).unwrap();
    apply_payload(&node, &exact, &prefix, &config, &text_followup, true).unwrap();

    let snapshot = exact.snapshot(node.id());
    assert!(snapshot.authoritative);
    assert_eq!(snapshot.blocks, 1);
    assert_eq!(exact.matches(&[1, 2]).matched_tokens[node.id()], 2);
}

#[test]
fn tokenization_key_is_independent_of_json_key_order() {
    let first: JsonValue = serde_json::from_str(
        r#"{"model":"upstream","messages":[{"role":"user","content":{"b":2,"a":1}}]}"#,
    )
    .unwrap();
    let second: JsonValue = serde_json::from_str(
        r#"{"messages":[{"content":{"a":1,"b":2},"role":"user"}],"model":"upstream"}"#,
    )
    .unwrap();
    let first_key = tokenization_key(
        "/v1/chat/completions/render",
        "public",
        0,
        first.as_object().unwrap(),
    );
    let second_key = tokenization_key(
        "/v1/chat/completions/render",
        "public",
        0,
        second.as_object().unwrap(),
    );
    assert_eq!(first_key, second_key);
}

#[tokio::test]
async fn monitor_notifies_waiters_when_waiting_block_clears_after_staleness_window() {
    let scrapes = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/version",
            get(|| async { json!({"version": "0.25.0"}).to_string() }),
        )
        .route(
            "/metrics",
            get({
                let scrapes = Arc::clone(&scrapes);
                move || {
                    let scrapes = Arc::clone(&scrapes);
                    async move {
                        let count = scrapes.fetch_add(1, Ordering::Relaxed);
                        if count == 0 {
                            (
                                StatusCode::OK,
                                "vllm:num_requests_running 1\nvllm:num_requests_waiting 2\n",
                            )
                        } else {
                            (
                                StatusCode::OK,
                                "vllm:num_requests_running 1\nvllm:num_requests_waiting 0\n",
                            )
                        }
                    }
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let node = Node::from_config(&NodeConfig {
        id: "vllm-tight-stale".to_owned(),
        base_url: format!("http://{address}/v1"),
        models: HashMap::from([("model".to_owned(), "model".to_owned())]),
        max_concurrency: 4,
        provider: ProviderConfig {
            kind: ProviderKind::Vllm,
            monitor_interval_ms: 100,
            telemetry_stale_ms: 100,
            waiting_threshold: 2,
            ..ProviderConfig::default()
        },
        ..NodeConfig::default()
    })
    .unwrap();
    node.record_vllm_ready("0.25.0".to_owned());

    let exact_cache = Arc::new(ExactCacheDirectory::default());
    let prefix = Arc::new(PrefixDirectory::new(&PrefixConfig::default()));
    let notify = Arc::new(tokio::sync::Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let monitor = tokio::spawn(run_node_monitor(
        test_client(),
        Arc::clone(&node),
        exact_cache,
        prefix,
        Arc::clone(&notify),
        shutdown_rx,
    ));

    tokio::time::timeout(Duration::from_secs(1), async {
        while scrapes.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("first scrape should record blocked waiting state");

    let unblocked = notify.notified();
    tokio::pin!(unblocked);
    unblocked.as_mut().enable();
    if scrapes.load(Ordering::Relaxed) < 2 {
        tokio::time::timeout(Duration::from_secs(1), unblocked)
            .await
            .expect(
                "clearing waiting watermark across a tight staleness boundary must wake waiters",
            );
    }

    let _ = shutdown_tx.send(true);
    let _ = monitor.await;
    server.abort();
}

#[tokio::test]
async fn routing_tokenization_avoids_straggler_and_cools_down_failing_node() {
    let (slow_url, slow_calls, slow_server) = tokenize_server(false, Duration::ZERO).await;
    let (fast_url, fast_calls, fast_server) = tokenize_server(true, Duration::ZERO).await;
    let slow = vllm_node_with_id("a-slow", &slow_url, 500);
    let fast = vllm_node_with_id("b-fast", &fast_url, 500);
    slow.record_vllm_ready("0.25.0".to_owned());
    fast.record_vllm_ready("0.25.0".to_owned());

    // Mark "a-slow" as a straggler (high TPOT) while keeping "b-fast" healthy
    // even with active load, verifying healthy/fast nodes outrank idle stragglers.
    let notify = Arc::new(tokio::sync::Notify::new());
    {
        let slow_lease = slow.try_acquire(Arc::clone(&notify)).unwrap();
        slow_lease.record_decode_progress(1, Duration::from_millis(200));
    }
    let held_fast = fast.try_acquire(notify).unwrap();
    held_fast.record_decode_progress(10, Duration::from_millis(50));

    let scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&slow), Arc::clone(&fast)],
        crate::config::RoutingConfig::default(),
    ));
    seed_exact_cache(&scheduler, &slow);
    seed_exact_cache(&scheduler, &fast);
    let manager = VllmManager::new(scheduler);
    let client = test_client();
    let body = json!({"messages": [{"role": "user", "content": "hello straggler test"}]});

    let res = manager
        .tokenize_for_routing(&client, "chat/completions", "public", &body, true)
        .await;
    assert_eq!(res.outcome, "upstream_success");
    assert_eq!(res.tokens.as_deref(), Some(&[1, 2, 3][..]));
    assert_eq!(slow_calls.load(Ordering::Relaxed), 0);
    assert_eq!(fast_calls.load(Ordering::Relaxed), 1);

    // Also verify consecutive failures put a node into temporary cooldown.
    let solo_scheduler = Arc::new(Scheduler::new(
        vec![Arc::clone(&slow)],
        crate::config::RoutingConfig::default(),
    ));
    seed_exact_cache(&solo_scheduler, &slow);
    let solo_manager = VllmManager::new(solo_scheduler);
    for attempt in 0..3 {
        let failing_body =
            json!({"messages": [{"role": "user", "content": format!("fail-{attempt}")}]});
        let r = solo_manager
            .tokenize_for_routing(&client, "chat/completions", "public", &failing_body, true)
            .await;
        assert_eq!(r.outcome, "upstream_error");
    }
    assert_eq!(slow_calls.load(Ordering::Relaxed), 3);
    let cooled = solo_manager
        .tokenize_for_routing(
            &client,
            "chat/completions",
            "public",
            &json!({"messages": [{"role": "user", "content": "after-cooldown"}]}),
            true,
        )
        .await;
    assert_eq!(cooled.outcome, "cooldown");
    assert_eq!(slow_calls.load(Ordering::Relaxed), 3);

    slow_server.abort();
    fast_server.abort();
}

#[test]
fn parse_orinfer_metrics_supports_step_level_and_legacy_expositions() {
    let p2_body = b"# TYPE orinfer_requests_running gauge\n\
orinfer_requests_running{model=\"qwen\"} 3\n\
# TYPE orinfer_requests_waiting gauge\n\
orinfer_requests_waiting{model=\"qwen\"} 2\n\
# TYPE orinfer_kv_cache_usage_ratio gauge\n\
orinfer_kv_cache_usage_ratio{model=\"qwen\"} 0.64\n\
# TYPE orinfer_prompt_tokens_total counter\n\
orinfer_prompt_tokens_total{model=\"qwen\"} 1000\n\
# TYPE orinfer_cached_prompt_tokens_total counter\n\
orinfer_cached_prompt_tokens_total{model=\"qwen\"} 750\n\
# TYPE orinfer_generated_tokens_total counter\n\
orinfer_generated_tokens_total{model=\"qwen\"} 200\n\
# TYPE orinfer_prefill_tokens_total counter\n\
orinfer_prefill_tokens_total{model=\"qwen\"} 1250\n\
# TYPE orinfer_decode_tokens_total counter\n\
orinfer_decode_tokens_total{model=\"qwen\"} 240\n\
# TYPE orinfer_admission_deferrals_total counter\n\
orinfer_admission_deferrals_total{model=\"qwen\"} 4\n\
# TYPE orinfer_request_latency_seconds histogram\n\
orinfer_request_latency_seconds_count{model=\"qwen\"} 12\n";
    let snapshot = parse_orinfer_metrics(p2_body).unwrap();
    assert_eq!(snapshot.running, 3);
    assert_eq!(snapshot.waiting, 2);
    assert_eq!(snapshot.kv_cache_usage, Some(0.64));
    assert_eq!(
        crate::node::sum_counter_kind(
            &snapshot.counter_series,
            crate::node::CounterKind::PromptTokens
        ),
        Some(1250.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &snapshot.counter_series,
            crate::node::CounterKind::GenerationTokens
        ),
        Some(240.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &snapshot.counter_series,
            crate::node::CounterKind::PrefixQueries
        ),
        Some(1000.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &snapshot.counter_series,
            crate::node::CounterKind::PrefixHits
        ),
        Some(750.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(&snapshot.counter_series, crate::node::CounterKind::Requests),
        Some(12.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &snapshot.counter_series,
            crate::node::CounterKind::Preemptions
        ),
        Some(4.0)
    );

    // Older Orinfer metrics without step counters or KV ratio fall back to completion counters.
    let legacy_body = b"orinfer_requests_running{model=\"qwen\"} 1\n\
orinfer_requests_waiting{model=\"qwen\"} 0\n\
orinfer_prompt_tokens_total{model=\"qwen\"} 500\n\
orinfer_cached_prompt_tokens_total{model=\"qwen\"} 250\n\
orinfer_generated_tokens_total{model=\"qwen\"} 90\n\
orinfer_request_latency_seconds_count{model=\"qwen\"} 5\n";
    let legacy = parse_orinfer_metrics(legacy_body).unwrap();
    assert_eq!(legacy.running, 1);
    assert_eq!(legacy.waiting, 0);
    assert_eq!(legacy.kv_cache_usage, None);
    assert_eq!(
        crate::node::sum_counter_kind(
            &legacy.counter_series,
            crate::node::CounterKind::PromptTokens
        ),
        Some(500.0)
    );
    assert_eq!(
        crate::node::sum_counter_kind(
            &legacy.counter_series,
            crate::node::CounterKind::GenerationTokens
        ),
        Some(90.0)
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn orinfer_preflight_polling_and_restart_generation_tracking() {
    let instance_seq = Arc::new(AtomicUsize::new(1));
    let waiting_gauge = Arc::new(AtomicUsize::new(2));
    let prompt_total = Arc::new(AtomicUsize::new(800));
    let cached_total = Arc::new(AtomicUsize::new(600));
    let ready_flag = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let lazy_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let router = Router::new()
        .route(
            "/health",
            get({
                let instance_seq = Arc::clone(&instance_seq);
                let ready_flag = Arc::clone(&ready_flag);
                let lazy_flag = Arc::clone(&lazy_flag);
                move || async move {
                    if lazy_flag.load(Ordering::Relaxed) {
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "status": "ready",
                                "service": "orinfer",
                                "version": "0.4.2",
                                "lazy_loading": true
                            })),
                        )
                            .into_response();
                    }
                    let ready = ready_flag.load(Ordering::Relaxed);
                    let status = if ready { "ready" } else { "starting" };
                    let code = if ready {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    };
                    (
                        code,
                        Json(json!({
                            "status": status,
                            "version": "0.4.2",
                            "instance_id": format!("orinfer-inst-{}", instance_seq.load(Ordering::Relaxed)),
                            "model": "qwen3.8-27b"
                        })),
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/metrics",
            get({
                let waiting_gauge = Arc::clone(&waiting_gauge);
                let prompt_total = Arc::clone(&prompt_total);
                let cached_total = Arc::clone(&cached_total);
                move || async move {
                    let waiting = waiting_gauge.load(Ordering::Relaxed);
                    let prompt = prompt_total.load(Ordering::Relaxed);
                    let cached = cached_total.load(Ordering::Relaxed);
                    format!(
                        "# TYPE orinfer_requests_running gauge\n\
                         orinfer_requests_running{{model=\"qwen3.8-27b\"}} 4\n\
                         # TYPE orinfer_requests_waiting gauge\n\
                         orinfer_requests_waiting{{model=\"qwen3.8-27b\"}} {waiting}\n\
                         # TYPE orinfer_kv_cache_usage_ratio gauge\n\
                         orinfer_kv_cache_usage_ratio{{model=\"qwen3.8-27b\"}} 0.35\n\
                         # TYPE orinfer_prompt_tokens_total counter\n\
                         orinfer_prompt_tokens_total{{model=\"qwen3.8-27b\"}} {prompt}\n\
                         # TYPE orinfer_cached_prompt_tokens_total counter\n\
                         orinfer_cached_prompt_tokens_total{{model=\"qwen3.8-27b\"}} {cached}\n\
                         # TYPE orinfer_decode_tokens_total counter\n\
                         orinfer_decode_tokens_total{{model=\"qwen3.8-27b\"}} 120\n\
                         # TYPE orinfer_request_latency_seconds_count counter\n\
                         orinfer_request_latency_seconds_count{{model=\"qwen3.8-27b\"}} 3\n"
                    )
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let make_node = |id: &str| {
        Node::from_config(&NodeConfig {
            id: id.to_owned(),
            base_url: format!("http://{addr}/v1"),
            health_path: "/health".to_owned(),
            models: HashMap::from([("qwen".to_owned(), "qwen3.8-27b".to_owned())]),
            max_concurrency: 16,
            provider: ProviderConfig {
                kind: ProviderKind::Orinfer,
                waiting_threshold: 4,
                ..ProviderConfig::default()
            },
            ..NodeConfig::default()
        })
        .unwrap()
    };

    let client = test_client();
    let node = make_node("orinfer-a");
    assert_eq!(node.provider_state(), ProviderState::Checking);
    preflight_vllm(&client, &node).await.unwrap();
    assert_eq!(node.provider_state(), ProviderState::Ready);
    let snap = node.snapshot();
    assert_eq!(snap.provider, ProviderKind::Orinfer);
    assert_eq!(snap.provider_version.as_deref(), Some("0.4.2"));
    assert_eq!(snap.upstream_running, Some(4));
    assert_eq!(snap.upstream_waiting, Some(2));
    assert_eq!(snap.kv_cache_usage, Some(0.35));
    assert_eq!(snap.prefix_cache_queries_total, Some(800.0));
    assert_eq!(snap.prefix_cache_hits_total, Some(600.0));
    assert_eq!(node.scheduling_load(), 6);
    assert_eq!(node.fresh_vllm_waiting(), Some(2));

    // A second scrape produces a counter delta and populates rolling 60s prefix cache hit rate.
    tokio::time::sleep(Duration::from_millis(5)).await;
    prompt_total.store(1_200, Ordering::Relaxed);
    cached_total.store(900, Ordering::Relaxed);
    poll_node(&client, &node, false).await;
    assert_eq!(node.snapshot().prefix_cache_hit_rate, Some(0.75));
    let initial_gen = node.provider_generation();

    // Same version + different instance_id signals an Orinfer process restart and bumps generation.
    instance_seq.store(2, Ordering::Relaxed);
    waiting_gauge.store(5, Ordering::Relaxed);
    poll_node(&client, &node, true).await;
    assert_eq!(node.provider_generation(), initial_gen + 1);
    assert_eq!(node.fresh_vllm_waiting(), Some(5));
    assert_eq!(node.snapshot().prefix_cache_hit_rate, None);

    // Managed lazy-loading mode is rejected during preflight for provider.type = "orinfer".
    lazy_flag.store(true, Ordering::Relaxed);
    let err = preflight_vllm(&client, &make_node("orinfer-managed"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("lazy-loading"), "{err}");

    // Non-ready server is also rejected during preflight.
    lazy_flag.store(false, Ordering::Relaxed);
    ready_flag.store(false, Ordering::Relaxed);
    assert!(
        preflight_vllm(&client, &make_node("orinfer-starting"))
            .await
            .is_err()
    );

    server.abort();
}
