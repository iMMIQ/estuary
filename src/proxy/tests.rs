use super::headers::{connection_header_names, should_forward_request_header};
use super::upstream::{mapped_body, mapped_body_for_provider, mapped_body_in_place};
use crate::config::ProviderKind;
use axum::http::{HeaderName, HeaderValue};
use std::io;

use bytes::Bytes;
use futures_util::stream;
use serde_json::json;

use super::*;

#[tokio::test]
async fn request_body_reader_enforces_size_and_idle_timeouts() {
    let oversized = Body::from_stream(stream::iter([Ok::<_, io::Error>(Bytes::from_static(
        b"too large",
    ))]));
    assert!(matches!(
        read_request_body(oversized, 4, Duration::from_secs(1), Duration::from_secs(1)).await,
        Err(GatewayError::PayloadTooLarge)
    ));

    let stalled = Body::from_stream(stream::pending::<Result<Bytes, io::Error>>());
    assert!(matches!(
        read_request_body(
            stalled,
            16,
            Duration::from_millis(10),
            Duration::from_secs(1)
        )
        .await,
        Err(GatewayError::RequestTimeout)
    ));
}

#[test]
fn strips_client_credentials_and_hop_headers() {
    for name in [
        "authorization",
        "openai-organization",
        "openai-project",
        "connection",
        "host",
        "content-length",
    ] {
        assert!(!should_forward_request_header(
            &HeaderName::from_bytes(name.as_bytes()).unwrap()
        ));
    }
    assert!(should_forward_request_header(&HeaderName::from_static(
        "openai-beta"
    )));

    let headers = HeaderMap::from_iter([
        (
            HeaderName::from_static("connection"),
            HeaderValue::from_static("keep-alive, x-remove-me"),
        ),
        (
            HeaderName::from_static("x-remove-me"),
            HeaderValue::from_static("secret"),
        ),
    ]);
    assert!(
        connection_header_names(&headers)
            .expect("connection headers present")
            .contains(&HeaderName::from_static("x-remove-me"))
    );
}

#[test]
fn strips_real_claude_code_billing_blocks_without_touching_prompt_context() {
    let mut body = json!({
        "model": "claude-sonnet-4-5",
        "metadata": {
            "user_id": "{\"device_id\":\"device-hash\",\"session_id\":\"session-id\"}"
        },
        "system": [
            {
                "type": "text",
                "text": "x-anthropic-billing-header: cc_version=2.1.220.8a5; cc_entrypoint=sdk-cli;"
            },
            {
                "type": "text",
                "text": "You are a Claude agent, built on Anthropic's Claude Agent SDK.",
                "cache_control": {"type": "ephemeral"}
            },
            {
                "type": "text",
                "text": "# Environment\n - Primary working directory: /workspace\n - Is a git repository: true"
            }
        ],
        "messages": [{"role": "user", "content": "Implement the change"}]
    });

    assert!(strip_claude_code_billing_blocks(&mut body));
    assert_eq!(body["system"].as_array().unwrap().len(), 2);
    assert_eq!(
        body["system"][0]["text"],
        "You are a Claude agent, built on Anthropic's Claude Agent SDK."
    );
    assert!(
        body["system"][1]["text"]
            .as_str()
            .unwrap()
            .contains("# Environment")
    );
    assert!(
        body["metadata"]["user_id"]
            .as_str()
            .unwrap()
            .contains("device-hash")
    );
}

#[test]
fn replaces_image_parts_with_protocol_specific_text_parts() {
    let mut body = json!({
        "model": "text-only",
        "messages": [{
            "role": "user",
            "content": [
                {"type": "text", "text": "before"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,secret"}},
                {"type": "image", "source": {"type": "url", "url": "https://example.test/a.png"}}
            ]
        }],
        "input": [{"type": "message", "content": [{"type": "input_image", "image_url": "https://example.test/b.png"}]}]
        ,"tools": [{"type":"function","function":{"parameters":{"type":"image"}}}]
    });

    assert_eq!(replace_unsupported_images(&mut body, "text-only"), 3);
    let serialized = body.to_string();
    assert!(!serialized.contains("secret"));
    assert!(!serialized.contains("example.test"));
    assert_eq!(body["messages"][0]["content"][1]["type"], "text");
    assert_eq!(body["input"][0]["content"][0]["type"], "input_text");
    assert_eq!(body["tools"][0]["function"]["parameters"]["type"], "image");
    assert!(
        body["messages"][0]["content"][1]["text"]
            .as_str()
            .unwrap()
            .contains("text-only")
    );
}

#[test]
fn leaves_requests_without_images_unchanged() {
    let mut body = json!({
        "model": "text-only",
        "messages": [{"role": "user", "content": "hello"}]
    });
    let before = body.clone();
    assert_eq!(replace_unsupported_images(&mut body, "text-only"), 0);
    assert_eq!(body, before);
}

#[test]
fn replaces_images_nested_in_responses_tool_outputs() {
    let mut body = json!({
        "model": "text-only",
        "input": [{
            "type": "function_call_output",
            "call_id": "view-image-call",
            "output": [{
                "type": "input_image",
                "image_url": "data:image/png;base64,secret"
            }]
        }]
    });

    assert_eq!(replace_unsupported_images(&mut body, "text-only"), 1);
    let serialized = body.to_string();
    assert!(!serialized.contains("secret"));
    assert_eq!(body["input"][0]["output"][0]["type"], "input_text");
    assert!(
        body["input"][0]["output"][0]["text"]
            .as_str()
            .unwrap()
            .contains("text-only")
    );
}

#[test]
fn image_replacement_preserves_tool_arguments_and_message_metadata() {
    let input = json!({
        "type": "image",
        "source": {"type": "url", "url": "https://example.test/product.png"},
        "nested": [{"type": "input_image", "image_url": "product-id"}]
    });
    let mut body = json!({
        "model": "text-only",
        "messages": [
            {"role": "assistant", "content": [{"type": "tool_use", "id": "call", "name": "store", "input": input}]},
            {"role": "user", "metadata": input, "content": [{"type": "tool_result", "tool_use_id": "call", "content": [{"type": "image", "source": {"type": "url", "url": "https://example.test/actual.png"}}]}]}
        ]
    });

    assert_eq!(replace_unsupported_images(&mut body, "text-only"), 1);
    assert_eq!(body["messages"][0]["content"][0]["input"], input);
    assert_eq!(body["messages"][1]["metadata"], input);
    assert_eq!(
        body["messages"][1]["content"][0]["content"][0]["type"],
        "text"
    );
}

#[test]
fn claude_code_versions_share_the_same_sanitized_prefix() {
    let config = crate::config::PrefixConfig::default();
    let request = |version: &str| {
        json!({
            "system": [
                {
                    "type": "text",
                    "text": format!("x-anthropic-billing-header: cc_version={version}; cc_entrypoint=sdk-cli;")
                },
                {"type": "text", "text": "Stable agent instructions"}
            ],
            "messages": [{"role": "user", "content": "shared task"}]
        })
    };
    let mut first = request("2.1.220.8a5");
    let mut second = request("2.1.221.9b6");
    assert!(strip_claude_code_billing_blocks(&mut first));
    assert!(strip_claude_code_billing_blocks(&mut second));

    let first = routing_text("chat/completions", Some("model"), Some(&first), &config);
    let second = routing_text("chat/completions", Some("model"), Some(&second), &config);
    let directory = crate::prefix::PrefixDirectory::new(&config);
    directory.record("node-a", &first);
    let matched = directory.best_match(&second);
    assert_eq!(matched.best_nodes(), ["node-a"]);
    assert_eq!(matched.matched_chars, matched.input_chars);
}

#[test]
fn does_not_strip_multiline_or_non_system_user_content() {
    let mut body = json!({
        "system": "x-anthropic-billing-header: explain this value\nDo not delete this instruction",
        "messages": [{
            "role": "user",
            "content": "x-anthropic-billing-header: cc_version=user-supplied;"
        }]
    });
    assert!(!strip_claude_code_billing_blocks(&mut body));
}

#[test]
fn rejects_stateful_responses_features() {
    assert!(reject_stateful_responses(Some(&json!({"background": true}))).is_err());
    assert!(reject_stateful_responses(Some(&json!({"previous_response_id": "resp_1"}))).is_err());
}

#[test]
fn removes_only_noop_claude_context_management() {
    let mut request = json!({
        "context_management": {
            "edits": [{"type": "clear_thinking_20251015", "keep": "all"}]
        }
    });
    assert!(normalize_context_management(&mut request).unwrap());
    assert!(request.get("context_management").is_none());

    let mut unsupported = json!({
        "context_management": {
            "edits": [{
                "type": "clear_tool_uses_20250919",
                "keep": {"type": "tool_uses", "value": 5}
            }]
        }
    });
    assert!(normalize_context_management(&mut unsupported).is_err());
}

#[test]
fn chat_mapping_changes_only_model_and_render_options() {
    let source = json!({"model":"public","messages":[{"role":"user","content":"hello"}],"chat_template_kwargs":{"enable_thinking":true}});
    let original = Bytes::from(serde_json::to_vec(&source).unwrap());
    assert_eq!(
        mapped_body(
            &original,
            Some(&source),
            Some("public"),
            Some("public"),
            false
        )
        .unwrap(),
        original
    );
    let mapped = mapped_body(
        &original,
        Some(&source),
        Some("upstream"),
        Some("public"),
        true,
    )
    .unwrap();
    let mapped: Value = serde_json::from_slice(&mapped).unwrap();
    assert_eq!(mapped["model"], "upstream");
    assert_eq!(mapped["messages"], source["messages"]);
    assert_eq!(
        mapped["chat_template_kwargs"],
        source["chat_template_kwargs"]
    );
    assert_eq!(mapped["return_mm_kwargs"], false);
}

#[test]
fn model_alias_fast_splice_preserves_nested_model_keys_and_handles_edge_cases() {
    // Nested `"model"` inside messages and escaped quotes must stay untouched.
    let raw = br#"{"messages":[{"role":"user","content":"{\"model\":\"keep-me\"} and \\\"quote\\\""}],"nested":{"model":"nested-keep"},"model":"public"}"#;
    let parsed: Value = serde_json::from_slice(raw).unwrap();
    let original = Bytes::from_static(raw);
    let patched = mapped_body(
        &original,
        Some(&parsed),
        Some("upstream/\"quoted\""),
        Some("public"),
        false,
    )
    .unwrap();
    let patched_val: Value = serde_json::from_slice(&patched).unwrap();
    assert_eq!(patched_val["model"], "upstream/\"quoted\"");
    assert_eq!(patched_val["nested"]["model"], "nested-keep");
    assert_eq!(patched_val["messages"], parsed["messages"]);

    // Duplicate top-level `"model"` keys fall back to DOM serialization cleanly.
    let dup = br#"{"model":"old","messages":[],"model":"public"}"#;
    let dup_parsed: Value = serde_json::from_slice(dup).unwrap();
    let dup_patched = mapped_body(
        &Bytes::from_static(dup),
        Some(&dup_parsed),
        Some("upstream"),
        Some("public"),
        false,
    )
    .unwrap();
    let dup_val: Value = serde_json::from_slice(&dup_patched).unwrap();
    assert_eq!(dup_val["model"], "upstream");
    assert_eq!(
        std::str::from_utf8(&dup_patched)
            .unwrap()
            .matches("\"model\"")
            .count(),
        1
    );

    // Escaped top-level key (`"mod\u0065l"`) falls back safely.
    let esc = br#"{"mod\u0065l":"public","messages":[]}"#;
    let esc_parsed: Value = serde_json::from_slice(esc).unwrap();
    let esc_patched = mapped_body(
        &Bytes::from_static(esc),
        Some(&esc_parsed),
        Some("upstream"),
        Some("public"),
        false,
    )
    .unwrap();
    let esc_val: Value = serde_json::from_slice(&esc_patched).unwrap();
    assert_eq!(esc_val["model"], "upstream");
}

#[test]
fn count_tokens_strips_stream_options_when_forcing_stream_false() {
    let mut parsed = json!({
        "model": "public",
        "messages": [{"role": "user", "content": "count me"}],
        "stream": true,
        "stream_options": {"include_usage": true}
    });
    let original = Bytes::from(serde_json::to_vec(&parsed).unwrap());
    let rendered = mapped_body_in_place(
        &original,
        Some(&mut parsed),
        Some("upstream"),
        Some("public"),
        true,
        ProviderKind::Orinfer,
    )
    .unwrap();
    let rendered_val: Value = serde_json::from_slice(&rendered).unwrap();
    assert_eq!(rendered_val["model"], "upstream");
    assert_eq!(rendered_val["stream"], false);
    assert_eq!(rendered_val["return_mm_kwargs"], false);
    assert!(rendered_val.get("stream_options").is_none());
    // Original parsed payload is restored in place for any subsequent retry.
    assert_eq!(parsed["stream"], true);
    assert_eq!(parsed["stream_options"]["include_usage"], true);
}

#[test]
fn orinfer_strips_gateway_hints_only_and_restores_for_retries() {
    let mut parsed = json!({
        "model": "public",
        "messages": [{"role": "user", "content": "hello"}],
        "cache_salt": "tenant-1",
        "priority": 1,
        "add_generation_prompt": true,
        "continue_final_message": false,
        "min_p": 0.0,
        "return_mm_kwargs": false
    });
    let original = Bytes::from(serde_json::to_vec(&parsed).unwrap());
    let orinfer_body = mapped_body_in_place(
        &original,
        Some(&mut parsed),
        Some("public"),
        Some("public"),
        false,
        ProviderKind::Orinfer,
    )
    .unwrap();
    let orinfer_val: Value = serde_json::from_slice(&orinfer_body).unwrap();
    for stripped in [
        "cache_salt",
        "priority",
        "add_generation_prompt",
        "continue_final_message",
        "min_p",
        "return_mm_kwargs",
    ] {
        assert!(
            orinfer_val.get(stripped).is_none(),
            "expected {stripped} to be stripped for Orinfer"
        );
    }
    // Restored in place so retrying onto a vLLM node keeps every field intact.
    assert_eq!(parsed["cache_salt"], "tenant-1");
    assert_eq!(parsed["priority"], 1);
    assert_eq!(parsed["add_generation_prompt"], true);

    // Non-default semantics (e.g., min_p > 0 or continue_final_message: true) are preserved
    // so Orinfer rejects them explicitly rather than silently changing generation semantics.
    let semantic = json!({
        "model": "public",
        "messages": [{"role": "user", "content": "hello"}],
        "min_p": 0.1,
        "continue_final_message": true
    });
    let semantic_bytes = Bytes::from(serde_json::to_vec(&semantic).unwrap());
    let forwarded = mapped_body_for_provider(
        &semantic_bytes,
        Some(&semantic),
        Some("public"),
        Some("public"),
        false,
        ProviderKind::Orinfer,
    )
    .unwrap();
    let forwarded_val: Value = serde_json::from_slice(&forwarded).unwrap();
    assert_eq!(forwarded_val["min_p"], 0.1);
    assert_eq!(forwarded_val["continue_final_message"], true);
}
