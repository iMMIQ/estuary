use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode},
    response::Response,
};
use bytes::Bytes;
use serde_json::{Map, Value};
use tracing::{debug, warn};

use crate::{config::ProviderKind, error::GatewayError, server::AppState, time::micros};

use super::headers::{connection_header_names, should_forward_request_header};
use super::response::{BufferedContext, buffered_success_response, proxy_error_response};
use super::streaming::{StreamingContext, streaming_response};
use super::{ProxyRequest, UpstreamResponseMode};

#[allow(clippy::too_many_lines)]
pub(super) async fn proxy_with_retries(
    state: Arc<AppState>,
    mut request: ProxyRequest,
) -> Result<Response, GatewayError> {
    let mut excluded = HashSet::new();
    let mut attempt = 0usize;
    loop {
        let queue_started = Instant::now();
        if let Some(telemetry) = &request.telemetry {
            telemetry.wait_started(false);
        }
        let initial_match = request.precomputed_prefix_match.take();
        let selection = state
            .scheduler
            .acquire_with_prefix_match(
                Some(&request.public_model),
                request.prefix_input.clone(),
                initial_match.as_ref(),
                &excluded,
                request.original_body.len(),
            )
            .await;
        let scheduler_wait = queue_started.elapsed();
        state
            .metrics
            .observe_queue_duration(scheduler_wait.as_secs_f64());
        if let Some(telemetry) = &request.telemetry {
            telemetry.queue(scheduler_wait);
        }
        let mut selection = selection?;
        if let Some(telemetry) = &request.telemetry {
            telemetry.model(&request.public_model);
            telemetry.assign(selection.node.id(), selection.node.instance_id());
            telemetry.route(selection.prefix_match_tokens, selection.prefix_match_chars);
            selection.lease.observation = Some(Arc::clone(telemetry));
        }
        state
            .metrics
            .observe_prefix_match(selection.prefix_match_chars);
        state
            .metrics
            .observe_prefix_match_tokens(selection.prefix_match_tokens);

        let node = Arc::clone(&selection.node);
        let upstream_endpoint = if request.count_tokens {
            "chat/completions/render"
        } else {
            &request.endpoint
        };
        let upstream_url = node
            .upstream_url(upstream_endpoint, request.query.as_deref())
            .map_err(|error| {
                warn!(node = node.id(), error = %error, "failed to build upstream URL");
                GatewayError::Internal
            })?;
        let upstream_body = mapped_body_in_place(
            &request.original_body,
            Some(&mut request.parsed_body),
            selection.upstream_model.as_deref(),
            Some(&request.public_model),
            request.count_tokens,
            node.provider().kind,
        )?;
        let response_mode =
            if request.count_tokens {
                UpstreamResponseMode::TokenCount
            } else {
                request.bridge_context.as_ref().map_or(
                    UpstreamResponseMode::Passthrough,
                    |context| UpstreamResponseMode::ChatBridge {
                        context: Box::new(context.clone()),
                    },
                )
            };
        let upstream_headers = build_upstream_headers(&request, &node);
        let mut log_attempt = request.observation.as_ref().map(|log| {
            let snapshot = node.snapshot();
            let guard = log.attempt(crate::session_log::AttemptRecord {
                number: attempt + 1,
                node: node.id().chars().take(128).collect(),
                node_instance: node.instance_id(),
                provider: serde_json::to_value(node.provider().kind)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default(),
                endpoint: upstream_endpoint.chars().take(128).collect(),
                model: selection
                    .upstream_model
                    .as_ref()
                    .map(|m| m.chars().take(256).collect()),
                adapter: response_mode.name().to_owned(),
                started_at_ms: crate::time::unix_millis(),
                outcome: "started".to_owned(),
                route: serde_json::json!({
                    "score": selection.score,
                    "prefix_match_chars": selection.prefix_match_chars,
                    "prefix_match_tokens": selection.prefix_match_tokens,
                    "active": snapshot.active,
                    "capacity": snapshot.max_concurrency,
                    "upstream_running": snapshot.upstream_running,
                    "upstream_waiting": snapshot.upstream_waiting,
                    "kv_utilization": snapshot.kv_cache_usage,
                    "telemetry_updated_at_ms": snapshot.provider_telemetry_updated_unix_ms
                }),
                ..crate::session_log::AttemptRecord::default()
            });
            guard.update(|record| {
                record
                    .timings_us
                    .insert("scheduler_wait".to_owned(), micros(scheduler_wait));
            });
            guard.input(&upstream_body);
            guard
        });
        let upstream_request = state
            .client
            .request(request.method.clone(), upstream_url)
            .headers(upstream_headers)
            .body(upstream_body);

        attempt += 1;
        let upstream_started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_millis(state.settings.server.upstream_header_timeout_ms),
            upstream_request.send(),
        )
        .await;
        let response = match result {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                selection
                    .lease
                    .record_failure(error.to_string(), &state.settings.health);
                state.metrics.attempt(node.id(), "transport_error");
                if try_retry(
                    error.is_connect(),
                    attempt,
                    &state,
                    &request,
                    node.id(),
                    &mut excluded,
                    &mut log_attempt,
                    "transport_error",
                    "connect_error",
                ) {
                    drop(selection.lease);
                    continue;
                }
                warn!(node = node.id(), error = %error, "upstream request failed");
                return Err(GatewayError::Upstream("transport failure".to_owned()));
            }
            Err(_) => {
                if let Some(log) = &mut log_attempt {
                    log.finish("error", Some("header_timeout"));
                }
                selection
                    .lease
                    .record_failure("upstream response header timeout", &state.settings.health);
                state.metrics.attempt(node.id(), "header_timeout");
                return Err(GatewayError::UpstreamTimeout);
            }
        };

        let status = response.status();
        let header_latency = upstream_started.elapsed();
        if let Some(log) = &log_attempt {
            log.update(|record| {
                record.http_status = Some(status.as_u16());
                record.upstream_request_id = response
                    .headers()
                    .get("x-request-id")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.chars().take(128).collect());
                record
                    .timings_us
                    .insert("headers".to_owned(), micros(header_latency));
            });
        }
        let configured_retry_status = state.settings.retry.statuses.contains(&status.as_u16());
        let overloaded = status == StatusCode::TOO_MANY_REQUESTS
            || (configured_retry_status && !status.is_server_error());
        if overloaded {
            selection.lease.record_overload();
        } else if status.is_server_error() {
            selection.lease.record_failure(
                format!("upstream returned {status}"),
                &state.settings.health,
            );
        }
        state.metrics.attempt(node.id(), status.as_str());

        if try_retry(
            configured_retry_status,
            attempt,
            &state,
            &request,
            node.id(),
            &mut excluded,
            &mut log_attempt,
            "upstream_status",
            status.as_str(),
        ) {
            drop(response);
            drop(selection.lease);
            continue;
        }

        debug!(
            node = node.id(),
            client_endpoint = %request.endpoint,
            upstream_endpoint = %upstream_endpoint,
            adapter = response_mode.name(),
            score = selection.score,
            prefix_match_chars = selection.prefix_match_chars,
            status = %status,
            "upstream selected"
        );
        if !status.is_success() {
            if let Some(telemetry) = &request.telemetry {
                let kind = if status == StatusCode::TOO_MANY_REQUESTS {
                    crate::observability::FailureKind::Overloaded
                } else if status.is_client_error() {
                    crate::observability::FailureKind::Client
                } else {
                    crate::observability::FailureKind::Upstream
                };
                telemetry.failure_kind(kind);
            }
            if let Some(admission) = &request.admission {
                admission.release_bytes();
            }
            if !status.is_server_error() && !overloaded {
                selection.lease.record_success(header_latency);
            }
            return proxy_error_response(
                response,
                selection.lease,
                &state,
                request.client_protocol,
                &request.request_id.0,
                log_attempt,
            )
            .await;
        }
        if !request.streaming {
            let buffered = buffered_success_response(
                response,
                &BufferedContext {
                    state: &state,
                    lease: &selection.lease,
                    node: &node,
                    prefix_input: &request.prefix_input,
                    header_latency,
                    response_mode: &response_mode,
                    public_model: &request.public_model,
                    record_prefix: request.record_prefix,
                },
                log_attempt.as_mut(),
            )
            .await;
            match buffered {
                Ok(response) => {
                    if let Some(admission) = &request.admission {
                        admission.release_bytes();
                    }
                    return Ok(response);
                }
                Err(error) => {
                    if try_retry(
                        true,
                        attempt,
                        &state,
                        &request,
                        node.id(),
                        &mut excluded,
                        &mut log_attempt,
                        "body_error",
                        "body_error",
                    ) {
                        drop(selection.lease);
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        if let Some(admission) = &request.admission {
            admission.release_bytes();
        }
        return Ok(streaming_response(
            response,
            StreamingContext {
                state,
                lease: selection.lease,
                prefix_input: request.prefix_input,
                header_latency,
                upstream_started,
                response_mode,
                public_model: request.public_model,
                record_prefix: request.record_prefix,
                log_attempt,
            },
        ));
    }
}

fn build_upstream_headers(request: &ProxyRequest, node: &crate::node::Node) -> HeaderMap {
    let mut headers = HeaderMap::with_capacity(request.headers.len() + node.headers().len() + 1);
    let connection_headers = connection_header_names(&request.headers);
    for (name, value) in &request.headers {
        if should_forward_request_header(name)
            && !connection_headers
                .as_ref()
                .is_some_and(|set| set.contains(name))
        {
            headers.append(name, value.clone());
        }
    }
    for (name, value) in node.headers() {
        headers.insert(name, value.clone());
    }
    if let Ok(value) = HeaderValue::from_str(&request.request_id.0) {
        headers.insert(HeaderName::from_static("x-gateway-request-id"), value);
    }
    headers
}

#[allow(clippy::too_many_arguments)]
fn try_retry(
    eligible: bool,
    attempt: usize,
    state: &AppState,
    request: &ProxyRequest,
    node_id: &str,
    excluded: &mut HashSet<String>,
    log_attempt: &mut Option<crate::session_log::AttemptGuard>,
    error_class: &str,
    retry_reason: &str,
) -> bool {
    let retryable = eligible
        && attempt < state.settings.retry.max_attempts
        && has_untried_alternative(state, Some(&request.public_model), excluded, node_id);
    if (retryable || error_class != "upstream_status")
        && let Some(log) = log_attempt
    {
        log.finish("error", Some(error_class));
        if retryable {
            log.update(|a| a.retry_reason = Some(retry_reason.to_owned()));
        }
    }
    if !retryable {
        return false;
    }
    if let Some(telemetry) = &request.telemetry {
        let kind = if retry_reason == "429" {
            crate::observability::FailureKind::Overloaded
        } else {
            crate::observability::FailureKind::Upstream
        };
        telemetry.retry_with_kind(kind);
    }
    state.metrics.retry(node_id, retry_reason);
    excluded.insert(node_id.to_owned());
    true
}

pub(super) fn has_untried_alternative(
    state: &AppState,
    model: Option<&str>,
    excluded: &HashSet<String>,
    current: &str,
) -> bool {
    let mut next_excluded = excluded.clone();
    next_excluded.insert(current.to_owned());
    state.scheduler.has_alternative(model, &next_excluded)
}

enum PatchedField {
    Unchanged,
    Inserted,
    Replaced(Value),
}

fn patch_field(object: &mut Map<String, Value>, key: &str, value: Option<Value>) -> PatchedField {
    match value {
        None => PatchedField::Unchanged,
        Some(new) => match object.insert(key.to_owned(), new) {
            Some(old) => PatchedField::Replaced(old),
            None => PatchedField::Inserted,
        },
    }
}

fn remove_field(object: &mut Map<String, Value>, key: &str) -> PatchedField {
    object
        .remove(key)
        .map_or(PatchedField::Unchanged, PatchedField::Replaced)
}

fn should_strip_for_orinfer(key: &str, value: &Value, count_tokens: bool) -> bool {
    match key {
        "cache_salt" | "priority" => true,
        "return_mm_kwargs" => !count_tokens && matches!(value, Value::Null | Value::Bool(false)),
        "add_generation_prompt" => matches!(value, Value::Null | Value::Bool(true)),
        "continue_final_message" => matches!(value, Value::Null | Value::Bool(false)),
        "min_p" => value.is_null() || value.as_f64() == Some(0.0),
        _ => false,
    }
}

const ORINFER_COMPAT_KEYS: [&str; 6] = [
    "cache_salt",
    "priority",
    "return_mm_kwargs",
    "add_generation_prompt",
    "continue_final_message",
    "min_p",
];

fn restore_field(object: &mut Map<String, Value>, key: &str, patched: PatchedField) {
    match patched {
        PatchedField::Unchanged => {}
        PatchedField::Inserted => {
            object.remove(key);
        }
        PatchedField::Replaced(old) => {
            object.insert(key.to_owned(), old);
        }
    }
}

/// Serialize the upstream request body by splicing only the top-level `"model"`
/// bytes when possible, or otherwise temporarily patching only top-level fields
/// (`model`, `return_mm_kwargs`, `stream`, `stream_options`, and strict-schema
/// Orinfer router hints) in place and restoring them afterwards, avoiding a
/// full deep clone of large JSON prompts.
pub(super) fn mapped_body_in_place(
    original: &Bytes,
    parsed: Option<&mut Value>,
    upstream_model: Option<&str>,
    public_model: Option<&str>,
    count_tokens: bool,
    provider_kind: ProviderKind,
) -> Result<Bytes, GatewayError> {
    let needs_orinfer_strip = provider_kind == ProviderKind::Orinfer
        && parsed
            .as_deref()
            .and_then(Value::as_object)
            .is_some_and(|object| {
                ORINFER_COMPAT_KEYS.iter().any(|key| {
                    object
                        .get(*key)
                        .is_some_and(|value| should_strip_for_orinfer(key, value, count_tokens))
                })
            });
    if (upstream_model == public_model || upstream_model.is_none())
        && !count_tokens
        && !needs_orinfer_strip
    {
        return Ok(original.clone());
    }
    let value = parsed.ok_or(GatewayError::InvalidJson)?;
    let object = value.as_object_mut().ok_or_else(|| {
        GatewayError::InvalidRequest("JSON request body must be an object".to_owned())
    })?;
    if !count_tokens
        && !needs_orinfer_strip
        && let Some(target_model) = upstream_model
        && let Some(patched) = replace_top_level_model_bytes(original, target_model)
    {
        return Ok(patched);
    }
    let previous_model = patch_field(object, "model", upstream_model.map(Into::into));
    let previous_mm = patch_field(
        object,
        "return_mm_kwargs",
        count_tokens.then_some(false.into()),
    );
    let previous_stream = patch_field(object, "stream", count_tokens.then_some(false.into()));
    let previous_stream_options = if count_tokens {
        remove_field(object, "stream_options")
    } else {
        PatchedField::Unchanged
    };
    let mut stripped_orinfer = [const { PatchedField::Unchanged }; ORINFER_COMPAT_KEYS.len()];
    if needs_orinfer_strip {
        for (slot, key) in stripped_orinfer.iter_mut().zip(ORINFER_COMPAT_KEYS) {
            if object
                .get(key)
                .is_some_and(|value| should_strip_for_orinfer(key, value, count_tokens))
            {
                *slot = remove_field(object, key);
            }
        }
    }

    let encoded = serde_json::to_vec(&*object)
        .map(Bytes::from)
        .map_err(|_| GatewayError::Internal);

    for (patched, key) in stripped_orinfer.into_iter().zip(ORINFER_COMPAT_KEYS) {
        restore_field(object, key, patched);
    }
    restore_field(object, "stream_options", previous_stream_options);
    restore_field(object, "stream", previous_stream);
    restore_field(object, "return_mm_kwargs", previous_mm);
    restore_field(object, "model", previous_model);
    encoded
}

fn skip_json_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n') {
        i += 1;
    }
    i
}

fn scan_json_string(bytes: &[u8], start: usize) -> Option<(usize, bool)> {
    if bytes.get(start) != Some(&b'"') {
        return None;
    }
    let mut i = start + 1;
    let mut has_escape = false;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => return Some((i + 1, has_escape)),
            b'\\' => {
                has_escape = true;
                i += 2;
                if i > bytes.len() {
                    return None;
                }
            }
            _ => i += 1,
        }
    }
    None
}

fn scan_json_value(bytes: &[u8], start: usize) -> Option<usize> {
    let first = *bytes.get(start)?;
    match first {
        b'"' => scan_json_string(bytes, start).map(|(end, _)| end),
        b'{' | b'[' => {
            let mut depth = 0usize;
            let mut i = start;
            while i < bytes.len() {
                match bytes[i] {
                    b'"' => {
                        let (end, _) = scan_json_string(bytes, i)?;
                        i = end;
                    }
                    b'{' | b'[' => {
                        depth += 1;
                        i += 1;
                    }
                    b'}' | b']' => {
                        depth = depth.checked_sub(1)?;
                        i += 1;
                        if depth == 0 {
                            return Some(i);
                        }
                    }
                    _ => i += 1,
                }
            }
            None
        }
        _ => {
            let mut i = start;
            while i < bytes.len()
                && !matches!(bytes[i], b' ' | b'\t' | b'\r' | b'\n' | b',' | b'}' | b']')
            {
                i += 1;
            }
            (i > start).then_some(i)
        }
    }
}

/// Fast-path rewrite of only the top-level `"model"` field in raw JSON bytes,
/// avoiding full DOM serialization for large prompts when aliasing model names.
/// Returns `None` on any ambiguity so the caller falls back to `serde_json::to_vec`.
fn replace_top_level_model_bytes(original: &[u8], upstream_model: &str) -> Option<Bytes> {
    let mut i = skip_json_ws(original, 0);
    if original.get(i) != Some(&b'{') {
        return None;
    }
    i = skip_json_ws(original, i + 1);
    let mut model_value_span: Option<(usize, usize)> = None;
    let mut first_field = true;
    while i < original.len() {
        if original[i] == b'}' {
            i = skip_json_ws(original, i + 1);
            if i != original.len() {
                return None;
            }
            let (val_start, val_end) = model_value_span?;
            let replacement = serde_json::to_vec(upstream_model).ok()?;
            let mut out =
                Vec::with_capacity(original.len() - (val_end - val_start) + replacement.len());
            out.extend_from_slice(&original[..val_start]);
            out.extend_from_slice(&replacement);
            out.extend_from_slice(&original[val_end..]);
            return Some(Bytes::from(out));
        }
        if !first_field {
            if original[i] != b',' {
                return None;
            }
            i = skip_json_ws(original, i + 1);
        }
        first_field = false;
        let key_start = i;
        let (key_end, key_has_escape) = scan_json_string(original, key_start)?;
        if key_has_escape {
            return None;
        }
        let key_bytes = &original[key_start + 1..key_end - 1];
        i = skip_json_ws(original, key_end);
        if original.get(i) != Some(&b':') {
            return None;
        }
        let val_start = skip_json_ws(original, i + 1);
        let val_end = scan_json_value(original, val_start)?;
        if key_bytes == b"model" {
            if model_value_span.is_some() {
                return None;
            }
            model_value_span = Some((val_start, val_end));
        }
        i = skip_json_ws(original, val_end);
    }
    None
}

#[cfg(test)]
pub(super) fn mapped_body(
    original: &Bytes,
    parsed: Option<&Value>,
    upstream_model: Option<&str>,
    public_model: Option<&str>,
    count_tokens: bool,
) -> Result<Bytes, GatewayError> {
    mapped_body_for_provider(
        original,
        parsed,
        upstream_model,
        public_model,
        count_tokens,
        ProviderKind::Openai,
    )
}

#[cfg(test)]
pub(super) fn mapped_body_for_provider(
    original: &Bytes,
    parsed: Option<&Value>,
    upstream_model: Option<&str>,
    public_model: Option<&str>,
    count_tokens: bool,
    provider_kind: ProviderKind,
) -> Result<Bytes, GatewayError> {
    let mut cloned = parsed.cloned();
    mapped_body_in_place(
        original,
        cloned.as_mut(),
        upstream_model,
        public_model,
        count_tokens,
        provider_kind,
    )
}
