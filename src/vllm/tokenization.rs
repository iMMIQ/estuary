use std::{mem::size_of, num::NonZeroUsize, sync::Arc};

use anyhow::{Context, Result, bail};
use lru::LruCache;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Map, Value as JsonValue};

use crate::{
    node::Node,
    prefix::{CanonicalValue, has_media},
};

#[cfg(test)]
use crate::prefix::CanonicalObject;

use super::{
    MAX_MANAGEMENT_BODY_BYTES, MAX_TOKENIZATION_CACHE_BYTES, TOKENIZATION_CACHE_ENTRY_OVERHEAD,
    read_bounded_response,
};

#[cfg(test)]
pub(super) struct PreparedTokenization {
    pub(super) path: String,
    pub(super) fallback: Option<Map<String, JsonValue>>,
}

const NON_FALLBACK_CHAT_FIELDS: [&str; 6] = [
    "tool_choice",
    "parallel_tool_calls",
    "reasoning_effort",
    "response_format",
    "structured_outputs",
    "truncate_prompt_tokens",
];

const LEGACY_CHAT_FIELDS: [&str; 8] = [
    "tools",
    "add_generation_prompt",
    "continue_final_message",
    "add_special_tokens",
    "chat_template",
    "chat_template_kwargs",
    "media_io_kwargs",
    "mm_processor_kwargs",
];

pub(super) fn tokenization_route_and_key<'a>(
    endpoint: &str,
    body: &JsonValue,
    tokenize_path: &'a str,
    public_model: &str,
    upstream_model: &str,
    generation: u64,
) -> Option<(&'a str, [u8; 32])> {
    if has_media(body) {
        return None;
    }
    let object = body.as_object()?;
    let path = if endpoint == "chat/completions" {
        "/v1/chat/completions/render"
    } else if endpoint == "completions" {
        object.get("prompt")?.as_str()?;
        tokenize_path
    } else {
        return None;
    };

    let mut hasher = blake3::Hasher::new();
    for value in [path, public_model] {
        hasher.update(value.as_bytes());
        hasher.update(&[0]);
    }
    hasher.update(&generation.to_le_bytes());

    let model_val = JsonValue::String(upstream_model.to_owned());
    let false_val = JsonValue::Bool(false);
    let mut entries: Vec<(&str, &JsonValue)> = if endpoint == "chat/completions" {
        let mut list = Vec::with_capacity(object.len() + 2);
        for (k, v) in object {
            if k != "model" && k != "return_mm_kwargs" {
                list.push((k.as_str(), v));
            }
        }
        list.push(("model", &model_val));
        list.push(("return_mm_kwargs", &false_val));
        list
    } else {
        let mut list = Vec::with_capacity(3);
        list.push(("model", &model_val));
        list.push(("prompt", object.get("prompt")?));
        if let Some(v) = object.get("add_special_tokens") {
            list.push(("add_special_tokens", v));
        }
        list
    };
    entries.sort_unstable_by_key(|(k, _)| *k);
    let _ = serde_json::to_writer(&mut hasher, &SortedBorrowedObject(&entries));
    Some((path, *hasher.finalize().as_bytes()))
}

struct SortedBorrowedObject<'a>(&'a [(&'a str, &'a JsonValue)]);

impl serde::Serialize for SortedBorrowedObject<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for &(key, value) in self.0 {
            map.serialize_entry(key, &CanonicalValue(value))?;
        }
        map.end()
    }
}

pub(super) fn build_primary_payload(
    endpoint: &str,
    body: &JsonValue,
    upstream_model: &str,
) -> Option<Map<String, JsonValue>> {
    let mut payload = if endpoint == "chat/completions" {
        let mut payload = body.as_object()?.clone();
        payload.insert("return_mm_kwargs".into(), false.into());
        payload
    } else {
        tokenize_payload(endpoint, body)?
    };
    payload.insert(
        "model".to_owned(),
        JsonValue::String(upstream_model.to_owned()),
    );
    Some(payload)
}

pub(super) fn build_chat_fallback_payload(
    endpoint: &str,
    body: &JsonValue,
    upstream_model: &str,
) -> Option<Map<String, JsonValue>> {
    if endpoint != "chat/completions"
        || NON_FALLBACK_CHAT_FIELDS
            .iter()
            .any(|key| body.get(*key).is_some_and(|value| !value.is_null()))
    {
        return None;
    }
    let mut fallback = tokenize_payload(endpoint, body)?;
    fallback.insert(
        "model".to_owned(),
        JsonValue::String(upstream_model.to_owned()),
    );
    Some(fallback)
}

/// Prepare the actual Chat or Completions payload once for the selected pool.
#[cfg(test)]
pub(super) fn prepare_tokenization(
    endpoint: &str,
    body: &JsonValue,
    tokenize_path: &str,
) -> Option<PreparedTokenization> {
    // Token IDs alone cannot describe multimodal cache keys (extra_keys).
    if has_media(body) {
        return None;
    }
    let fallback = if endpoint == "chat/completions"
        && !NON_FALLBACK_CHAT_FIELDS
            .iter()
            .any(|key| body.get(*key).is_some_and(|value| !value.is_null()))
    {
        tokenize_payload(endpoint, body)
    } else {
        None
    };
    let path = if endpoint == "chat/completions" {
        body.as_object()?;
        "/v1/chat/completions/render".to_owned()
    } else {
        tokenize_payload(endpoint, body)?;
        tokenize_path.to_owned()
    };
    Some(PreparedTokenization { path, fallback })
}

pub(super) fn tokenize_payload(endpoint: &str, body: &JsonValue) -> Option<Map<String, JsonValue>> {
    let object = body.as_object()?;
    let mut payload = Map::new();
    match endpoint {
        "chat/completions" => {
            if object
                .get("documents")
                .is_some_and(|value| !value.is_null())
            {
                return None;
            }
            payload.insert("messages".to_owned(), object.get("messages")?.clone());
            for key in LEGACY_CHAT_FIELDS {
                if let Some(value) = object.get(key) {
                    payload.insert(key.to_owned(), value.clone());
                }
            }
        }
        "completions" => {
            payload.insert(
                "prompt".to_owned(),
                JsonValue::String(object.get("prompt")?.as_str()?.to_owned()),
            );
            if let Some(value) = object.get("add_special_tokens") {
                payload.insert("add_special_tokens".to_owned(), value.clone());
            }
        }
        _ => return None,
    }
    Some(payload)
}

pub(super) fn pretokenized_completion(body: &JsonValue) -> Option<Vec<u64>> {
    body.get("prompt")?
        .as_array()?
        .iter()
        .map(JsonValue::as_u64)
        .collect()
}

#[derive(Deserialize)]
struct TokenizeResponse {
    #[serde(alias = "token_ids")]
    tokens: Vec<u64>,
}

pub(super) async fn request_tokenization(
    client: &Client,
    node: &Node,
    endpoint: &str,
    path: &str,
    body: &JsonValue,
    upstream_model: &str,
) -> Result<Arc<[u64]>> {
    let payload = build_primary_payload(endpoint, body, upstream_model)
        .ok_or_else(|| anyhow::anyhow!("unsupported tokenization payload"))?;
    let mut response = send_tokenization(client, node, path, &payload).await?;
    // Lazily build legacy `/tokenize` payload only if `/render` is unavailable.
    if matches!(response.status().as_u16(), 403 | 404 | 405 | 501)
        && let Some(fallback) = build_chat_fallback_payload(endpoint, body, upstream_model)
    {
        response =
            send_tokenization(client, node, &node.provider().tokenize_path, &fallback).await?;
    }
    let response = response.error_for_status()?;
    if response
        .content_length()
        .is_some_and(|length| length > MAX_MANAGEMENT_BODY_BYTES as u64)
    {
        bail!("vLLM tokenize response is too large");
    }
    let body = read_bounded_response(response, "vLLM tokenize response").await?;
    let response: TokenizeResponse =
        serde_json::from_slice(&body).context("invalid tokenization JSON")?;
    if response.tokens.is_empty() {
        bail!("tokenization returned no tokens");
    }
    Ok(response.tokens.into())
}

async fn send_tokenization(
    client: &Client,
    node: &Node,
    path: &str,
    payload: &Map<String, JsonValue>,
) -> Result<reqwest::Response> {
    let url = node.provider_url(path)?;
    Ok(node
        .apply_headers(client.post(url).json(payload))
        .send()
        .await?)
}

#[cfg(test)]
pub(super) fn tokenization_key(
    endpoint: &str,
    public_model: &str,
    generation: u64,
    payload: &Map<String, JsonValue>,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for value in [endpoint, public_model] {
        hasher.update(value.as_bytes());
        hasher.update(&[0]);
    }
    hasher.update(&generation.to_le_bytes());
    let _ = serde_json::to_writer(&mut hasher, &CanonicalObject(payload));
    *hasher.finalize().as_bytes()
}

#[derive(Debug)]
pub(super) struct TokenizationCache {
    pub(super) values: LruCache<[u8; 32], (Arc<[u64]>, usize)>,
    pub(super) used_bytes: usize,
    pub(super) max_bytes: usize,
}

impl TokenizationCache {
    pub(super) fn new(capacity: usize) -> Self {
        Self::with_max_bytes(capacity, MAX_TOKENIZATION_CACHE_BYTES)
    }

    pub(super) fn with_max_bytes(capacity: usize, max_bytes: usize) -> Self {
        Self {
            values: LruCache::new(NonZeroUsize::new(capacity).expect("cache capacity is positive")),
            used_bytes: 0,
            max_bytes,
        }
    }

    pub(super) fn raise_capacity(&mut self, capacity: usize) {
        if capacity > self.values.cap().get() {
            self.values
                .resize(NonZeroUsize::new(capacity).expect("cache capacity is positive"));
        }
    }

    pub(super) fn get(&mut self, key: &[u8; 32]) -> Option<Arc<[u64]>> {
        self.values.get(key).map(|(tokens, _)| Arc::clone(tokens))
    }

    pub(super) fn insert(&mut self, key: [u8; 32], tokens: Arc<[u64]>) {
        let bytes = TOKENIZATION_CACHE_ENTRY_OVERHEAD
            .saturating_add(tokens.len().saturating_mul(size_of::<u64>()));
        if let Some((_, previous_bytes)) = self.values.pop(&key) {
            self.used_bytes = self.used_bytes.saturating_sub(previous_bytes);
        }
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        if let Some((_, (_, evicted_bytes))) = self.values.push(key, (tokens, bytes)) {
            self.used_bytes = self.used_bytes.saturating_sub(evicted_bytes);
        }
        while self.used_bytes > self.max_bytes {
            let Some((_, (_, evicted_bytes))) = self.values.pop_lru() else {
                break;
            };
            self.used_bytes = self.used_bytes.saturating_sub(evicted_bytes);
        }
    }
}
