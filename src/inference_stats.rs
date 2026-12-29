//! Bounded, observational SSE inspection. It never changes or rejects upstream bytes.

use std::{collections::BTreeMap, time::Duration};

use serde_json::{Value, value::RawValue};

const MAX_OBSERVATION_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
#[allow(clippy::struct_field_names)]
pub(crate) struct Usage {
    pub input_tokens: Option<usize>,
    #[serde(rename = "cache_read_tokens")]
    pub cached_tokens: Option<usize>,
    pub cache_write_tokens: Option<usize>,
    pub reasoning_tokens: Option<usize>,
    pub output_tokens: Option<usize>,
}

impl Usage {
    pub fn log_value(self) -> Value {
        let mut value = serde_json::to_value(self).unwrap_or_default();
        value["source"] = "provider_observer".into();
        value["normalization_version"] = 1.into();
        value
    }
    fn observe_reported(&mut self, reported: &ReportedUsage) {
        merge(
            &mut self.input_tokens,
            reported.prompt_tokens.or(reported.input_tokens),
        );
        merge(
            &mut self.output_tokens,
            reported.completion_tokens.or(reported.output_tokens),
        );
        merge(
            &mut self.cache_write_tokens,
            reported.cache_creation_input_tokens.or_else(|| {
                reported
                    .prompt_tokens_details
                    .or(reported.input_tokens_details)
                    .and_then(|details| details.cache_write_tokens.or(details.created_cache_tokens))
            }),
        );
        merge(
            &mut self.reasoning_tokens,
            reported
                .completion_tokens_details
                .or(reported.output_tokens_details)
                .and_then(|details| details.reasoning_tokens),
        );
        merge(
            &mut self.cached_tokens,
            reported
                .prompt_tokens_details
                .or(reported.input_tokens_details)
                .and_then(|details| details.cached_tokens)
                .or(reported.cache_read_input_tokens)
                .or(reported.prompt_cache_hit_tokens),
        );
    }
    pub fn observe(&mut self, value: &Value) {
        for usage in [
            value.get("usage"),
            value.pointer("/message/usage"),
            value.pointer("/response/usage"),
        ]
        .into_iter()
        .flatten()
        {
            self.observe_usage_object(usage);
        }
    }
    pub(crate) fn observe_usage_object(&mut self, usage: &Value) {
        merge(
            &mut self.input_tokens,
            count(usage, "prompt_tokens").or_else(|| count(usage, "input_tokens")),
        );
        merge(
            &mut self.output_tokens,
            count(usage, "completion_tokens").or_else(|| count(usage, "output_tokens")),
        );
        merge(
            &mut self.cache_write_tokens,
            cache_write_tokens(usage).and_then(|n| usize::try_from(n).ok()),
        );
        merge(
            &mut self.reasoning_tokens,
            usage
                .pointer("/completion_tokens_details/reasoning_tokens")
                .or_else(|| usage.pointer("/output_tokens_details/reasoning_tokens"))
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok()),
        );
        merge(
            &mut self.cached_tokens,
            usage
                .pointer("/prompt_tokens_details/cached_tokens")
                .or_else(|| usage.pointer("/input_tokens_details/cached_tokens"))
                .or_else(|| usage.get("cache_read_input_tokens"))
                .or_else(|| usage.get("prompt_cache_hit_tokens"))
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok()),
        );
    }
}

/// Observe usage and engine timings from an already-parsed response JSON object.
pub(crate) fn observe_response_value(value: &Value) -> (Usage, ProviderTimings) {
    let mut usage = Usage::default();
    let mut timings = ProviderTimings::default();
    usage.observe(value);
    timings.observe(value);
    (usage, timings)
}

/// Parse a buffered body once for both usage and engine timings, ignoring
/// response content while deserializing to avoid a second large allocation.
pub(crate) fn observe_response(bytes: &[u8]) -> (Usage, ProviderTimings) {
    let mut usage = Usage::default();
    let mut timings = ProviderTimings::default();
    if let Ok(envelope) = serde_json::from_slice::<Envelope<'_>>(bytes) {
        for nested in [
            Some(&envelope),
            envelope.message.as_deref(),
            envelope.response.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if let Some(reported) = nested.usage.as_ref() {
                usage.observe_reported(reported);
            }
        }
        // Engine timings live on Chat bodies and Responses `response` envelopes.
        for raw in [
            envelope.metrics,
            envelope
                .response
                .as_deref()
                .and_then(|response| response.metrics),
        ]
        .into_iter()
        .flatten()
        {
            timings.observe_raw(raw);
        }
    }
    (usage, timings)
}

#[derive(serde::Deserialize)]
struct Envelope<'a> {
    usage: Option<ReportedUsage>,
    #[serde(borrow)]
    metrics: Option<&'a RawValue>,
    message: Option<Box<Envelope<'a>>>,
    response: Option<Box<Envelope<'a>>>,
}

#[derive(serde::Deserialize)]
struct ReportedUsage {
    prompt_tokens: Option<usize>,
    input_tokens: Option<usize>,
    completion_tokens: Option<usize>,
    output_tokens: Option<usize>,
    prompt_tokens_details: Option<CacheUsage>,
    input_tokens_details: Option<CacheUsage>,
    cache_read_input_tokens: Option<usize>,
    prompt_cache_hit_tokens: Option<usize>,
    cache_creation_input_tokens: Option<usize>,
    completion_tokens_details: Option<ReasoningUsage>,
    output_tokens_details: Option<ReasoningUsage>,
}
#[derive(Clone, Copy, serde::Deserialize)]
struct ReasoningUsage {
    reasoning_tokens: Option<usize>,
}

#[derive(Clone, Copy, serde::Deserialize)]
#[allow(clippy::struct_field_names)]
struct CacheUsage {
    cached_tokens: Option<usize>,
    created_cache_tokens: Option<usize>,
    cache_write_tokens: Option<usize>,
}

/// Only the fixed duration fields are retained; upstream milliseconds become
/// microseconds under separate engine_* keys, never replacing gateway timers.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ProviderTimings {
    values: [Option<u64>; 4],
}

const PROVIDER_TIMING_FIELDS: [(&str, &str); 4] = [
    ("time_to_first_token_ms", "engine_time_to_first_token"),
    ("generation_time_ms", "engine_generation_time"),
    ("queue_time_ms", "engine_queue_time"),
    ("mean_itl_ms", "engine_mean_itl"),
];

impl ProviderTimings {
    pub(crate) fn mean_itl_seconds(self) -> Option<f64> {
        self.values[3].map(|micros| micros as f64 / 1_000_000.0)
    }
    pub fn observe(&mut self, value: &Value) {
        for metrics in [value.get("metrics"), value.pointer("/response/metrics")]
            .into_iter()
            .flatten()
        {
            self.observe_metrics(metrics);
        }
    }

    /// Borrow metrics without allocating response content or unbounded metric
    /// objects. Unknown, malformed and oversized metrics are observational.
    fn observe_raw(&mut self, raw: &RawValue) {
        if raw.get().len() <= MAX_OBSERVATION_BYTES
            && let Ok(reported) = serde_json::from_str::<ReportedTimings>(raw.get())
        {
            self.record_ms([
                reported.time_to_first_token_ms,
                reported.generation_time_ms,
                reported.queue_time_ms,
                reported.mean_itl_ms,
            ]);
        }
    }

    fn observe_metrics(&mut self, metrics: &Value) {
        self.record_ms(
            PROVIDER_TIMING_FIELDS.map(|(source, _)| metrics.get(source).and_then(Value::as_f64)),
        );
    }

    fn record_ms(&mut self, milliseconds: [Option<f64>; 4]) {
        for (slot, ms) in self.values.iter_mut().zip(milliseconds) {
            if let Some(micros) = ms.and_then(micros_from_ms) {
                *slot = Some(micros);
            }
        }
    }

    pub fn write_to(self, timings: &mut BTreeMap<String, u64>) {
        for (value, (_, name)) in self.values.into_iter().zip(PROVIDER_TIMING_FIELDS) {
            if let Some(value) = value {
                timings.insert(name.to_owned(), value);
            }
        }
    }
}

#[derive(serde::Deserialize)]
#[allow(clippy::struct_field_names)]
struct ReportedTimings {
    time_to_first_token_ms: Option<f64>,
    generation_time_ms: Option<f64>,
    queue_time_ms: Option<f64>,
    mean_itl_ms: Option<f64>,
}

/// Milliseconds as `timings_us` microseconds; invalid durations are ignored.
fn micros_from_ms(milliseconds: f64) -> Option<u64> {
    Duration::try_from_secs_f64(milliseconds / 1000.0)
        .ok()
        .map(crate::time::micros)
}

/// Cache-write token aliases across providers, in priority order: the
/// Anthropic top-level field, Chat/Responses `cache_write_tokens`, then legacy
/// `created_cache_tokens` details.
pub(crate) fn cache_write_tokens(usage: &Value) -> Option<u64> {
    usage
        .get("cache_creation_input_tokens")
        .or_else(|| usage.pointer("/prompt_tokens_details/cache_write_tokens"))
        .or_else(|| usage.pointer("/input_tokens_details/cache_write_tokens"))
        .or_else(|| usage.pointer("/prompt_tokens_details/created_cache_tokens"))
        .or_else(|| usage.pointer("/input_tokens_details/created_cache_tokens"))
        .and_then(Value::as_u64)
}

fn count(value: &Value, key: &str) -> Option<usize> {
    value
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
}

fn merge(target: &mut Option<usize>, value: Option<usize>) {
    if let Some(value) = value {
        *target = Some(target.unwrap_or(0).max(value));
    }
}

// These independent observations are not mutually exclusive lifecycle states.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug)]
pub(crate) struct StreamObservation {
    pub generation_events: u64,
    parser: crate::sse::SseParser,
    pub has_output: bool,
    pub terminal_marker_seen: bool,
    pub incomplete: bool,
    pub error_seen: bool,
    pub has_visible_text: bool,
    pub usage: Usage,
    pub provider_timings: ProviderTimings,
}

impl Default for StreamObservation {
    fn default() -> Self {
        Self {
            generation_events: 0,
            parser: crate::sse::SseParser::new(MAX_OBSERVATION_BYTES),
            has_output: false,
            terminal_marker_seen: false,
            incomplete: false,
            error_seen: false,
            has_visible_text: false,
            usage: Usage::default(),
            provider_timings: ProviderTimings::default(),
        }
    }
}

impl StreamObservation {
    pub fn observe_done(&mut self) {
        self.terminal_marker_seen = true;
    }

    pub fn observe_value(&mut self, value: &Value) {
        self.terminal_marker_seen |= matches!(
            value.get("type").and_then(Value::as_str),
            Some("message_stop" | "response.completed")
        );
        self.error_seen |= value.get("error").is_some_and(|error| !error.is_null())
            || matches!(
                value.get("type").and_then(Value::as_str),
                Some("error" | "response.failed" | "response.incomplete")
            );
        self.has_visible_text |= visible_text(value);
        self.usage.observe(value);
        self.provider_timings.observe(value);
        if has_generation(value) {
            self.has_output = true;
            self.generation_events = self.generation_events.saturating_add(1);
        }
    }

    pub fn observe_json(&mut self, data: &[u8]) {
        if data.iter().all(u8::is_ascii_whitespace) {
            return;
        }
        if data == b"[DONE]" {
            self.observe_done();
            return;
        }
        if data.len() > MAX_OBSERVATION_BYTES {
            self.incomplete = true;
            return;
        }
        // Fast zero-allocation borrowed deserialization path for standard SSE
        // frames, falling back to `Value` only for unexpected field schemas.
        if let Ok(envelope) = serde_json::from_slice::<StreamChunkEnvelope<'_>>(data) {
            self.observe_stream_envelope(&envelope);
        } else if let Ok(value) = serde_json::from_slice::<Value>(data) {
            self.observe_value(&value);
        } else {
            self.incomplete = true;
        }
    }

    fn observe_stream_envelope(&mut self, envelope: &StreamChunkEnvelope<'_>) {
        self.terminal_marker_seen |= matches!(
            envelope.event_type,
            StreamEventType::MessageStop | StreamEventType::ResponseCompleted
        );
        self.error_seen |= envelope.error.is_some_and(|raw| raw.get() != "null")
            || matches!(
                envelope.event_type,
                StreamEventType::Error
                    | StreamEventType::ResponseFailed
                    | StreamEventType::ResponseIncomplete
            );
        if let Some(reported) = envelope.usage.as_ref() {
            self.usage.observe_reported(reported);
        }
        if let Some(reported) = envelope.message.as_ref().and_then(|msg| msg.usage.as_ref()) {
            self.usage.observe_reported(reported);
        }
        if let Some(reported) = envelope
            .response
            .as_ref()
            .and_then(|resp| resp.usage.as_ref())
        {
            self.usage.observe_reported(reported);
        }
        if let Some(raw) = envelope.metrics {
            self.provider_timings.observe_raw(raw);
        }
        if let Some(raw) = envelope.response.as_ref().and_then(|resp| resp.metrics) {
            self.provider_timings.observe_raw(raw);
        }
        let visible = envelope.choices.has_visible_text
            || (envelope.event_type == StreamEventType::ContentBlockDelta && envelope.delta.text)
            || (envelope.event_type == StreamEventType::ResponseOutputTextDelta
                && envelope.delta.as_str);
        self.has_visible_text |= visible;
        let generated = envelope.choices.has_generation
            || match envelope.event_type {
                StreamEventType::ContentBlockDelta => {
                    envelope.delta.text || envelope.delta.thinking || envelope.delta.partial_json
                }
                StreamEventType::ContentBlockStart => envelope
                    .content_block
                    .is_some_and(|block| block.text.0 || block.thinking.0 || block.name.0),
                StreamEventType::ResponseOutputTextDelta
                | StreamEventType::ResponseReasoningTextDelta
                | StreamEventType::ResponseReasoningSummaryTextDelta
                | StreamEventType::ResponseFunctionCallArgumentsDelta => envelope.delta.as_str,
                _ => false,
            };
        if generated {
            self.has_output = true;
            self.generation_events = self.generation_events.saturating_add(1);
        }
    }

    pub fn observe_bytes(&mut self, bytes: &[u8]) {
        let mut parser = std::mem::replace(&mut self.parser, crate::sse::SseParser::new(0));
        parser.push(bytes, |event| match event {
            Ok(data) => self.observe_json(data),
            Err(()) => self.incomplete = true,
        });
        self.parser = parser;
    }
}

fn nonempty(value: Option<&Value>) -> bool {
    value
        .and_then(Value::as_str)
        .is_some_and(|text| !text.is_empty())
}

fn has_generation(value: &Value) -> bool {
    if let Some(choices) = value.get("choices").and_then(Value::as_array)
        && choices.iter().any(|choice| {
            nonempty(choice.get("text"))
                || choice.get("delta").is_some_and(|delta| {
                    ["content", "reasoning_content", "reasoning"]
                        .iter()
                        .any(|key| nonempty(delta.get(key)))
                        || delta
                            .get("tool_calls")
                            .and_then(Value::as_array)
                            .is_some_and(|calls| {
                                calls.iter().any(|call| {
                                    nonempty(call.pointer("/function/name"))
                                        || nonempty(call.pointer("/function/arguments"))
                                })
                            })
                        || nonempty(delta.pointer("/function_call/name"))
                        || nonempty(delta.pointer("/function_call/arguments"))
                })
        })
    {
        return true;
    }
    match value.get("type").and_then(Value::as_str) {
        Some("content_block_delta") => ["text", "thinking", "partial_json"]
            .iter()
            .any(|key| nonempty(value.get("delta").and_then(|delta| delta.get(key)))),
        Some("content_block_start") => {
            nonempty(value.pointer("/content_block/text"))
                || nonempty(value.pointer("/content_block/thinking"))
                || nonempty(value.pointer("/content_block/name"))
        }
        Some(
            "response.output_text.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning_summary_text.delta"
            | "response.function_call_arguments.delta",
        ) => nonempty(value.get("delta")),
        _ => false,
    }
}

fn visible_text(value: &Value) -> bool {
    value
        .get("choices")
        .and_then(Value::as_array)
        .is_some_and(|choices| {
            choices.iter().any(|choice| {
                nonempty(choice.pointer("/delta/content")) || nonempty(choice.get("text"))
            })
        })
        || (value.get("type").and_then(Value::as_str) == Some("content_block_delta")
            && nonempty(value.pointer("/delta/text")))
        || (value.get("type").and_then(Value::as_str) == Some("response.output_text.delta")
            && nonempty(value.get("delta")))
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct StreamChunkEnvelope<'a> {
    #[serde(rename = "type")]
    event_type: StreamEventType,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
    choices: ChoicesSummary,
    delta: TopLevelDelta,
    content_block: Option<ContentBlockSummary>,
    usage: Option<ReportedUsage>,
    #[serde(borrow)]
    metrics: Option<&'a RawValue>,
    #[serde(borrow)]
    message: Option<NestedUsageMetrics<'a>>,
    #[serde(borrow)]
    response: Option<NestedUsageMetrics<'a>>,
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct NestedUsageMetrics<'a> {
    usage: Option<ReportedUsage>,
    #[serde(borrow)]
    metrics: Option<&'a RawValue>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum StreamEventType {
    #[default]
    Other,
    MessageStop,
    ResponseCompleted,
    Error,
    ResponseFailed,
    ResponseIncomplete,
    ContentBlockDelta,
    ContentBlockStart,
    ResponseOutputTextDelta,
    ResponseReasoningTextDelta,
    ResponseReasoningSummaryTextDelta,
    ResponseFunctionCallArgumentsDelta,
}

impl<'de> serde::Deserialize<'de> for StreamEventType {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = StreamEventType;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("event type string")
            }
            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(match v {
                    "message_stop" => StreamEventType::MessageStop,
                    "response.completed" => StreamEventType::ResponseCompleted,
                    "error" => StreamEventType::Error,
                    "response.failed" => StreamEventType::ResponseFailed,
                    "response.incomplete" => StreamEventType::ResponseIncomplete,
                    "content_block_delta" => StreamEventType::ContentBlockDelta,
                    "content_block_start" => StreamEventType::ContentBlockStart,
                    "response.output_text.delta" => StreamEventType::ResponseOutputTextDelta,
                    "response.reasoning_text.delta" => StreamEventType::ResponseReasoningTextDelta,
                    "response.reasoning_summary_text.delta" => {
                        StreamEventType::ResponseReasoningSummaryTextDelta
                    }
                    "response.function_call_arguments.delta" => {
                        StreamEventType::ResponseFunctionCallArgumentsDelta
                    }
                    _ => StreamEventType::Other,
                })
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StreamEventType::Other)
            }
            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(StreamEventType::Other)
            }
            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(StreamEventType::Other)
            }
            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(StreamEventType::Other)
            }
            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(StreamEventType::Other)
            }
            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(StreamEventType::Other)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(StreamEventType::Other)
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(StreamEventType::Other)
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Clone, Copy, Default)]
struct NonEmptyStr(bool);

impl<'de> serde::Deserialize<'de> for NonEmptyStr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = NonEmptyStr;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("optional string")
            }
            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(NonEmptyStr(!v.is_empty()))
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(NonEmptyStr(false))
            }
            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(NonEmptyStr(false))
            }
            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(NonEmptyStr(false))
            }
            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(NonEmptyStr(false))
            }
            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(NonEmptyStr(false))
            }
            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(NonEmptyStr(false))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(NonEmptyStr(false))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(NonEmptyStr(false))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Clone, Copy, Default)]
struct ChoicesSummary {
    has_generation: bool,
    has_visible_text: bool,
}

impl<'de> serde::Deserialize<'de> for ChoicesSummary {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = ChoicesSummary;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("choices array")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut summary = ChoicesSummary::default();
                while let Some(choice) = seq.next_element::<ChoiceSummary>()? {
                    let visible = choice.text.0 || choice.delta.is_some_and(|d| d.content.0);
                    let generated = visible
                        || choice.delta.is_some_and(|d| {
                            d.reasoning_content.0
                                || d.reasoning.0
                                || d.tool_calls.0
                                || d.function_call
                                    .is_some_and(|fc| fc.name.0 || fc.arguments.0)
                        });
                    summary.has_visible_text |= visible;
                    summary.has_generation |= generated;
                }
                Ok(summary)
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(ChoicesSummary::default())
            }
            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(ChoicesSummary::default())
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct ChoiceSummary {
    text: NonEmptyStr,
    delta: Option<ChoiceDeltaSummary>,
}

#[derive(Clone, Copy, Default, serde::Deserialize)]
#[serde(default)]
struct ChoiceDeltaSummary {
    content: NonEmptyStr,
    reasoning_content: NonEmptyStr,
    reasoning: NonEmptyStr,
    tool_calls: ToolCallsSummary,
    function_call: Option<FunctionCallSummary>,
}

#[derive(Clone, Copy, Default)]
struct ToolCallsSummary(bool);

impl<'de> serde::Deserialize<'de> for ToolCallsSummary {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = ToolCallsSummary;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("tool_calls array")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut any = false;
                while let Some(call) = seq.next_element::<ToolCallItemSummary>()? {
                    any |= call.function.is_some_and(|fc| fc.name.0 || fc.arguments.0);
                }
                Ok(ToolCallsSummary(any))
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(ToolCallsSummary(false))
            }
            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(ToolCallsSummary(false))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct ToolCallItemSummary {
    function: Option<FunctionCallSummary>,
}

#[derive(Clone, Copy, Default, serde::Deserialize)]
#[serde(default)]
struct FunctionCallSummary {
    name: NonEmptyStr,
    arguments: NonEmptyStr,
}

#[derive(Clone, Copy, Default, serde::Deserialize)]
#[serde(default)]
struct ContentBlockSummary {
    text: NonEmptyStr,
    thinking: NonEmptyStr,
    name: NonEmptyStr,
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, Default)]
struct TopLevelDelta {
    as_str: bool,
    text: bool,
    thinking: bool,
    partial_json: bool,
}

impl<'de> serde::Deserialize<'de> for TopLevelDelta {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = TopLevelDelta;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("delta string or object")
            }
            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(TopLevelDelta {
                    as_str: !v.is_empty(),
                    ..TopLevelDelta::default()
                })
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut delta = TopLevelDelta::default();
                while let Some(key) = map.next_key::<&str>()? {
                    match key {
                        "text" => delta.text |= map.next_value::<NonEmptyStr>()?.0,
                        "thinking" => delta.thinking |= map.next_value::<NonEmptyStr>()?.0,
                        "partial_json" => delta.partial_json |= map.next_value::<NonEmptyStr>()?.0,
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(delta)
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(TopLevelDelta::default())
            }
            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(TopLevelDelta::default())
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragmented_sse_skips_metadata_and_observes_generation_and_usage() {
        let mut observation = StreamObservation::default();
        let stream = concat!(
            ": heartbeat\r\n\r\n",
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\r\n\r\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\r\n\r\n",
            "data: {\"usage\":{\"prompt_tokens\":42,\"completion_tokens\":7,\"prompt_tokens_details\":{\"cached_tokens\":32}}}\n\n",
            "data: [DONE]\n\n",
        );
        for byte in stream.as_bytes() {
            observation.observe_bytes(&[*byte]);
        }
        assert!(observation.has_output);
        assert_eq!(observation.usage.input_tokens, Some(42));
        assert_eq!(observation.usage.cached_tokens, Some(32));
        assert_eq!(observation.usage.output_tokens, Some(7));
    }

    #[test]
    fn metadata_and_keepalives_are_not_generation() {
        for data in [
            r#"{"type":"ping"}"#,
            r#"{"type":"message_start","message":{"usage":{"input_tokens":9,"output_tokens":0}}}"#,
            r#"{"type":"response.created"}"#,
            r#"{"choices":[{"delta":{"role":"assistant","content":""}}]}"#,
        ] {
            let mut observation = StreamObservation::default();
            observation.observe_json(data.as_bytes());
            assert!(!observation.has_output, "{data}");
        }
    }

    #[test]
    fn reasoning_tools_and_native_protocols_count_as_generation() {
        for data in [
            r#"{"choices":[{"delta":{"reasoning_content":"think"}}]}"#,
            r#"{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"{"}}]}}]}"#,
            r#"{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"think"}}"#,
            r#"{"type":"response.output_text.delta","delta":"answer"}"#,
        ] {
            let mut observation = StreamObservation::default();
            observation.observe_json(data.as_bytes());
            assert!(observation.has_output, "{data}");
        }
    }

    #[test]
    fn oversized_or_invalid_events_do_not_prevent_later_observation() {
        let mut observation = StreamObservation::default();
        observation.observe_bytes(b"data: ");
        observation.observe_bytes(&vec![b'x'; MAX_OBSERVATION_BYTES * 2]);
        assert!(observation.parser.buffered_bytes() <= MAX_OBSERVATION_BYTES);
        observation
            .observe_bytes(b"\n\ndata: invalid\n\ndata: {\"choices\":[{\"text\":\"ok\"}]}\n\n");
        assert!(observation.has_output);
    }

    #[test]
    fn cr_line_endings_and_multiline_json_are_observed() {
        let mut observation = StreamObservation::default();
        observation.observe_bytes(b"data: {\rdata: \"choices\": [{\"text\": \"answer\"}]}\r\r");
        assert!(observation.has_output);
    }

    #[test]
    fn buffered_usage_ignores_content_and_extracts_native_and_responses_fields() {
        let usage = observe_response(br#"{"content":[{"text":"answer"}],"usage":{"input_tokens":12,"cache_read_input_tokens":8,"output_tokens":4}}"#).0;
        assert_eq!(usage.input_tokens, Some(12));
        assert_eq!(usage.cached_tokens, Some(8));
        assert_eq!(usage.output_tokens, Some(4));
        let usage = observe_response(br#"{"response":{"usage":{"input_tokens":20,"input_tokens_details":{"cached_tokens":16},"output_tokens":5}}}"#).0;
        assert_eq!(usage.cached_tokens, Some(16));
        assert_eq!(usage.output_tokens, Some(5));
        assert_eq!(observe_response(b"invalid").0.output_tokens, None);
    }

    #[test]
    fn vllm_cache_creation_is_observed_in_buffered_and_streamed_usage() {
        let value = serde_json::json!({"usage":{"prompt_tokens":100,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":40,"created_cache_tokens":32}}});
        let buffered = observe_response(&serde_json::to_vec(&value).unwrap()).0;
        let mut streamed = Usage::default();
        streamed.observe(&value);
        for usage in [buffered, streamed] {
            assert_eq!(usage.input_tokens, Some(100));
            assert_eq!(usage.cached_tokens, Some(40));
            assert_eq!(usage.cache_write_tokens, Some(32));
            assert_eq!(usage.log_value()["input_tokens"], 100);
        }
    }

    #[test]
    fn responses_cache_writes_and_engine_timings_are_bounded_and_observational() {
        for writes in [0, 32] {
            let response = serde_json::json!({"usage":{"input_tokens":100,"output_tokens":4,"input_tokens_details":{"cached_tokens":40,"cache_write_tokens":writes}},"metrics":{"time_to_first_token_ms":12.5,"generation_time_ms":30,"queue_time_ms":0,"mean_itl_ms":1.25,"tokens_per_second":100,"unknown":42}});
            for value in [
                response.clone(),
                serde_json::json!({"type":"response.completed","response":response}),
            ] {
                let bytes = serde_json::to_vec(&value).unwrap();
                let (buffered_usage, buffered_timings) = observe_response(&bytes);
                let mut streamed = StreamObservation::default();
                streamed.observe_json(&bytes);
                for usage in [buffered_usage, streamed.usage] {
                    assert_eq!(usage.cache_write_tokens, Some(writes));
                    assert_eq!(usage.cached_tokens, Some(40));
                    assert_eq!(usage.log_value()["input_tokens"], 100);
                }
                for timings in [buffered_timings, streamed.provider_timings] {
                    let mut recorded = BTreeMap::from([("total".to_owned(), 123)]);
                    timings.write_to(&mut recorded);
                    assert_eq!(recorded.len(), 5);
                    assert_eq!(recorded["total"], 123);
                    assert_eq!(recorded["engine_time_to_first_token"], 12_500);
                    assert_eq!(recorded["engine_generation_time"], 30_000);
                    assert_eq!(recorded["engine_queue_time"], 0);
                    assert_eq!(recorded["engine_mean_itl"], 1_250);
                }
            }
        }
        for metrics in [
            serde_json::json!(null),
            serde_json::json!("invalid"),
            serde_json::json!({"queue_time_ms":-1,"mean_itl_ms":1e300,"generation_time_ms":"invalid","time_to_first_token_ms":null}),
            serde_json::json!({"queue_time_ms":1,"unknown":"x".repeat(MAX_OBSERVATION_BYTES)}),
        ] {
            let bytes = serde_json::to_vec(
                &serde_json::json!({"usage":{"input_tokens":7},"metrics":metrics}),
            )
            .unwrap();
            let (usage, timings) = observe_response(&bytes);
            let mut recorded = BTreeMap::new();
            timings.write_to(&mut recorded);
            assert!(recorded.is_empty());
            assert_eq!(usage.input_tokens, Some(7));
        }
    }
}
