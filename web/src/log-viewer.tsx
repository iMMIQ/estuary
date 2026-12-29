import { SegmentedControl } from "@mantine/core";
import { type ReactNode, useMemo, useState } from "react";
import { useTranslation } from "./i18n";
import { CopyButton } from "./ui";

export function formatDurationUs(value: number | undefined): string {
  return value === undefined ? "—" : `${(value / 1000).toFixed(1)} ms`;
}

function timingTone(name: string): string {
  if (name.includes("queue") || name.includes("ingress_wait")) return "queue";
  if (
    name.includes("first_token") ||
    name.includes("first_output") ||
    name.includes("tokenization")
  )
    return "prefill";
  if (name.includes("generation") || name.includes("itl")) return "decode";
  if (name === "total") return "total";
  return "";
}

export function LatencyWaterfall({ timings }: { timings: Record<string, number> }) {
  const { t } = useTranslation();
  const entries = Object.entries(timings);
  const maxUs = Math.max(1, timings.total ?? 0, ...entries.map(([, value]) => value));

  return (
    <div className="waterfall-list">
      {entries.map(([name, value]) => {
        const pct = value <= 0 ? 0 : Math.max(2, Math.min(100, (value / maxUs) * 100));
        return (
          <div className="waterfall-row" key={name}>
            <span className="waterfall-label">
              {t(`logs.timing.${name}`, { defaultValue: name })}
            </span>
            <div className="waterfall-bar-track" aria-hidden="true">
              <div
                className={`waterfall-bar-fill ${timingTone(name)}`}
                style={{ width: `${pct}%` }}
              />
            </div>
            <span className="waterfall-value">{formatDurationUs(value)}</span>
          </div>
        );
      })}
    </div>
  );
}

const JSON_TOKEN_REGEX =
  /("(?:\\u[a-fA-F0-9]{4}|\\[^u]|[^\\"])*"(?:\s*:)?|\b(?:true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)/g;

export function JsonHighlight({ value }: { value: unknown }) {
  const { t } = useTranslation();
  const formatted = useMemo(() => JSON.stringify(value, null, 2) ?? String(value), [value]);

  const nodes = useMemo<ReactNode[]>(() => {
    const out: ReactNode[] = [];
    let lastIndex = 0;
    let keyIndex = 0;
    for (const match of formatted.matchAll(JSON_TOKEN_REGEX)) {
      const token = match[0];
      const start = match.index ?? 0;
      if (start > lastIndex) out.push(formatted.slice(lastIndex, start));
      let cls = "json-number";
      if (token.startsWith('"')) {
        cls = token.endsWith(":") ? "json-key" : "json-string";
      } else if (token === "true" || token === "false") {
        cls = "json-bool";
      } else if (token === "null") {
        cls = "json-null";
      }
      out.push(
        <span key={keyIndex++} className={cls}>
          {token}
        </span>,
      );
      lastIndex = start + token.length;
    }
    if (lastIndex < formatted.length) out.push(formatted.slice(lastIndex));
    return out;
  }, [formatted]);

  return (
    <div className="code-block-wrap">
      <div className="code-block-actions">
        <CopyButton value={formatted} label={t("logs.copyJson")} />
      </div>
      <pre className="json-pre">{nodes}</pre>
    </div>
  );
}

interface ChatMessage {
  id: string;
  role: string;
  text: string;
}

function stringifyPart(part: unknown): string {
  if (typeof part === "string") return part;
  if (!part || typeof part !== "object") return "";
  const record = part as Record<string, unknown>;
  if (typeof record.text === "string") return record.text;
  if (typeof record.thinking === "string") return `[thinking]\n${record.thinking}`;
  if (typeof record.content === "string") return record.content;
  if (record.type === "tool_use" || record.type === "function_call") {
    return `[tool: ${String(record.name ?? "call")}] ${JSON.stringify(record.input ?? record.arguments ?? {})}`;
  }
  return JSON.stringify(record);
}

function normalizeContent(value: unknown): string {
  if (typeof value === "string") return value;
  if (Array.isArray(value)) {
    return value
      .map(stringifyPart)
      .filter((text) => text.length > 0)
      .join("\n\n");
  }
  if (value && typeof value === "object") return stringifyPart(value);
  return "";
}

function extractChatMessages(content: unknown): {
  messages: ChatMessage[];
  richConversation: boolean;
} {
  if (!content || typeof content !== "object" || Array.isArray(content)) {
    return { messages: [], richConversation: false };
  }
  const obj = content as Record<string, unknown>;
  const messages: ChatMessage[] = [];
  let richConversation = false;
  let seq = 0;

  if (typeof obj.system === "string" && obj.system.trim()) {
    messages.push({ id: `m-${seq++}`, role: "system", text: obj.system });
    richConversation = true;
  } else if (typeof obj.instructions === "string" && obj.instructions.trim()) {
    messages.push({ id: `m-${seq++}`, role: "system", text: obj.instructions });
    richConversation = true;
  }

  if (Array.isArray(obj.messages)) {
    richConversation = true;
    for (const item of obj.messages) {
      if (!item || typeof item !== "object") continue;
      const msg = item as Record<string, unknown>;
      const text = normalizeContent(msg.content);
      if (text) {
        messages.push({
          id: `m-${seq++}`,
          role: typeof msg.role === "string" ? msg.role : "user",
          text,
        });
      }
    }
  }

  if (Array.isArray(obj.choices)) {
    richConversation = true;
    for (const item of obj.choices) {
      if (!item || typeof item !== "object") continue;
      const choice = item as Record<string, unknown>;
      const message = (choice.message ?? choice.delta) as Record<string, unknown> | undefined;
      if (message) {
        const text = normalizeContent(message.content ?? message.reasoning_content);
        if (text) {
          messages.push({
            id: `m-${seq++}`,
            role: typeof message.role === "string" ? message.role : "assistant",
            text,
          });
        }
      }
    }
  }

  if (Array.isArray(obj.output)) {
    richConversation = true;
    for (const item of obj.output) {
      if (!item || typeof item !== "object") continue;
      const entry = item as Record<string, unknown>;
      const text = normalizeContent(entry.content ?? entry.text ?? entry.summary);
      if (text) {
        messages.push({
          id: `m-${seq++}`,
          role: typeof entry.role === "string" ? entry.role : "assistant",
          text,
        });
      }
    }
  }

  if (Array.isArray(obj.content)) {
    const text = normalizeContent(obj.content);
    if (text) {
      richConversation = true;
      messages.push({
        id: `m-${seq++}`,
        role: typeof obj.role === "string" ? obj.role : "assistant",
        text,
      });
    }
  }

  if (messages.length === 0 && typeof obj.input === "string" && obj.input.trim()) {
    messages.push({ id: `m-${seq++}`, role: "user", text: obj.input });
  } else if (messages.length === 0 && Array.isArray(obj.input)) {
    richConversation = true;
    for (const item of obj.input) {
      if (typeof item === "string") {
        messages.push({ id: `m-${seq++}`, role: "user", text: item });
      } else if (item && typeof item === "object") {
        const entry = item as Record<string, unknown>;
        const text = normalizeContent(entry.content ?? entry.text);
        if (text) {
          messages.push({
            id: `m-${seq++}`,
            role: typeof entry.role === "string" ? entry.role : "user",
            text,
          });
        }
      }
    }
  }

  return { messages, richConversation };
}

function roleClass(role: string): string {
  const lowered = role.toLowerCase();
  if (lowered === "system" || lowered === "developer") return "role-system";
  if (lowered === "assistant") return "role-assistant";
  if (lowered === "tool") return "role-tool";
  return "role-user";
}

export function PayloadViewer({ content }: { content: unknown }) {
  const { t } = useTranslation();
  const { messages, richConversation } = useMemo(() => extractChatMessages(content), [content]);
  const [mode, setMode] = useState<"preview" | "raw">(richConversation ? "preview" : "raw");

  return (
    <div className="log-payload-body">
      {messages.length > 0 && (
        <div style={{ marginBottom: 12 }}>
          <SegmentedControl
            size="xs"
            radius="sm"
            value={mode}
            onChange={(value) => setMode(value as "preview" | "raw")}
            data={[
              { value: "preview", label: t("logs.viewPreview") },
              { value: "raw", label: t("logs.viewRaw") },
            ]}
          />
        </div>
      )}
      {mode === "preview" && messages.length > 0 ? (
        <div className="chat-preview">
          {messages.map((message) => (
            <div key={message.id} className={`chat-bubble ${roleClass(message.role)}`}>
              <span className="chat-bubble-role">{message.role}</span>
              <div className="chat-bubble-text">{message.text}</div>
            </div>
          ))}
        </div>
      ) : (
        <JsonHighlight value={content} />
      )}
    </div>
  );
}
