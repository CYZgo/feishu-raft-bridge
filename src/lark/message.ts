/**
 * src/lark/message.ts
 *
 * Extract downstream-relevant fields from a raw LarkMessageEvent. Pure
 * extraction — never downloads attachments or calls any external service.
 * Trimmed from larkway: keeps text extraction + the session-key (threadId)
 * logic, which is what topic continuity depends on.
 */

import type { LarkMessageEvent, LarkMessageResource } from "./transport.js";

export interface ParsedMessage {
  /** Session key — groups all messages in one logical conversation (topic). */
  threadId: string;
  chatId: string;
  messageId: string;
  senderOpenId: string;
  senderName?: string;
  messageType: string;
  mentionedBot: boolean;
  resources: LarkMessageResource[];
  /** Plain text with @-mention placeholders stripped. */
  text: string;
  /** Original event, passed through for logging / debugging. */
  raw: LarkMessageEvent;
}

/** Feishu inserts "@_user_1 " / "@_all " placeholders for @-mentions. */
const AT_PLACEHOLDER_RE = /@_\w+\s*/g;

function stripAtPlaceholders(text: string): string {
  return text.replace(AT_PLACEHOLDER_RE, "").trim();
}

/**
 * The session/topic key for an event — groups all messages of one logical
 * conversation:
 *   - top-level @bot      → no root_id → message_id (this msg IS the topic root)
 *   - reply inside thread → root_id set → root_id (points back to the root @)
 *
 * MUST be used by BOTH the scheduler (run() interrupt grouping) AND session
 * lookup, or the two disagree for "top-level + in-thread reply" and interrupts
 * never match. (Feishu's `thread_id`/`omt_…` differs from the root message id,
 * so keying on thread_id splits them apart — that was the interrupt bug.)
 */
export function sessionKeyOf(event: LarkMessageEvent): string {
  return typeof event.root_id === "string" && event.root_id ? event.root_id : event.message_id;
}

/**
 * Recursively collect text from a parsed Feishu `post` content tree.
 * post content is [[{tag, text?}]] — a 2-D array of paragraph rows.
 * @-mention nodes are skipped (handled by AT_PLACEHOLDER_RE on the final string).
 */
function extractPostText(value: unknown): string {
  if (typeof value === "string") return value;
  if (Array.isArray(value)) {
    return value.map(extractPostText).filter(Boolean).join(" ");
  }
  if (value !== null && typeof value === "object") {
    const obj = value as Record<string, unknown>;
    if (obj["tag"] === "at") return "";
    if (typeof obj["text"] === "string") return obj["text"];
    for (const key of ["content", "elements", "body"]) {
      if (key in obj) return extractPostText(obj[key]);
    }
  }
  return "";
}

/** Parse event.content (a JSON string) and extract plain text (text / post). */
export function extractMessageTextContent(content: string): string {
  let parsed: Record<string, unknown>;
  try {
    parsed = JSON.parse(content) as Record<string, unknown>;
  } catch {
    return stripAtPlaceholders(content);
  }

  let raw = "";
  if (typeof parsed["text"] === "string") {
    // message_type = "text": { "text": "..." }
    raw = parsed["text"];
  } else if (parsed["content"] !== undefined) {
    // message_type = "post": { "title", "content": [[{tag, text}]] }
    raw = extractPostText(parsed["content"]);
  } else {
    // post with a top-level locale key (zh_cn / en_us / ...)
    const locale = parsed["zh_cn"] ?? parsed["en_us"] ?? parsed["zh_hk"] ?? parsed["ja_jp"];
    if (locale !== undefined) raw = extractPostText(locale);
  }

  return stripAtPlaceholders(raw.trim());
}

function collectMessageResources(value: unknown, output: LarkMessageResource[]): void {
  if (Array.isArray(value)) {
    for (const item of value) collectMessageResources(item, output);
    return;
  }
  if (!value || typeof value !== "object") return;
  const object = value as Record<string, unknown>;
  if (typeof object["image_key"] === "string") {
    output.push({ type: "image", fileKey: object["image_key"] });
  }
  if (typeof object["file_key"] === "string") {
    const fileName = object["file_name"] ?? object["name"];
    output.push({
      type: "file",
      fileKey: object["file_key"],
      ...(typeof fileName === "string" && fileName.trim() ? { fileName: fileName.trim() } : {}),
    });
  }
  for (const [key, item] of Object.entries(object)) {
    if (key !== "image_key" && key !== "file_key") collectMessageResources(item, output);
  }
}

export function extractMessageResources(
  messageType: string,
  content: string,
): LarkMessageResource[] {
  if (messageType !== "image" && messageType !== "file" && messageType !== "post") return [];
  let parsed: unknown;
  try {
    parsed = JSON.parse(content) as unknown;
  } catch {
    return [];
  }
  const resources: LarkMessageResource[] = [];
  collectMessageResources(parsed, resources);
  const expectedType = messageType === "image" || messageType === "file" ? messageType : undefined;
  const filtered = expectedType ? resources.filter((item) => item.type === expectedType) : resources;
  return [...new Map(filtered.map((item) => [`${item.type}:${item.fileKey}`, item])).values()];
}

export function parseMessage(event: LarkMessageEvent): ParsedMessage {
  return {
    threadId: sessionKeyOf(event), // same key the scheduler uses (see sessionKeyOf)
    chatId: event.chat_id,
    messageId: event.message_id,
    senderOpenId: event.sender_id,
    senderName: event.sender_name,
    messageType: event.message_type ?? "text",
    mentionedBot: event.mentioned_bot ?? false,
    resources:
      event.resources ?? extractMessageResources(event.message_type ?? "text", event.content),
    text: extractMessageTextContent(event.content),
    raw: event,
  };
}
