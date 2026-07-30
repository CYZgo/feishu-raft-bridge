import { extractMessageTextContent } from "./message.js";

export interface ThreadHistoryMessage {
  messageId: string;
  senderName: string;
  messageType: string;
  text: string;
}

interface RawThreadMessage {
  message_id?: string;
  thread_id?: string;
  msg_type?: string;
  deleted?: boolean;
  sender?: {
    id?: string;
    sender_type?: string;
    name?: string;
    sender_name?: string;
  };
  body?: { content?: string };
}

interface MessageResponse {
  code?: number;
  msg?: string;
  data?: {
    has_more?: boolean;
    page_token?: string;
    items?: RawThreadMessage[];
  };
}

export interface ThreadMessageApi {
  get(payload: { path: { message_id: string } }): Promise<MessageResponse>;
  list(payload: {
    params: {
      container_id_type: string;
      container_id: string;
      sort_type: "ByCreateTimeAsc";
      page_size: number;
      page_token?: string;
    };
  }): Promise<MessageResponse>;
}

export interface ThreadHistoryOptions {
  attempts?: number;
  retryDelayMs?: number;
}

const TYPE_LABELS: Record<string, string> = {
  audio: "音频消息",
  file: "文件",
  image: "图片",
  media: "视频消息",
  merge_forward: "合并转发消息",
  share_chat: "群名片",
  share_user: "个人名片",
  sticker: "表情消息",
  system: "系统消息",
};

function parseContent(content: string): Record<string, unknown> | undefined {
  try {
    const value = JSON.parse(content) as unknown;
    return value && typeof value === "object" && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

function collectCardText(value: unknown, output: string[]): void {
  if (Array.isArray(value)) {
    for (const item of value) collectCardText(item, output);
    return;
  }
  if (!value || typeof value !== "object") return;
  const object = value as Record<string, unknown>;
  if (typeof object["content"] === "string") output.push(object["content"]);
  for (const item of Object.values(object)) collectCardText(item, output);
}

export function renderHistoricalMessage(
  messageType: string,
  content: string,
  deleted = false,
): string {
  if (deleted) return "[已删除消息]";
  if (messageType === "text" || messageType === "post") {
    return extractMessageTextContent(content) || `[空${messageType === "post" ? "富文本" : "文本"}消息]`;
  }
  const parsed = parseContent(content);
  if (messageType === "interactive") {
    const parts: string[] = [];
    collectCardText(parsed, parts);
    const unique = [...new Set(parts.map((item) => item.trim()).filter(Boolean))];
    return unique.length > 0 ? `[卡片消息] ${unique.join(" / ")}` : "[卡片消息]";
  }
  const label = TYPE_LABELS[messageType] ?? `${messageType || "未知类型"}消息`;
  const fileName = parsed?.["file_name"] ?? parsed?.["name"];
  return typeof fileName === "string" && fileName.trim()
    ? `[${label}：${fileName.trim()}]`
    : `[${label}]`;
}

function ensureSuccess(response: MessageResponse, operation: string): void {
  if (response.code === undefined || response.code === 0) return;
  throw new Error(`Feishu ${operation} failed (${response.code}): ${response.msg ?? "unknown error"}`);
}

async function resolveThreadId(api: ThreadMessageApi, threadOrRootId: string): Promise<string> {
  if (threadOrRootId.startsWith("omt_")) return threadOrRootId;
  const response = await api.get({ path: { message_id: threadOrRootId } });
  ensureSuccess(response, `message.get ${threadOrRootId}`);
  const threadId = response.data?.items?.find((item) => item.thread_id)?.thread_id;
  if (!threadId) throw new Error(`Feishu root message ${threadOrRootId} has no thread_id`);
  return threadId;
}

async function listAllThreadMessages(
  api: ThreadMessageApi,
  threadId: string,
): Promise<RawThreadMessage[]> {
  const messages: RawThreadMessage[] = [];
  const seenTokens = new Set<string>();
  let pageToken: string | undefined;
  do {
    const response = await api.list({
      params: {
        container_id_type: "thread",
        container_id: threadId,
        sort_type: "ByCreateTimeAsc",
        page_size: 50,
        ...(pageToken ? { page_token: pageToken } : {}),
      },
    });
    ensureSuccess(response, `message.list thread ${threadId}`);
    messages.push(...(response.data?.items ?? []));
    if (!response.data?.has_more) break;
    const nextToken = response.data.page_token;
    if (!nextToken || seenTokens.has(nextToken)) {
      throw new Error(`Feishu thread ${threadId} returned an invalid pagination token`);
    }
    seenTokens.add(nextToken);
    pageToken = nextToken;
  } while (pageToken);
  return messages;
}

function senderLabel(
  message: RawThreadMessage,
  aliases: Map<string, string>,
  counters: Map<string, number>,
): string {
  const name = message.sender?.name ?? message.sender?.sender_name;
  if (name?.trim()) return name.trim();
  const base =
    message.sender?.sender_type === "app"
      ? "应用"
      : message.sender?.sender_type === "system"
        ? "系统"
        : "群成员";
  const senderId = message.sender?.id;
  if (!senderId || base === "系统") return base;
  const key = `${message.sender?.sender_type ?? "user"}:${senderId}`;
  const existing = aliases.get(key);
  if (existing) return existing;
  const next = (counters.get(base) ?? 0) + 1;
  counters.set(base, next);
  const alias = `${base} ${next}`;
  aliases.set(key, alias);
  return alias;
}

export async function fetchThreadMessagesBefore(
  api: ThreadMessageApi,
  threadOrRootId: string,
  beforeMessageId: string,
  opts: ThreadHistoryOptions = {},
): Promise<ThreadHistoryMessage[]> {
  const threadId = await resolveThreadId(api, threadOrRootId);
  const attempts = Math.max(1, opts.attempts ?? 3);
  for (let attempt = 1; attempt <= attempts; attempt++) {
    const messages = await listAllThreadMessages(api, threadId);
    const currentIndex = messages.findIndex((item) => item.message_id === beforeMessageId);
    if (currentIndex >= 0) {
      const aliases = new Map<string, string>();
      const counters = new Map<string, number>();
      return messages.slice(0, currentIndex).map((item) => ({
        messageId: item.message_id ?? "unknown",
        senderName: senderLabel(item, aliases, counters),
        messageType: item.msg_type ?? "unknown",
        text: renderHistoricalMessage(
          item.msg_type ?? "unknown",
          item.body?.content ?? "",
          item.deleted,
        ),
      }));
    }
    if (attempt < attempts) {
      await new Promise<void>((resolve) =>
        setTimeout(resolve, (opts.retryDelayMs ?? 300) * attempt),
      );
    }
  }
  throw new Error(`current Feishu message ${beforeMessageId} was not found in thread ${threadId}`);
}
