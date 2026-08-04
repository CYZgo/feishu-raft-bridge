/**
 * src/lark/channel.ts
 *
 * Channel-SDK-backed transport — both inbound (events) and outbound (card
 * create/patch) route through ONE live WebSocket handle from the vendored
 * Feishu SDK's `createLarkChannel`.
 *
 * Why the SDK: it reconnects unconditionally on WS close (never inspects the
 * close code, never exits the process), which is exactly the stability the
 * bridge needs for a long-running listener. A silent-deaf watchdog rebuilds
 * connections that stop receiving events after a reconnect.
 */

import { createLarkChannel } from "@larksuiteoapi/node-sdk";
import type { LarkMessageEvent, LarkMessageResource } from "./transport.js";
import { AsyncQueue } from "./transport.js";
import type { OutboundCardClient } from "./card.js";
import {
  fetchThreadMessagesBefore,
  type ThreadHistoryMessage,
  type ThreadMessageApi,
} from "./history.js";
import {
  downloadMessageResource,
  type DownloadedResource,
  type MessageResourceApi,
} from "./resource.js";

// ---------------------------------------------------------------------------
// Minimal structural slice of the SDK surface we touch.
// (The SDK's aggregated .d.ts is huge; declare only what we use and cast to it.)
// ---------------------------------------------------------------------------

interface ChannelNormalizedMessage {
  messageId?: string;
  chatId?: string;
  chatType?: string;
  senderId?: string;
  senderName?: string;
  threadId?: string;
  rootId?: string;
  createTime?: number;
  content?: string;
  rawContentType?: string;
  mentionedBot?: boolean;
  resources?: LarkMessageResource[];
  /** Raw im.message.receive_v1 event body (present when includeRawInMessage). */
  raw?: unknown;
}

interface RawReplyResult {
  data?: { message_id?: string };
}

interface LarkChannel {
  botIdentity?: { openId?: string; name?: string } | null;
  on(event: "message", handler: (msg: ChannelNormalizedMessage) => void): void;
  on(event: "reconnecting" | "reconnected", handler: () => void): void;
  on(event: "error", handler: (err: { code?: string; message?: string }) => void): void;
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  updateCard(messageId: string, card: object): Promise<void>;
  rawClient: {
    im: {
      v1: {
        message: {
          reply(payload: {
            path: { message_id: string };
            data: { content: string; msg_type: string; reply_in_thread?: boolean };
          }): Promise<RawReplyResult>;
        };
        messageResource: MessageResourceApi;
      };
    };
  };
}

/** Strip the SDK's normalized `<at ...>name</at>` markup from synthesized text. */
function stripAtMarkup(s: string): string {
  return s.replace(/<at\b[^>]*>.*?<\/at>/gi, "").replace(/<at\b[^>]*\/>/gi, "").trim();
}

function stripNormalizedArtifacts(s: string, botName?: string): string {
  let value = stripAtMarkup(s)
    .replace(/!\[[^\]]*\]\([^)]*\)/g, "")
    .replace(/<file\b[^>]*\/?\s*>/gi, "");
  if (botName) {
    const escaped = botName.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    value = value.replace(new RegExp(`@${escaped}\\s*`, "g"), "");
  }
  return value.trim();
}

/**
 * Reconstruct a LarkMessageEvent from the SDK's raw event body, preserving the
 * raw `content` JSON + `root_id` (critical: parseMessage derives the session key
 * from root_id, so an in-thread reply must resolve to the same key as the @ that
 * opened the topic). Falls back to the SDK's normalized fields when raw is absent.
 */
export function channelMsgToLarkEvent(
  msg: ChannelNormalizedMessage,
  botName?: string,
): LarkMessageEvent | null {
  const raw = msg.raw as
    | {
        event?: {
          message?: Record<string, unknown>;
          sender?: { sender_id?: { open_id?: string }; sender_type?: string };
        };
        message?: Record<string, unknown>;
        sender?: { sender_id?: { open_id?: string }; sender_type?: string };
      }
    | undefined;
  const envelope = raw?.event ?? raw;
  const m = envelope?.message;
  const senderOpenId = envelope?.sender?.sender_id?.open_id ?? msg.senderId;

  const message_id = (m?.["message_id"] as string) ?? msg.messageId;
  const chat_id = (m?.["chat_id"] as string) ?? msg.chatId;
  if (!message_id || !chat_id || !senderOpenId) return null; // can't route without these

  const rawThreadId = (m?.["thread_id"] as string) ?? msg.threadId;
  const thread_id = rawThreadId?.startsWith("omt_") ? rawThreadId : undefined;
  const rawRootId = (m?.["root_id"] as string) ?? msg.rootId ?? undefined;
  const root_id = thread_id ? rawRootId : undefined;
  const quoted_message_id = !thread_id ? rawRootId : undefined;

  const rawContent = typeof m?.["content"] === "string" ? (m["content"] as string) : undefined;
  const content = rawContent ?? JSON.stringify({
    text: stripNormalizedArtifacts(msg.content ?? "", msg.mentionedBot ? botName : undefined),
  });

  return {
    message_id,
    chat_id,
    chat_type: (m?.["chat_type"] as string) ?? msg.chatType ?? "group",
    thread_id,
    root_id,
    quoted_message_id,
    sender_id: senderOpenId,
    sender_name: msg.senderName,
    sender_type: envelope?.sender?.sender_type,
    message_type: (m?.["message_type"] as string) ?? msg.rawContentType ?? "text",
    mentioned_bot: msg.mentionedBot ?? false,
    resources: msg.resources ?? [],
    mentions: (m?.["mentions"] as LarkMessageEvent["mentions"]) ?? undefined,
    content,
    create_time: (m?.["create_time"] as string) ?? String(msg.createTime ?? Date.now()),
  };
}

export function applyFetchedMessageRelation(
  event: LarkMessageEvent,
  relation: { thread_id?: string; root_id?: string },
): LarkMessageEvent {
  const threadId = relation.thread_id?.startsWith("omt_") ? relation.thread_id : undefined;
  if (threadId) {
    return {
      ...event,
      thread_id: threadId,
      root_id: relation.root_id,
      quoted_message_id: undefined,
    };
  }
  if (event.quoted_message_id || !relation.root_id) return event;
  return { ...event, quoted_message_id: relation.root_id };
}

// ---------------------------------------------------------------------------
// ChannelClient
// ---------------------------------------------------------------------------

export interface ChannelClientOptions {
  appId: string;
  appSecret: string;
  /** Allowed group chat_ids; empty = all groups. */
  allowedChatIds: ReadonlySet<string>;
  /** Receive ordinary group messages so mapped topics can be followed. */
  receiveAllMessages?: boolean;
  /**
   * 失聪看门狗阈值(ms)。WS 重连后,飞书网关偶尔会停止往新连接推事件(服务端
   * slot cycling),SDK 不会报错 → bot 静默失聪,@ 消息收不到直到下次重连。
   * 看门狗:**在发生过重连、且此后超过 staleMs 没有任何入站**时,主动重建 channel。
   * 「发生过重连」这个前提避免误杀长期空闲(但健康)的连接。
   * 默认 90000(90s)。设 0 关闭。env FCB_CHANNEL_STALE_MS 覆盖。
   */
  channelStaleMs?: number;
}

const STALE_CHECK_INTERVAL_MS = 30_000;
const DEFAULT_CHANNEL_STALE_MS = 90_000;

export function resolveStaleMs(ctorValue?: number): number {
  let raw: number;
  if (ctorValue !== undefined) raw = ctorValue;
  else {
    const env = process.env["FRB_CHANNEL_STALE_MS"];
    const parsed = env !== undefined ? Number(env) : Number.NaN;
    raw = Number.isFinite(parsed) ? parsed : DEFAULT_CHANNEL_STALE_MS;
  }
  return Number.isFinite(raw) && raw > 0 ? raw : 0;
}

/**
 * Pure predicate: should the silent-deaf watchdog rebuild the channel now?
 * True only when connected, not already rebuilding/closed, a reconnect has
 * happened SINCE the last inbound (suspected deaf), and silence ≥ staleMs.
 * The "reconnect since last inbound" gate keeps a stable idle connection
 * (no reconnects) from ever churning. Exported for unit testing.
 */
export function shouldRebuildChannel(a: {
  connected: boolean;
  rebuilding: boolean;
  closed: boolean;
  lastInboundAt: number;
  lastReconnectAt: number;
  now: number;
  staleMs: number;
}): boolean {
  return (
    a.staleMs > 0 &&
    a.connected &&
    !a.rebuilding &&
    !a.closed &&
    a.lastReconnectAt > a.lastInboundAt &&
    a.now - a.lastInboundAt > a.staleMs
  );
}

export class ChannelClient {
  private readonly opts: ChannelClientOptions;
  private readonly queue = new AsyncQueue<LarkMessageEvent>();
  private inboundTail: Promise<void> = Promise.resolve();
  private channel: LarkChannel | null = null;
  private connected = false;
  private closed = false;
  /** ms epoch of the most recent inbound message (advances only on real @). */
  private lastInboundAt = Date.now();
  /** ms epoch of the most recent SDK "reconnected" event (0 = never). */
  private lastReconnectAt = 0;
  /** True while a channel rebuild is in flight (gates the watchdog). */
  private rebuilding = false;
  private staleTimer: ReturnType<typeof setInterval> | null = null;

  constructor(opts: ChannelClientOptions) {
    if (!opts.appId || !opts.appSecret) {
      throw new Error("[channel] appId + appSecret are required");
    }
    this.opts = opts;
  }

  isConnected(): boolean {
    return this.connected;
  }

  async listThreadMessagesBefore(
    threadOrRootId: string,
    beforeMessageId: string,
    quotedMessageId?: string,
  ): Promise<ThreadHistoryMessage[]> {
    await this.connect();
    if (!this.channel) throw new Error("[channel] cannot read thread history while disconnected");
    return fetchThreadMessagesBefore(
      this.channel.rawClient.im.v1.message as unknown as ThreadMessageApi,
      threadOrRootId,
      beforeMessageId,
      {},
      quotedMessageId,
    );
  }

  async downloadResource(
    messageId: string,
    resource: LarkMessageResource,
  ): Promise<DownloadedResource> {
    await this.connect();
    if (!this.channel) throw new Error("[channel] cannot download a resource while disconnected");
    return downloadMessageResource(this.channel.rawClient.im.v1.messageResource, messageId, resource);
  }

  /** Async iterator over inbound @-mention events. Connects on first call. */
  async *events(): AsyncIterable<LarkMessageEvent> {
    await this.connect();
    while (!this.closed) {
      const r = await this.queue.next();
      if (r.done) return;
      yield r.value;
    }
  }

  /** Idempotently open the WS (+ arm the silent-deaf watchdog). */
  async connect(): Promise<void> {
    if (this.closed || this.connected) return;
    await this.connectChannel();
  }

  private async connectChannel(): Promise<void> {
    const log = (s: string) => console.log(`[channel] ${s}`);
    const channel = createLarkChannel({
      appId: this.opts.appId,
      appSecret: this.opts.appSecret,
      policy: {
        requireMention: !this.opts.receiveAllMessages,
        respondToMentionAll: Boolean(this.opts.receiveAllMessages),
        dmMode: "disabled",
        groupAllowlist: [...this.opts.allowedChatIds],
      },
      includeRawInMessage: true,
    } as Parameters<typeof createLarkChannel>[0]) as unknown as LarkChannel;

    channel.on("message", (msg) => {
      if (this.closed) return;
      this.lastInboundAt = Date.now(); // inbound arrived → reset watchdog high-water mark
      const ev = channelMsgToLarkEvent(msg, channel.botIdentity?.name);
      if (!ev) {
        log(`dropped unmappable message ${String(msg.messageId ?? "?")}`);
        return;
      }
      if (ev.sender_type === "app" || ev.sender_id === channel.botIdentity?.openId) return;
      const dispatch = this.inboundTail.then(async () => {
        let resolved = ev;
        if (!ev.thread_id) {
          try {
            const api = channel.rawClient.im.v1.message as unknown as ThreadMessageApi;
            const response = await api.get({ path: { message_id: ev.message_id } });
            const item = response.data?.items?.[0];
            if (item) resolved = applyFetchedMessageRelation(ev, item);
          } catch (error) {
            log(
              `message relation lookup failed for ${ev.message_id}: ${error instanceof Error ? error.message : String(error)}`,
            );
          }
        }
        if (this.closed) return;
        log(
          `dispatching message_id=${resolved.message_id} root_id=${resolved.root_id ?? "·"} thread_id=${resolved.thread_id ?? "·"}`,
        );
        this.queue.push(resolved);
      });
      this.inboundTail = dispatch.catch((error: unknown) =>
        log(`message dispatch failed: ${error instanceof Error ? error.message : String(error)}`),
      );
    });
    channel.on("reconnecting", () => log("WS reconnecting…"));
    channel.on("reconnected", () => {
      log("WS reconnected ✓");
      // Record the reconnect. We do NOT rebuild here (that self-feeds a storm);
      // the watchdog rebuilds only if NO inbound arrives within staleMs after this.
      this.lastReconnectAt = Date.now();
    });
    channel.on("error", (e) => log(`WS error (non-fatal): ${e?.code ?? ""} ${e?.message ?? ""}`));

    this.channel = channel;
    await channel.connect();
    this.connected = true;
    // Fresh connection isn't immediately judged stale.
    this.lastInboundAt = Date.now();
    log(`connected as ${channel.botIdentity?.name ?? "?"} (${channel.botIdentity?.openId ?? "?"})`);

    // (Re)arm the silent-deaf watchdog. clearInterval first so a rebuild never leaks a timer.
    if (this.staleTimer) {
      clearInterval(this.staleTimer);
      this.staleTimer = null;
    }
    const staleMs = resolveStaleMs(this.opts.channelStaleMs);
    if (staleMs > 0) {
      this.staleTimer = setInterval(() => {
        if (this.shouldRebuild(staleMs, Date.now())) void this.rebuildChannel();
      }, STALE_CHECK_INTERVAL_MS);
      this.staleTimer.unref();
    }
  }

  /**
   * Rebuild ONLY when: connected, not already rebuilding/closed, a reconnect has
   * happened SINCE the last inbound (lastReconnectAt > lastInboundAt = suspected
   * deaf), and that silence has lasted staleMs. The "reconnect since last inbound"
   * gate is what keeps a stable idle connection (no reconnects) from churning.
   */
  private shouldRebuild(staleMs: number, now: number): boolean {
    return shouldRebuildChannel({
      connected: this.connected,
      rebuilding: this.rebuilding,
      closed: this.closed,
      lastInboundAt: this.lastInboundAt,
      lastReconnectAt: this.lastReconnectAt,
      now,
      staleMs,
    });
  }

  /**
   * Silent-deaf recovery: tear down the (apparently deaf) handle and build a
   * fresh one. Only the channel handle is replaced — the queue is untouched, so
   * in-flight turns + ordering survive. Never throws out of the interval.
   */
  private async rebuildChannel(): Promise<void> {
    const log = (s: string) => console.log(`[channel] ${s}`);
    this.rebuilding = true;
    try {
      log(`inbound silent ${Date.now() - this.lastInboundAt}ms after a reconnect — rebuilding channel (silent-deaf guard)`);
      try {
        await this.channel?.disconnect();
      } catch {
        // ignore: handle is being replaced anyway
      }
      this.connected = false;
      if (this.closed) return;
      await this.connectChannel(); // re-handshake, re-subscribe, re-arm watchdog
    } catch (e) {
      log(`channel rebuild failed (will retry next tick): ${e instanceof Error ? e.message : String(e)}`);
    } finally {
      this.rebuilding = false;
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    if (this.staleTimer) {
      clearInterval(this.staleTimer);
      this.staleTimer = null;
    }
    this.queue.close();
    try {
      await this.channel?.disconnect();
    } catch {
      // best-effort: handle is being torn down anyway
    }
    this.connected = false;
  }

  /**
   * Outbound card transport bound to this same channel handle. card.ts owns all
   * card-JSON building; this only delivers the leaf network calls.
   */
  outboundCardClient(): OutboundCardClient {
    const getChannel = (): LarkChannel => {
      if (!this.channel) throw new Error("[channel] outbound called before connect()");
      return this.channel;
    };
    return {
      async createCard(replyToMessageId, cardJson, opts) {
        const res = await getChannel().rawClient.im.v1.message.reply({
          path: { message_id: replyToMessageId },
          data: {
            content: cardJson,
            msg_type: "interactive",
            reply_in_thread: opts.replyInThread,
          },
        });
        const messageId = res.data?.message_id;
        if (!messageId) {
          throw new Error(`[channel] reply returned no message_id (replyTo=${replyToMessageId})`);
        }
        return { messageId };
      },
      async patchCard(messageId, cardJson) {
        // updateCard takes an OBJECT — parse the stringified card (passing a
        // string would double-encode and Feishu rejects it).
        await getChannel().updateCard(messageId, JSON.parse(cardJson) as object);
      },
    };
  }
}
