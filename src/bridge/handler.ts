import type { CardRenderer } from "../lark/card.js";
import type { ChannelClient } from "../lark/channel.js";
import type { ThreadHistoryMessage } from "../lark/history.js";
import { parseMessage, sessionKeyOf } from "../lark/message.js";
import type { DownloadedResource } from "../lark/resource.js";
import type { LarkMessageEvent, LarkMessageResource } from "../lark/transport.js";
import type { RaftClient, RaftInboxMessage } from "../raft/client.js";
import type {
  BridgeMapping,
  FeishuDeliveryMode,
  PendingFeishuMessage,
  PendingRaftMessage,
  StateStore,
} from "../state/store.js";

const MAX_RESPONSE_TEXT = 16_000;
const STOP_FOLLOWING_COMMAND = "/停止关注";

interface FeishuSource {
  events(): AsyncIterable<LarkMessageEvent>;
  listThreadMessagesBefore(
    threadOrRootId: string,
    beforeMessageId: string,
    quotedMessageId?: string,
  ): Promise<ThreadHistoryMessage[]>;
  downloadResource(
    messageId: string,
    resource: LarkMessageResource,
  ): Promise<DownloadedResource>;
}

interface RaftTransport {
  send(
    target: string,
    body: string,
    attachmentIds?: readonly string[],
  ): Promise<{ messageId: string }>;
  uploadAttachment(
    target: string,
    filePath: string,
    mimeType?: string,
  ): Promise<{ attachmentId: string }>;
  events(): AsyncIterable<RaftInboxMessage>;
  lookupSeq(target: string, messageId: string): Promise<number | undefined>;
}

export interface BridgeHandlerDeps {
  client: ChannelClient | FeishuSource;
  raft: RaftClient | RaftTransport;
  cardRenderer: CardRenderer;
  stateStore: StateStore;
  raftChannel: string;
  targetAgent: string;
  allowedChatIds: ReadonlySet<string>;
  allowedUserOpenIds: ReadonlySet<string>;
  maxConcurrentTopics?: number;
}

function sanitizeUserText(text: string): string {
  return text.replace(/@/g, "＠").trim();
}

function formatHistoryMessage(message: ThreadHistoryMessage, index: number): string {
  const sender = sanitizeUserText(message.senderName) || "未知发送者";
  const text = sanitizeUserText(message.text) || "[空消息]";
  const [firstLine, ...rest] = text.split("\n");
  return [`${index + 1}. ${sender}：${firstLine}`, ...rest.map((line) => `   ${line}`)].join("\n");
}

function withMediaNotes(body: string, mediaNotes: readonly string[]): string {
  if (mediaNotes.length === 0) return body;
  return [body, "", "附件：", ...mediaNotes.map((note) => `- ${note}`)].join("\n");
}

export function buildRaftMessage(
  message: PendingFeishuMessage,
  targetAgent: string,
  history: ThreadHistoryMessage[] = [],
): string {
  const current = sanitizeUserText(message.text) || "[无文字内容]";
  const body =
    history.length === 0
      ? [targetAgent, "", current].join("\n")
      : [
          targetAgent,
          "",
          "以下是该飞书话题在本次 @机器人之前的全部消息，已按时间顺序排列：",
          "",
          ...history.map(formatHistoryMessage),
          "",
          "当前请求：",
          current,
        ].join("\n");
  return withMediaNotes(body, message.mediaNotes ?? []);
}

export function buildBackgroundRaftMessage(message: PendingFeishuMessage): string {
  const sender = sanitizeUserText(message.senderName ?? "") || "飞书群成员";
  const content = sanitizeUserText(message.text) || "[无文字内容]";
  return withMediaNotes(`[飞书话题消息 · ${sender}]\n${content}`, message.mediaNotes ?? []);
}

function appendResponse(existing: string, next: string): string {
  const combined = existing.trim() ? `${existing.trim()}\n\n---\n\n${next.trim()}` : next.trim();
  return combined.length <= MAX_RESPONSE_TEXT
    ? combined
    : `[较早回复已截断]\n\n${combined.slice(combined.length - MAX_RESPONSE_TEXT)}`;
}

function isAllowed(value: string, allowlist: ReadonlySet<string>): boolean {
  return allowlist.size === 0 || allowlist.has(value);
}

function supportedResources(resources: readonly LarkMessageResource[]): LarkMessageResource[] {
  return resources.filter((resource) => resource.type === "image" || resource.type === "file");
}

function legacyQuotedMessageId(message: PendingFeishuMessage): string | undefined {
  if (message.quotedMessageId) return message.quotedMessageId;
  if (
    message.rootId !== message.messageId &&
    (!message.threadId || !message.threadId.startsWith("omt_"))
  ) {
    return message.rootId;
  }
  return undefined;
}

export class BridgeHandler {
  private readonly deps: BridgeHandlerDeps;
  private readonly maxConcurrentTopics: number;
  private readonly topicQueues = new Map<string, Promise<void>>();
  private readonly feishuInFlight = new Set<string>();
  private readonly raftInFlight = new Set<string>();
  private runningTopics = 0;
  private readonly waiters: Array<() => void> = [];
  private closed = false;

  constructor(deps: BridgeHandlerDeps) {
    this.deps = deps;
    this.maxConcurrentTopics = Math.max(1, Math.floor(deps.maxConcurrentTopics ?? 5));
  }

  async run(): Promise<void> {
    await this.replayPendingFeishu();
    await this.replayPendingRaft();
    await Promise.all([this.consumeFeishu(), this.consumeRaft(), this.retryPending()]);
  }

  async close(): Promise<void> {
    this.closed = true;
    await Promise.allSettled([...this.topicQueues.values()]);
  }

  async handleFeishuEvent(event: LarkMessageEvent): Promise<void> {
    const parsed = parseMessage(event);
    if (parsed.raw.chat_type === "p2p") return;
    if (parsed.raw.sender_type === "app") return;
    if (!isAllowed(parsed.chatId, this.deps.allowedChatIds)) {
      console.warn(`[handler] rejected chat_id=${parsed.chatId}`);
      return;
    }
    if (!isAllowed(parsed.senderOpenId, this.deps.allowedUserOpenIds)) {
      console.warn(`[handler] rejected sender_open_id=${parsed.senderOpenId}`);
      return;
    }
    if (this.deps.stateStore.isFeishuProcessed(parsed.messageId)) return;

    const currentRootId = parsed.threadId;
    const mapping = this.deps.stateStore.getMappingByFeishuRoot(currentRootId);
    const isStop = parsed.mentionedBot && parsed.text.trim() === STOP_FOLLOWING_COMMAND;
    let deliveryMode: FeishuDeliveryMode;
    if (isStop) deliveryMode = "stop";
    else if (parsed.mentionedBot) deliveryMode = "request";
    else if (mapping?.following !== false) deliveryMode = mapping ? "background" : "request";
    else return;

    // receive-all mode exposes ordinary messages. An unmapped ordinary message is
    // not a request and is intentionally ignored until somebody explicitly @s.
    if (!parsed.mentionedBot && !mapping) return;

    const resources = supportedResources(parsed.resources);
    if (!parsed.text.trim() && resources.length === 0 && deliveryMode !== "stop") {
      console.warn(`[handler] ignored empty/unsupported message_id=${parsed.messageId}`);
      return;
    }

    const pending: PendingFeishuMessage = {
      messageId: parsed.messageId,
      rootId: currentRootId,
      threadId: event.thread_id,
      chatId: parsed.chatId,
      senderOpenId: parsed.senderOpenId,
      senderName: parsed.senderName,
      text: parsed.text,
      messageType: parsed.messageType,
      mentionedBot: parsed.mentionedBot,
      resources,
      quotedMessageId: event.quoted_message_id,
      deliveryMode,
      isTopLevel: !event.root_id,
      receivedAt: Date.now(),
    };
    await this.deps.stateStore.beginFeishu(pending);
    const stored = this.deps.stateStore
      .pendingFeishuMessages()
      .find((message) => message.messageId === pending.messageId);
    await this.forwardFeishu(stored ?? pending);
  }

  async handleRaftMessage(message: RaftInboxMessage | PendingRaftMessage): Promise<void> {
    if (message.type !== "agent" || message.sender !== this.deps.targetAgent.slice(1)) return;
    const mapping = this.deps.stateStore.getMappingByRaftTarget(message.target);
    if (!mapping || this.deps.stateStore.isRaftProcessed(message.messageId)) return;

    let seq = message.seq;
    if (seq === undefined) {
      try {
        seq = await this.deps.raft.lookupSeq(message.target, message.messageId);
      } catch (error) {
        console.warn(`[handler] failed to resolve Raft seq for ${message.messageId}:`, error);
      }
    }
    const pending: PendingRaftMessage = {
      messageId: message.messageId,
      target: message.target,
      sender: message.sender,
      type: message.type,
      body: message.body,
      time: message.time,
      seq,
      receivedAt: "receivedAt" in message ? message.receivedAt : Date.now(),
    };
    await this.deps.stateStore.beginRaft(pending);
    await this.forwardRaft(pending, mapping);
  }

  private async consumeFeishu(): Promise<void> {
    for await (const event of this.deps.client.events()) {
      if (this.closed) break;
      const key = sessionKeyOf(event);
      const previous = this.topicQueues.get(key) ?? Promise.resolve();
      let acquired = false;
      const current = previous
        .then(async () => {
          await this.acquire();
          acquired = true;
        })
        .then(() => this.handleFeishuEvent(event))
        .catch((error: unknown) => console.error(`[handler] Feishu ${event.message_id} failed:`, error))
        .finally(() => {
          if (acquired) this.release();
          if (this.topicQueues.get(key) === current) this.topicQueues.delete(key);
        });
      this.topicQueues.set(key, current);
    }
  }

  private async consumeRaft(): Promise<void> {
    for await (const message of this.deps.raft.events()) {
      if (this.closed) break;
      try {
        await this.handleRaftMessage(message);
      } catch (error) {
        console.error(`[handler] Raft ${message.messageId} forwarding failed:`, error);
      }
    }
  }

  private async replayPendingFeishu(): Promise<void> {
    for (const pending of this.deps.stateStore.pendingFeishuMessages()) {
      try {
        await this.forwardFeishu(pending);
      } catch (error) {
        console.error(`[handler] pending Feishu ${pending.messageId} replay failed:`, error);
      }
    }
  }

  private async replayPendingRaft(): Promise<void> {
    for (const pending of this.deps.stateStore.pendingRaftMessages()) {
      const mapping = this.deps.stateStore.getMappingByRaftTarget(pending.target);
      if (!mapping) continue;
      try {
        await this.forwardRaft(pending, mapping);
      } catch (error) {
        console.error(`[handler] pending Raft ${pending.messageId} replay failed:`, error);
      }
    }
  }

  private async retryPending(): Promise<void> {
    while (!this.closed) {
      await new Promise<void>((resolve) => setTimeout(resolve, 10_000));
      if (!this.closed) {
        await this.replayPendingFeishu();
        await this.replayPendingRaft();
      }
    }
  }

  private async forwardFeishu(pending: PendingFeishuMessage): Promise<void> {
    if (this.feishuInFlight.has(pending.messageId)) return;
    this.feishuInFlight.add(pending.messageId);
    try {
      await this.forwardFeishuOnce(pending);
    } finally {
      this.feishuInFlight.delete(pending.messageId);
    }
  }

  private async forwardFeishuOnce(pending: PendingFeishuMessage): Promise<void> {
    if (this.deps.stateStore.isFeishuProcessed(pending.messageId)) return;

    const quotedMessageId = legacyQuotedMessageId(pending);
    const rootId = quotedMessageId ? pending.messageId : pending.rootId;
    const existing = this.deps.stateStore.getMappingByFeishuRoot(rootId);
    const mode = pending.deliveryMode ?? "request";

    if (mode === "stop") {
      await this.stopFollowing(pending, rootId, existing);
      return;
    }

    let cardMessageId = pending.cardMessageId;
    if (mode === "request" && !cardMessageId) {
      try {
        cardMessageId = await this.deps.cardRenderer.start(pending.messageId, { replyInThread: true });
        await this.deps.stateStore.setPendingFeishuCard(pending.messageId, cardMessageId);
        pending.cardMessageId = cardMessageId;
      } catch (error) {
        console.error(`[handler] failed to create Feishu card for ${pending.messageId}:`, error);
        throw error;
      }
    }

    try {
      if (mode === "background" && !existing) {
        // A mapping can disappear only if state was externally replaced. Do not
        // turn a silent message into a new request during replay.
        await this.deps.stateStore.completeFeishuFollowing(pending.messageId, rootId, true);
        return;
      }

      if (!existing) {
        const historyContextMessageId =
          quotedMessageId ??
          (pending.threadId?.startsWith("omt_") && rootId !== pending.messageId
            ? rootId
            : undefined);
        const history =
          !pending.isTopLevel || quotedMessageId
            ? await this.deps.client.listThreadMessagesBefore(
                pending.threadId?.startsWith("omt_") ? pending.threadId : rootId,
                pending.messageId,
                historyContextMessageId,
              )
            : [];
        await this.prepareMedia(pending, history, this.deps.raftChannel);
        const sent = await this.deps.raft.send(
          this.deps.raftChannel,
          buildRaftMessage(pending, this.deps.targetAgent, history),
          pending.raftAttachmentIds,
        );
        const now = Date.now();
        const mapping: BridgeMapping = {
          feishuRootMessageId: rootId,
          feishuChatId: pending.chatId,
          feishuMessageId: pending.messageId,
          feishuCardMessageId: cardMessageId,
          feishuSenderOpenId: pending.senderOpenId,
          raftRootMessageId: sent.messageId,
          raftThreadTarget: `${this.deps.raftChannel}:${sent.messageId.slice(0, 8)}`,
          targetAgent: this.deps.targetAgent,
          status: "posted",
          responseText: "",
          following: true,
          createdAt: now,
          lastActiveAt: now,
        };
        await this.deps.stateStore.completeFeishu(pending.messageId, mapping);
        if (cardMessageId) {
          await this.safePatch(cardMessageId, { status: "working", text: "已转交 Raft，等待处理结果..." });
        }
        return;
      }

      await this.prepareMedia(pending, [], existing.raftThreadTarget);
      const body =
        mode === "background"
          ? buildBackgroundRaftMessage(pending)
          : buildRaftMessage(pending, this.deps.targetAgent);
      await this.deps.raft.send(existing.raftThreadTarget, body, pending.raftAttachmentIds);
      const updated: BridgeMapping = {
        ...existing,
        feishuMessageId: pending.messageId,
        feishuSenderOpenId: pending.senderOpenId,
        following: true,
        lastActiveAt: Date.now(),
        lastError: undefined,
        ...(mode === "request"
          ? {
              feishuCardMessageId: cardMessageId,
              status: "running" as const,
              responseText: "",
            }
          : {}),
      };
      await this.deps.stateStore.completeFeishu(pending.messageId, updated);
      if (mode === "request" && cardMessageId) {
        await this.safePatch(cardMessageId, {
          status: "working",
          text: "已收到新的飞书补充，等待处理结果...",
        });
      }
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      await this.deps.stateStore.failFeishu(pending.messageId, rootId, reason);
      if (cardMessageId) {
        await this.safePatch(cardMessageId, {
          status: "failure",
          text: "消息未能转交到 Raft，请稍后重新 @机器人发送。",
          failureReason: reason,
        });
      }
      throw error;
    }
  }

  private async stopFollowing(
    pending: PendingFeishuMessage,
    rootId: string,
    existing: BridgeMapping | undefined,
  ): Promise<void> {
    let cardMessageId = pending.cardMessageId;
    if (!cardMessageId) {
      cardMessageId = await this.deps.cardRenderer.start(pending.messageId, { replyInThread: true });
      await this.deps.stateStore.setPendingFeishuCard(pending.messageId, cardMessageId);
      pending.cardMessageId = cardMessageId;
    }
    await this.deps.stateStore.completeFeishuFollowing(pending.messageId, rootId, false);
    await this.safePatch(cardMessageId, {
      status: "reply",
      text: existing
        ? "已停止关注该话题。后续普通消息不会再同步；再次 @机器人即可恢复。"
        : "该话题尚未开始关注；后续普通消息不会同步。",
    });
  }

  private async prepareMedia(
    pending: PendingFeishuMessage,
    history: readonly ThreadHistoryMessage[],
    target: string,
  ): Promise<void> {
    if (pending.mediaPrepared) return;

    const attachmentIds: string[] = [];
    const notes: string[] = [];
    const sources: Array<{
      messageId: string;
      label: string;
      resources: readonly LarkMessageResource[];
    }> = [
      ...history.map((message) => ({
        messageId: message.messageId,
        label: `历史消息 ${message.senderName}`,
        resources: supportedResources(message.resources),
      })),
      {
        messageId: pending.messageId,
        label: "当前消息",
        resources: supportedResources(pending.resources ?? []),
      },
    ];

    for (const source of sources) {
      for (const resource of source.resources) {
        let downloaded: DownloadedResource | undefined;
        try {
          downloaded = await this.deps.client.downloadResource(source.messageId, resource);
          const uploaded = await this.deps.raft.uploadAttachment(
            target,
            downloaded.path,
            downloaded.mimeType,
          );
          attachmentIds.push(uploaded.attachmentId);
        } catch (error) {
          const reason = error instanceof Error ? error.message : String(error);
          const name = resource.fileName ? ` ${sanitizeUserText(resource.fileName)}` : "";
          notes.push(`${source.label}的${resource.type === "image" ? "图片" : "文件"}${name}转发失败：${reason.slice(0, 300)}`);
        } finally {
          await downloaded?.cleanup().catch((error: unknown) =>
            console.warn(`[handler] temporary resource cleanup failed:`, error),
          );
        }
        pending.raftAttachmentIds = [...attachmentIds];
        pending.mediaNotes = [...notes];
      }
    }

    await this.deps.stateStore.setPendingFeishuMedia(pending.messageId, attachmentIds, notes);
    pending.raftAttachmentIds = [...attachmentIds];
    pending.mediaNotes = [...notes];
    pending.mediaPrepared = true;
  }

  private async forwardRaft(pending: PendingRaftMessage, initial: BridgeMapping): Promise<void> {
    if (this.raftInFlight.has(pending.messageId)) return;
    this.raftInFlight.add(pending.messageId);
    try {
      await this.forwardRaftOnce(pending, initial);
    } finally {
      this.raftInFlight.delete(pending.messageId);
    }
  }

  private async forwardRaftOnce(pending: PendingRaftMessage, initial: BridgeMapping): Promise<void> {
    if (this.deps.stateStore.isRaftProcessed(pending.messageId)) return;
    const mapping = this.deps.stateStore.getMappingByFeishuRoot(initial.feishuRootMessageId) ?? initial;
    let cardMessageId = mapping.feishuCardMessageId;
    if (!cardMessageId) {
      cardMessageId = await this.deps.cardRenderer.start(mapping.feishuMessageId, { replyInThread: true });
      await this.deps.stateStore.setMappingCard(mapping.feishuRootMessageId, cardMessageId);
    }
    const responseText = appendResponse(mapping.responseText, pending.body);
    await this.deps.cardRenderer.patch(cardMessageId, { status: "reply", text: responseText });
    await this.deps.stateStore.completeRaft(
      pending.messageId,
      mapping.feishuRootMessageId,
      responseText,
      pending.seq,
    );
  }

  private async safePatch(
    messageId: string,
    content: Parameters<CardRenderer["patch"]>[1],
  ): Promise<void> {
    try {
      await this.deps.cardRenderer.patch(messageId, content);
    } catch (error) {
      console.error(`[handler] Feishu card ${messageId} patch failed:`, error);
    }
  }

  private acquire(): Promise<void> {
    if (this.runningTopics < this.maxConcurrentTopics) {
      this.runningTopics++;
      return Promise.resolve();
    }
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  private release(): void {
    const next = this.waiters.shift();
    if (next) next();
    else this.runningTopics--;
  }
}
