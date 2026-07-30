import type { ChannelClient } from "../lark/channel.js";
import type { CardRenderer } from "../lark/card.js";
import type { ThreadHistoryMessage } from "../lark/history.js";
import { parseMessage, sessionKeyOf } from "../lark/message.js";
import type { LarkMessageEvent } from "../lark/transport.js";
import type { RaftClient, RaftInboxMessage } from "../raft/client.js";
import type {
  BridgeMapping,
  PendingFeishuMessage,
  PendingRaftMessage,
  StateStore,
} from "../state/store.js";

const MAX_CONCURRENT_TOPICS = 5;
const MAX_RESPONSE_TEXT = 16_000;

interface FeishuSource {
  events(): AsyncIterable<LarkMessageEvent>;
  listThreadMessagesBefore(
    threadOrRootId: string,
    beforeMessageId: string,
  ): Promise<ThreadHistoryMessage[]>;
}

interface RaftTransport {
  send(target: string, body: string): Promise<{ messageId: string }>;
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

export function buildRaftMessage(
  message: PendingFeishuMessage,
  targetAgent: string,
  history: ThreadHistoryMessage[] = [],
): string {
  if (history.length === 0) return [targetAgent, "", sanitizeUserText(message.text)].join("\n");
  return [
    targetAgent,
    "",
    "以下是该飞书话题在本次 @机器人之前的全部消息，已按时间顺序排列：",
    "",
    ...history.map(formatHistoryMessage),
    "",
    "当前请求：",
    sanitizeUserText(message.text),
  ].join("\n");
}

function appendResponse(existing: string, next: string): string {
  const combined = existing.trim() ? `${existing.trim()}\n\n---\n\n${next.trim()}` : next.trim();
  return combined.length <= MAX_RESPONSE_TEXT
    ? combined
    : `[较早回复已截断]\n\n${combined.slice(combined.length - MAX_RESPONSE_TEXT)}`;
}

export class BridgeHandler {
  private readonly deps: BridgeHandlerDeps;
  private readonly topicQueues = new Map<string, Promise<void>>();
  private readonly feishuInFlight = new Set<string>();
  private readonly raftInFlight = new Set<string>();
  private runningTopics = 0;
  private readonly waiters: Array<() => void> = [];
  private closed = false;

  constructor(deps: BridgeHandlerDeps) {
    this.deps = deps;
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
    if (!this.deps.allowedChatIds.has(parsed.chatId)) {
      console.warn(`[handler] rejected chat_id=${parsed.chatId}`);
      return;
    }
    if (!this.deps.allowedUserOpenIds.has(parsed.senderOpenId)) {
      console.warn(`[handler] rejected sender_open_id=${parsed.senderOpenId}`);
      return;
    }
    if (!parsed.text.trim()) {
      console.warn(`[handler] ignored empty message_id=${parsed.messageId}`);
      return;
    }
    if (this.deps.stateStore.isFeishuProcessed(parsed.messageId)) return;

    const pending: PendingFeishuMessage = {
      messageId: parsed.messageId,
      rootId: parsed.threadId,
      threadId: event.thread_id,
      chatId: parsed.chatId,
      senderOpenId: parsed.senderOpenId,
      text: parsed.text,
      isTopLevel: !event.root_id,
      receivedAt: Date.now(),
    };
    await this.deps.stateStore.beginFeishu(pending);
    await this.forwardFeishu(pending);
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
      const current = previous
        .then(() => this.acquire())
        .then(() => this.handleFeishuEvent(event))
        .catch((error: unknown) => console.error(`[handler] Feishu ${event.message_id} failed:`, error))
        .finally(() => {
          this.release();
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
    const existing = this.deps.stateStore.getMappingByFeishuRoot(pending.rootId);
    let cardMessageId = pending.cardMessageId;
    if (!cardMessageId) {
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
      if (pending.isTopLevel || !existing) {
        if (existing) return;
        const history = pending.isTopLevel
          ? []
          : await this.deps.client.listThreadMessagesBefore(
              pending.threadId ?? pending.rootId,
              pending.messageId,
            );
        const sent = await this.deps.raft.send(
          this.deps.raftChannel,
          buildRaftMessage(pending, this.deps.targetAgent, history),
        );
        const now = Date.now();
        const mapping: BridgeMapping = {
          feishuRootMessageId: pending.rootId,
          feishuChatId: pending.chatId,
          feishuMessageId: pending.messageId,
          feishuCardMessageId: cardMessageId,
          feishuSenderOpenId: pending.senderOpenId,
          raftRootMessageId: sent.messageId,
          raftThreadTarget: `${this.deps.raftChannel}:${sent.messageId.slice(0, 8)}`,
          targetAgent: this.deps.targetAgent,
          status: "posted",
          responseText: "",
          createdAt: now,
          lastActiveAt: now,
        };
        await this.deps.stateStore.completeFeishu(pending.messageId, mapping);
        if (cardMessageId) {
          await this.safePatch(cardMessageId, { status: "working", text: "已转交 Raft，等待处理结果..." });
        }
        return;
      }

      await this.deps.raft.send(
        existing.raftThreadTarget,
        buildRaftMessage(pending, this.deps.targetAgent),
      );
      const updated: BridgeMapping = {
        ...existing,
        feishuMessageId: pending.messageId,
        feishuCardMessageId: cardMessageId,
        feishuSenderOpenId: pending.senderOpenId,
        status: "running",
        responseText: "",
        lastActiveAt: Date.now(),
        lastError: undefined,
      };
      await this.deps.stateStore.completeFeishu(pending.messageId, updated);
      if (cardMessageId) {
        await this.safePatch(cardMessageId, {
          status: "working",
          text: "已收到新的飞书补充，等待处理结果...",
        });
      }
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      await this.deps.stateStore.failFeishu(pending.messageId, pending.rootId, reason);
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
      cardMessageId = await this.deps.cardRenderer.start(mapping.feishuRootMessageId, { replyInThread: true });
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
    if (this.runningTopics < MAX_CONCURRENT_TOPICS) {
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
