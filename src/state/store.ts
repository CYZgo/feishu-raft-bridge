import { appendFile, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import type { LarkMessageResource } from "../lark/transport.js";

export type BridgeStatus = "received" | "posted" | "running" | "replied" | "failed";

export interface BridgeMapping {
  feishuRootMessageId: string;
  feishuChatId: string;
  feishuMessageId: string;
  feishuCardMessageId?: string;
  feishuSenderOpenId: string;
  raftRootMessageId: string;
  raftThreadTarget: string;
  targetAgent: string;
  status: BridgeStatus;
  lastRaftSeq?: number;
  responseText: string;
  /** Missing in pre-0.4 snapshots; missing is interpreted as true. */
  following?: boolean;
  createdAt: number;
  lastActiveAt: number;
  lastError?: string;
}

export type FeishuDeliveryMode = "request" | "background" | "stop";

export interface PendingFeishuMessage {
  messageId: string;
  rootId: string;
  threadId?: string;
  chatId: string;
  senderOpenId: string;
  senderName?: string;
  text: string;
  messageType?: string;
  mentionedBot?: boolean;
  resources?: LarkMessageResource[];
  quotedMessageId?: string;
  deliveryMode?: FeishuDeliveryMode;
  isTopLevel: boolean;
  receivedAt: number;
  cardMessageId?: string;
  mediaPrepared?: boolean;
  raftAttachmentIds?: string[];
  mediaNotes?: string[];
}

export interface PendingRaftMessage {
  messageId: string;
  target: string;
  sender: string;
  type: string;
  body: string;
  time: string;
  seq?: number;
  receivedAt: number;
}

interface Snapshot {
  version: 1;
  mappings: Record<string, BridgeMapping>;
  processedFeishuIds: Record<string, number>;
  processedRaftIds: Record<string, number>;
  pendingFeishu: Record<string, PendingFeishuMessage>;
  pendingRaft: Record<string, PendingRaftMessage>;
}

type StoreEvent =
  | { kind: "feishu_received"; at: number; message: PendingFeishuMessage }
  | { kind: "feishu_card_created"; at: number; messageId: string; cardMessageId: string }
  | {
      kind: "feishu_media_prepared";
      at: number;
      messageId: string;
      attachmentIds: string[];
      mediaNotes: string[];
    }
  | { kind: "feishu_posted"; at: number; messageId: string; mapping: BridgeMapping }
  | {
      kind: "feishu_following_changed";
      at: number;
      messageId: string;
      rootId: string;
      following: boolean;
    }
  | { kind: "feishu_failed"; at: number; messageId: string; rootId: string; error: string }
  | { kind: "mapping_card_set"; at: number; rootId: string; cardMessageId: string }
  | { kind: "raft_received"; at: number; message: PendingRaftMessage }
  | {
      kind: "raft_forwarded";
      at: number;
      messageId: string;
      rootId: string;
      responseText: string;
      seq?: number;
    };

export interface StateStoreOptions {
  compactEvery?: number;
  dedupeTtlMs?: number;
  maxDedupeIds?: number;
}

const EMPTY_SNAPSHOT = (): Snapshot => ({
  version: 1,
  mappings: {},
  processedFeishuIds: {},
  processedRaftIds: {},
  pendingFeishu: {},
  pendingRaft: {},
});

export class StateStore {
  private state: Snapshot;
  private readonly snapshotPath: string;
  private readonly journalPath: string;
  private readonly compactEvery: number;
  private readonly dedupeTtlMs: number;
  private readonly maxDedupeIds: number;
  private writeTail: Promise<void> = Promise.resolve();
  private eventsSinceCompaction = 0;

  private constructor(
    snapshotPath: string,
    journalPath: string,
    state: Snapshot,
    opts: StateStoreOptions,
  ) {
    this.snapshotPath = snapshotPath;
    this.journalPath = journalPath;
    this.state = state;
    this.compactEvery = opts.compactEvery ?? 200;
    this.dedupeTtlMs = opts.dedupeTtlMs ?? 30 * 24 * 60 * 60 * 1_000;
    this.maxDedupeIds = opts.maxDedupeIds ?? 10_000;
  }

  static async load(
    snapshotPath: string,
    journalPath: string,
    opts: StateStoreOptions = {},
  ): Promise<StateStore> {
    await mkdir(path.dirname(snapshotPath), { recursive: true, mode: 0o700 });
    let state = EMPTY_SNAPSHOT();
    try {
      const parsed = JSON.parse(await readFile(snapshotPath, "utf8")) as Snapshot;
      if (parsed.version !== 1) throw new Error(`unsupported snapshot version: ${String(parsed.version)}`);
      state = parsed;
      for (const mapping of Object.values(state.mappings)) mapping.following ??= true;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }

    const events: StoreEvent[] = [];
    try {
      const lines = (await readFile(journalPath, "utf8")).split("\n");
      const lastNonEmpty = lines.reduce((last, line, index) => (line.trim() ? index : last), -1);
      for (let index = 0; index < lines.length; index++) {
        const line = lines[index]?.trim();
        if (!line) continue;
        try {
          events.push(JSON.parse(line) as StoreEvent);
        } catch (error) {
          if (index !== lastNonEmpty) throw error;
          console.warn("[state] ignoring a truncated final journal record");
        }
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }

    const store = new StateStore(snapshotPath, journalPath, state, opts);
    for (const event of events) store.apply(event);
    store.eventsSinceCompaction = events.length;
    return store;
  }

  getMappingByFeishuRoot(rootId: string): BridgeMapping | undefined {
    const mapping = this.state.mappings[rootId];
    return mapping ? { ...structuredClone(mapping), following: mapping.following ?? true } : undefined;
  }

  getMappingByRaftTarget(target: string): BridgeMapping | undefined {
    const mapping = Object.values(this.state.mappings).find((item) => item.raftThreadTarget === target);
    return mapping ? { ...structuredClone(mapping), following: mapping.following ?? true } : undefined;
  }

  isFeishuProcessed(messageId: string): boolean {
    return this.state.processedFeishuIds[messageId] !== undefined;
  }

  isRaftProcessed(messageId: string): boolean {
    return this.state.processedRaftIds[messageId] !== undefined;
  }

  pendingFeishuMessages(): PendingFeishuMessage[] {
    return Object.values(this.state.pendingFeishu)
      .map((item) => structuredClone(item))
      .sort((a, b) => a.receivedAt - b.receivedAt);
  }

  pendingRaftMessages(): PendingRaftMessage[] {
    return Object.values(this.state.pendingRaft)
      .map((item) => structuredClone(item))
      .sort((a, b) => a.receivedAt - b.receivedAt);
  }

  async beginFeishu(message: PendingFeishuMessage): Promise<boolean> {
    if (this.isFeishuProcessed(message.messageId)) return false;
    if (this.state.pendingFeishu[message.messageId]) return true;
    await this.record({ kind: "feishu_received", at: Date.now(), message });
    return true;
  }

  async setPendingFeishuCard(messageId: string, cardMessageId: string): Promise<void> {
    await this.record({ kind: "feishu_card_created", at: Date.now(), messageId, cardMessageId });
  }

  async setPendingFeishuMedia(
    messageId: string,
    attachmentIds: string[],
    mediaNotes: string[],
  ): Promise<void> {
    await this.record({
      kind: "feishu_media_prepared",
      at: Date.now(),
      messageId,
      attachmentIds,
      mediaNotes,
    });
  }

  async completeFeishu(messageId: string, mapping: BridgeMapping): Promise<void> {
    await this.record({ kind: "feishu_posted", at: Date.now(), messageId, mapping });
  }

  async completeFeishuFollowing(
    messageId: string,
    rootId: string,
    following: boolean,
  ): Promise<void> {
    await this.record({
      kind: "feishu_following_changed",
      at: Date.now(),
      messageId,
      rootId,
      following,
    });
  }

  async failFeishu(messageId: string, rootId: string, error: string): Promise<void> {
    await this.record({
      kind: "feishu_failed",
      at: Date.now(),
      messageId,
      rootId,
      error: error.slice(0, 1_000),
    });
  }

  async setMappingCard(rootId: string, cardMessageId: string): Promise<void> {
    await this.record({ kind: "mapping_card_set", at: Date.now(), rootId, cardMessageId });
  }

  async beginRaft(message: PendingRaftMessage): Promise<boolean> {
    if (this.isRaftProcessed(message.messageId)) return false;
    if (this.state.pendingRaft[message.messageId]) return true;
    await this.record({ kind: "raft_received", at: Date.now(), message });
    return true;
  }

  async completeRaft(
    messageId: string,
    rootId: string,
    responseText: string,
    seq?: number,
  ): Promise<void> {
    await this.record({ kind: "raft_forwarded", at: Date.now(), messageId, rootId, responseText, seq });
  }

  async close(): Promise<void> {
    await this.writeTail;
    await this.enqueue(async () => this.compact());
  }

  private async record(event: StoreEvent): Promise<void> {
    await this.enqueue(async () => {
      await appendFile(this.journalPath, `${JSON.stringify(event)}\n`, { encoding: "utf8", mode: 0o600 });
      this.apply(event);
      this.eventsSinceCompaction++;
      if (this.eventsSinceCompaction >= this.compactEvery) await this.compact();
    });
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const run = this.writeTail.then(operation, operation);
    this.writeTail = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  private apply(event: StoreEvent): void {
    switch (event.kind) {
      case "feishu_received":
        if (!this.state.processedFeishuIds[event.message.messageId]) {
          this.state.pendingFeishu[event.message.messageId] = event.message;
        }
        break;
      case "feishu_card_created": {
        const pending = this.state.pendingFeishu[event.messageId];
        if (pending) pending.cardMessageId = event.cardMessageId;
        break;
      }
      case "feishu_media_prepared": {
        const pending = this.state.pendingFeishu[event.messageId];
        if (pending) {
          pending.mediaPrepared = true;
          pending.raftAttachmentIds = event.attachmentIds;
          pending.mediaNotes = event.mediaNotes;
        }
        break;
      }
      case "feishu_posted":
        delete this.state.pendingFeishu[event.messageId];
        this.state.processedFeishuIds[event.messageId] = event.at;
        this.state.mappings[event.mapping.feishuRootMessageId] = {
          ...event.mapping,
          following: event.mapping.following ?? true,
        };
        break;
      case "feishu_following_changed": {
        delete this.state.pendingFeishu[event.messageId];
        this.state.processedFeishuIds[event.messageId] = event.at;
        const mapping = this.state.mappings[event.rootId];
        if (mapping) {
          mapping.following = event.following;
          mapping.lastActiveAt = event.at;
        }
        break;
      }
      case "feishu_failed": {
        const mapping = this.state.mappings[event.rootId];
        if (mapping) {
          if (this.state.pendingFeishu[event.messageId]?.deliveryMode !== "background") {
            mapping.status = "failed";
          }
          mapping.lastError = event.error;
          mapping.lastActiveAt = event.at;
        }
        break;
      }
      case "mapping_card_set": {
        const mapping = this.state.mappings[event.rootId];
        if (mapping) mapping.feishuCardMessageId = event.cardMessageId;
        break;
      }
      case "raft_received":
        if (!this.state.processedRaftIds[event.message.messageId]) {
          this.state.pendingRaft[event.message.messageId] = event.message;
        }
        break;
      case "raft_forwarded": {
        delete this.state.pendingRaft[event.messageId];
        this.state.processedRaftIds[event.messageId] = event.at;
        const mapping = this.state.mappings[event.rootId];
        if (mapping) {
          mapping.responseText = event.responseText;
          mapping.status = "replied";
          mapping.lastActiveAt = event.at;
          mapping.lastError = undefined;
          if (event.seq !== undefined) {
            mapping.lastRaftSeq = Math.max(mapping.lastRaftSeq ?? 0, event.seq);
          }
        }
        break;
      }
    }
  }

  private async compact(): Promise<void> {
    this.pruneDedupe(this.state.processedFeishuIds);
    this.pruneDedupe(this.state.processedRaftIds);
    const tempPath = `${this.snapshotPath}.${process.pid}.tmp`;
    await writeFile(tempPath, `${JSON.stringify(this.state, null, 2)}\n`, { encoding: "utf8", mode: 0o600 });
    await rename(tempPath, this.snapshotPath);
    await writeFile(this.journalPath, "", { encoding: "utf8", mode: 0o600 });
    this.eventsSinceCompaction = 0;
  }

  private pruneDedupe(items: Record<string, number>): void {
    const cutoff = Date.now() - this.dedupeTtlMs;
    for (const [id, timestamp] of Object.entries(items)) {
      if (timestamp < cutoff) delete items[id];
    }
    const entries = Object.entries(items).sort((a, b) => b[1] - a[1]);
    for (const [id] of entries.slice(this.maxDedupeIds)) delete items[id];
  }
}
