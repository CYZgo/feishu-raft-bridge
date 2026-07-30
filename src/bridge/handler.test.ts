import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { LarkMessageEvent } from "../lark/transport.js";
import type { ThreadHistoryMessage } from "../lark/history.js";
import type { RaftInboxMessage } from "../raft/client.js";
import { StateStore } from "../state/store.js";
import { BridgeHandler } from "./handler.js";

const ROOT_RAFT_ID = "12345678-1234-1234-1234-123456789abc";
const RAFT_CHANNEL = "#bridge-tasks";
const TARGET_AGENT = "@worker-agent";

let store: StateStore;
let sent: Array<{ target: string; body: string }>;
let cardStarts: Array<{ replyToMessageId: string; replyInThread: boolean }>;
let patches: Array<{ messageId: string; content: { status: string; text?: string } }>;
let failNextCardStart: boolean;
let historyMessages: ThreadHistoryMessage[];
let historyRequests: Array<{ threadOrRootId: string; beforeMessageId: string }>;
let handler: BridgeHandler;

beforeEach(async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "frb-handler-"));
  store = await StateStore.load(path.join(dir, "snapshot.json"), path.join(dir, "events.ndjson"));
  sent = [];
  cardStarts = [];
  patches = [];
  failNextCardStart = false;
  historyMessages = [];
  historyRequests = [];
  const raft = {
    send: vi.fn(async (target: string, body: string) => {
      sent.push({ target, body });
      return { messageId: ROOT_RAFT_ID };
    }),
    async *events(): AsyncIterable<RaftInboxMessage> {},
    lookupSeq: vi.fn(async () => 99),
  };
  const client = {
    async *events(): AsyncIterable<LarkMessageEvent> {},
    listThreadMessagesBefore: vi.fn(async (threadOrRootId: string, beforeMessageId: string) => {
      historyRequests.push({ threadOrRootId, beforeMessageId });
      return historyMessages;
    }),
  };
  const cardRenderer = {
    start: vi.fn(async (replyToMessageId: string, opts: { replyInThread: boolean }) => {
      if (failNextCardStart) {
        failNextCardStart = false;
        throw new Error("temporary card failure");
      }
      cardStarts.push({ replyToMessageId, replyInThread: opts.replyInThread });
      return `om_card_${cardStarts.length}`;
    }),
    patch: vi.fn(async (messageId: string, content: { status: string; text?: string }) => {
      patches.push({ messageId, content });
    }),
  };
  handler = new BridgeHandler({
    client,
    raft,
    cardRenderer: cardRenderer as never,
    stateStore: store,
    raftChannel: RAFT_CHANNEL,
    targetAgent: TARGET_AGENT,
    allowedChatIds: new Set(["oc_chat"]),
    allowedUserOpenIds: new Set(["ou_user"]),
  });
});

function event(partial: Partial<LarkMessageEvent> = {}): LarkMessageEvent {
  return {
    message_id: "om_root",
    chat_id: "oc_chat",
    chat_type: "group",
    sender_id: "ou_user",
    content: JSON.stringify({ text: "请问 @other 昨天的 DAU" }),
    create_time: "1",
    ...partial,
  };
}

describe("BridgeHandler", () => {
  it("routes a top-level Feishu event and preserves only the controlled mention", async () => {
    await handler.handleFeishuEvent(event());
    expect(sent).toHaveLength(1);
    expect(sent[0]?.target).toBe(RAFT_CHANNEL);
    expect(sent[0]?.body).toBe(`${TARGET_AGENT}\n\n请问 ＠other 昨天的 DAU`);
    expect(store.getMappingByFeishuRoot("om_root")).toMatchObject({
      raftRootMessageId: ROOT_RAFT_ID,
      raftThreadTarget: "#bridge-tasks:12345678",
      feishuCardMessageId: "om_card_1",
      targetAgent: TARGET_AGENT,
      status: "posted",
    });
    expect(cardStarts).toEqual([{ replyToMessageId: "om_root", replyInThread: true }]);
    expect(patches.at(-1)?.content.status).toBe("working");
  });

  it("does not forward a turn until its reply card has been created", async () => {
    failNextCardStart = true;
    await expect(handler.handleFeishuEvent(event())).rejects.toThrow("temporary card failure");
    expect(sent).toHaveLength(0);
    expect(store.pendingFeishuMessages()).toHaveLength(1);

    await handler.handleFeishuEvent(event());
    expect(sent).toHaveLength(1);
    expect(cardStarts).toEqual([{ replyToMessageId: "om_root", replyInThread: true }]);
    expect(store.isFeishuProcessed("om_root")).toBe(true);
  });

  it("routes supplements to the mapped Raft thread and deduplicates Feishu events", async () => {
    await handler.handleFeishuEvent(event());
    await handler.handleFeishuEvent(event());
    await handler.handleFeishuEvent(
      event({
        message_id: "om_reply",
        root_id: "om_root",
        thread_id: "omt_topic",
        content: JSON.stringify({ text: "补充条件" }),
      }),
    );
    expect(sent).toHaveLength(2);
    expect(sent[1]?.target).toBe("#bridge-tasks:12345678");
    expect(sent[1]?.body).toBe(`${TARGET_AGENT}\n\n补充条件`);
    expect(cardStarts).toEqual([
      { replyToMessageId: "om_root", replyInThread: true },
      { replyToMessageId: "om_reply", replyInThread: true },
    ]);
    expect(patches.at(-1)).toMatchObject({
      messageId: "om_card_2",
      content: { status: "working", text: "已收到新的飞书补充，等待处理结果..." },
    });
    expect(store.getMappingByFeishuRoot("om_root")).toMatchObject({
      feishuMessageId: "om_reply",
      feishuCardMessageId: "om_card_2",
      responseText: "",
      status: "running",
    });
    expect(store.isFeishuProcessed("om_reply")).toBe(true);
    expect(historyRequests).toHaveLength(0);
  });

  it("opens an unmapped Feishu topic with every message before the first mention", async () => {
    historyMessages = [
      {
        messageId: "om_plain_root",
        senderName: "Alice",
        messageType: "text",
        text: "先讨论 @预算",
      },
      {
        messageId: "om_discussion",
        senderName: "Bob",
        messageType: "text",
        text: "补充第二行\n还有细节",
      },
    ];
    await handler.handleFeishuEvent(
      event({
        message_id: "om_first_mention",
        root_id: "om_plain_root",
        thread_id: "omt_existing_topic",
        content: JSON.stringify({ text: "@_user_1 请结合前文处理" }),
      }),
    );

    expect(historyRequests).toEqual([
      { threadOrRootId: "omt_existing_topic", beforeMessageId: "om_first_mention" },
    ]);
    expect(sent).toHaveLength(1);
    expect(sent[0]?.target).toBe(RAFT_CHANNEL);
    expect(sent[0]?.body).toBe(
      [
        TARGET_AGENT,
        "",
        "以下是该飞书话题在本次 @机器人之前的全部消息，已按时间顺序排列：",
        "",
        "1. Alice：先讨论 ＠预算",
        "2. Bob：补充第二行",
        "   还有细节",
        "",
        "当前请求：",
        "请结合前文处理",
      ].join("\n"),
    );
    expect(store.getMappingByFeishuRoot("om_plain_root")).toMatchObject({
      feishuMessageId: "om_first_mention",
      feishuCardMessageId: "om_card_1",
      raftRootMessageId: ROOT_RAFT_ID,
      raftThreadTarget: "#bridge-tasks:12345678",
      status: "posted",
    });
  });

  it("routes replies after a supplement to its new card without copying the previous answer", async () => {
    await handler.handleFeishuEvent(event());
    await handler.handleRaftMessage({
      target: "#bridge-tasks:12345678",
      messageId: "raft_first_reply",
      time: "2026-07-29 20:00:00",
      type: "agent",
      sender: "worker-agent",
      body: "第一次回答",
    });
    await handler.handleFeishuEvent(
      event({
        message_id: "om_reply",
        root_id: "om_root",
        thread_id: "omt_topic",
        content: JSON.stringify({ text: "继续追问" }),
      }),
    );
    await handler.handleRaftMessage({
      target: "#bridge-tasks:12345678",
      messageId: "raft_second_reply",
      time: "2026-07-29 20:01:00",
      type: "agent",
      sender: "worker-agent",
      body: "第二次回答",
    });

    expect(patches).toContainEqual({
      messageId: "om_card_1",
      content: { status: "reply", text: "第一次回答" },
    });
    expect(patches.at(-1)).toEqual({
      messageId: "om_card_2",
      content: { status: "reply", text: "第二次回答" },
    });
    expect(store.getMappingByFeishuRoot("om_root")).toMatchObject({
      feishuMessageId: "om_reply",
      feishuCardMessageId: "om_card_2",
      responseText: "第二次回答",
      status: "replied",
    });
  });

  it("forwards only the configured worker reply and stores its seq", async () => {
    await handler.handleFeishuEvent(event());
    await handler.handleRaftMessage({
      target: "#bridge-tasks:12345678",
      messageId: "raft_reply",
      time: "2026-07-29 20:00:00",
      type: "agent",
      sender: "worker-agent",
      body: "DAU 是 100",
    });
    expect(patches.at(-1)).toMatchObject({
      messageId: "om_card_1",
      content: { status: "reply", text: "DAU 是 100" },
    });
    expect(store.getMappingByFeishuRoot("om_root")).toMatchObject({
      status: "replied",
      responseText: "DAU 是 100",
      lastRaftSeq: 99,
    });

    const before = patches.length;
    await handler.handleRaftMessage({
      target: "#bridge-tasks:12345678",
      messageId: "other_reply",
      time: "2026-07-29 20:00:01",
      type: "agent",
      sender: "someone-else",
      body: "should not forward",
    });
    expect(patches).toHaveLength(before);
  });

  it("rejects messages outside either allowlist", async () => {
    await handler.handleFeishuEvent(event({ chat_id: "oc_other" }));
    await handler.handleFeishuEvent(event({ sender_id: "ou_other" }));
    expect(sent).toHaveLength(0);
  });
});
