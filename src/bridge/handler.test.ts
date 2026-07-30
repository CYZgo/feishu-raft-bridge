import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { LarkMessageEvent } from "../lark/transport.js";
import type { RaftInboxMessage } from "../raft/client.js";
import { StateStore } from "../state/store.js";
import { BridgeHandler } from "./handler.js";

const ROOT_RAFT_ID = "12345678-1234-1234-1234-123456789abc";
const RAFT_CHANNEL = "#bridge-tasks";
const TARGET_AGENT = "@worker-agent";

let store: StateStore;
let sent: Array<{ target: string; body: string }>;
let patches: Array<{ messageId: string; content: { status: string; text?: string } }>;
let handler: BridgeHandler;

beforeEach(async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "frb-handler-"));
  store = await StateStore.load(path.join(dir, "snapshot.json"), path.join(dir, "events.ndjson"));
  sent = [];
  patches = [];
  const raft = {
    send: vi.fn(async (target: string, body: string) => {
      sent.push({ target, body });
      return { messageId: ROOT_RAFT_ID };
    }),
    async *events(): AsyncIterable<RaftInboxMessage> {},
    lookupSeq: vi.fn(async () => 99),
  };
  const cardRenderer = {
    start: vi.fn(async () => "om_card"),
    patch: vi.fn(async (messageId: string, content: { status: string; text?: string }) => {
      patches.push({ messageId, content });
    }),
  };
  handler = new BridgeHandler({
    client: { async *events(): AsyncIterable<LarkMessageEvent> {} },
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
      feishuCardMessageId: "om_card",
      targetAgent: TARGET_AGENT,
      status: "posted",
    });
    expect(patches.at(-1)?.content.status).toBe("working");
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
    expect(store.isFeishuProcessed("om_reply")).toBe(true);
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
      messageId: "om_card",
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
