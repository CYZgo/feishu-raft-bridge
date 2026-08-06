import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { LarkMessageEvent } from "../lark/transport.js";
import type { ThreadHistoryMessage } from "../lark/history.js";
import type { DownloadedResource } from "../lark/resource.js";
import type { RaftInboxMessage } from "../raft/client.js";
import { StateStore, type PendingFeishuMessage } from "../state/store.js";
import { BridgeHandler, type BridgeHandlerDeps } from "./handler.js";

const ROOT_RAFT_ID = "12345678-1234-1234-1234-123456789abc";
const RAFT_CHANNEL = "#bridge-tasks";
const TARGET_AGENT = "@worker-agent";

let store: StateStore;
let sent: Array<{ target: string; body: string; attachmentIds: readonly string[] }>;
let cardStarts: Array<{ replyToMessageId: string; replyInThread: boolean }>;
let patches: Array<{ messageId: string; content: { status: string; text?: string } }>;
let failNextCardStart: boolean;
let failNextSend: boolean;
let historyMessages: ThreadHistoryMessage[];
let historyRequests: Array<{
  threadOrRootId: string;
  beforeMessageId: string;
  quotedMessageId?: string;
}>;
let downloads: Array<{ messageId: string; fileKey: string }>;
let uploads: Array<{ target: string; filePath: string; mimeType?: string }>;
let failDownloadKeys: Set<string>;
let handler: BridgeHandler;

beforeEach(async () => {
  const dir = await mkdtemp(path.join(tmpdir(), "frb-handler-"));
  store = await StateStore.load(path.join(dir, "snapshot.json"), path.join(dir, "events.ndjson"));
  sent = [];
  cardStarts = [];
  patches = [];
  failNextCardStart = false;
  failNextSend = false;
  historyMessages = [];
  historyRequests = [];
  downloads = [];
  uploads = [];
  failDownloadKeys = new Set();
  const raft = {
    send: vi.fn(async (target: string, body: string, attachmentIds: readonly string[] = []) => {
      sent.push({ target, body, attachmentIds });
      if (failNextSend) {
        failNextSend = false;
        throw new Error("temporary Raft send failure");
      }
      return { messageId: ROOT_RAFT_ID };
    }),
    uploadAttachment: vi.fn(async (target: string, filePath: string, mimeType?: string) => {
      uploads.push({ target, filePath, mimeType });
      return { attachmentId: `attachment-${uploads.length}` };
    }),
    async *events(): AsyncIterable<RaftInboxMessage> {},
    lookupSeq: vi.fn(async () => 99),
  };
  const client = {
    async *events(): AsyncIterable<LarkMessageEvent> {},
    listThreadMessagesBefore: vi.fn(async (
      threadOrRootId: string,
      beforeMessageId: string,
      quotedMessageId?: string,
    ) => {
      historyRequests.push({ threadOrRootId, beforeMessageId, quotedMessageId });
      return historyMessages;
    }),
    downloadResource: vi.fn(async (messageId: string, resource: { fileKey: string }) => {
      downloads.push({ messageId, fileKey: resource.fileKey });
      if (failDownloadKeys.has(resource.fileKey)) throw new Error("download denied");
      return {
        path: `/tmp/${resource.fileKey}`,
        fileName: `${resource.fileKey}.png`,
        mimeType: "image/png",
        size: 1,
        cleanup: vi.fn(async () => undefined),
      } satisfies DownloadedResource;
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
    mentioned_bot: true,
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
        resources: [],
      },
      {
        messageId: "om_discussion",
        senderName: "Bob",
        messageType: "text",
        text: "补充第二行\n还有细节",
        resources: [],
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

    expect(historyRequests).toEqual([{
      threadOrRootId: "omt_existing_topic",
      beforeMessageId: "om_first_mention",
      quotedMessageId: "om_plain_root",
    }]);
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

  it("treats empty allowlists as unrestricted", async () => {
    const deps = (handler as unknown as { deps: BridgeHandlerDeps }).deps;
    handler = new BridgeHandler({
      client: deps.client,
      raft: deps.raft,
      cardRenderer: deps.cardRenderer,
      stateStore: store,
      raftChannel: RAFT_CHANNEL,
      targetAgent: TARGET_AGENT,
      allowedChatIds: new Set(),
      allowedUserOpenIds: new Set(),
    });
    await handler.handleFeishuEvent(event({ chat_id: "oc_any", sender_id: "ou_any" }));
    expect(sent).toHaveLength(1);
  });

  it("routes a reply after an unmentioned follow-up to a new card", async () => {
    await handler.handleFeishuEvent(event());
    await handler.handleFeishuEvent(event({
      message_id: "om_plain",
      root_id: "om_root",
      thread_id: "omt_topic",
      sender_name: "Alice",
      mentioned_bot: false,
      content: JSON.stringify({ text: "普通讨论 @同事" }),
    }));

    expect(sent.at(-1)).toEqual({
      target: "#bridge-tasks:12345678",
      body: "[飞书话题消息 · Alice]\n普通讨论 ＠同事",
      attachmentIds: [],
    });
    expect(cardStarts).toEqual([
      { replyToMessageId: "om_root", replyInThread: true },
      { replyToMessageId: "om_plain", replyInThread: true },
    ]);
    expect(patches.at(-1)).toEqual({
      messageId: "om_card_2",
      content: {
        status: "working",
        text: "已同步到 Raft；如有处理结果，将在此卡片更新。",
      },
    });
    expect(store.getMappingByFeishuRoot("om_root")).toMatchObject({
      feishuMessageId: "om_plain",
      feishuCardMessageId: "om_card_2",
      responseText: "",
      status: "running",
    });
    expect(sent.at(-1)?.body).not.toContain(TARGET_AGENT);

    await handler.handleRaftMessage({
      target: "#bridge-tasks:12345678",
      messageId: "raft_background_reply",
      time: "2026-07-29 20:00:00",
      type: "agent",
      sender: "worker-agent",
      body: "结合补充后的回答",
    });
    expect(patches.at(-1)).toEqual({
      messageId: "om_card_2",
      content: { status: "reply", text: "结合补充后的回答" },
    });
  });

  it("stops silent following and reopens it on the next explicit mention", async () => {
    await handler.handleFeishuEvent(event());
    await handler.handleFeishuEvent(event({
      message_id: "om_stop",
      root_id: "om_root",
      thread_id: "omt_topic",
      content: JSON.stringify({ text: "@_user_1 /停止关注" }),
    }));
    expect(store.getMappingByFeishuRoot("om_root")?.following).toBe(false);
    expect(patches.at(-1)?.content.text).toContain("已停止关注");

    await handler.handleFeishuEvent(event({
      message_id: "om_ignored",
      root_id: "om_root",
      thread_id: "omt_topic",
      mentioned_bot: false,
      content: JSON.stringify({ text: "不应同步" }),
    }));
    expect(sent).toHaveLength(1);

    await handler.handleFeishuEvent(event({
      message_id: "om_reopen",
      root_id: "om_root",
      thread_id: "omt_topic",
      content: JSON.stringify({ text: "@_user_1 重新处理" }),
    }));
    expect(sent).toHaveLength(2);
    expect(sent.at(-1)?.body).toBe(`${TARGET_AGENT}\n\n重新处理`);
    expect(store.getMappingByFeishuRoot("om_root")?.following).toBe(true);
  });

  it("uses a quoted message as context while mapping the current message as root", async () => {
    historyMessages = [{
      messageId: "om_quoted",
      senderName: "Alice",
      messageType: "text",
      text: "被引用的内容",
      resources: [],
    }];
    await handler.handleFeishuEvent(event({
      message_id: "om_quote_request",
      quoted_message_id: "om_quoted",
      content: JSON.stringify({ text: "@_user_1 分析这条" }),
    }));

    expect(historyRequests).toEqual([{
      threadOrRootId: "om_quote_request",
      beforeMessageId: "om_quote_request",
      quotedMessageId: "om_quoted",
    }]);
    expect(sent[0]?.body).toContain("1. Alice：被引用的内容");
    expect(store.getMappingByFeishuRoot("om_quote_request")).toBeDefined();
    expect(store.getMappingByFeishuRoot("om_quoted")).toBeUndefined();
  });

  it("recovers a pre-0.4 pending quoted reply without a thread id", async () => {
    const pending: PendingFeishuMessage = {
      messageId: "om_quote_request",
      rootId: "om_quoted",
      chatId: "oc_chat",
      senderOpenId: "ou_user",
      text: "分析这条",
      isTopLevel: false,
      receivedAt: 1,
    };
    historyMessages = [{
      messageId: "om_quoted",
      senderName: "Alice",
      messageType: "text",
      text: "旧消息",
      resources: [],
    }];
    await store.beginFeishu(pending);
    await (handler as unknown as { replayPendingFeishu(): Promise<void> }).replayPendingFeishu();

    expect(historyRequests[0]).toEqual({
      threadOrRootId: "om_quote_request",
      beforeMessageId: "om_quote_request",
      quotedMessageId: "om_quoted",
    });
    expect(store.getMappingByFeishuRoot("om_quote_request")).toBeDefined();
  });

  it("downloads and attaches current and historical images/files", async () => {
    historyMessages = [{
      messageId: "om_history_file",
      senderName: "Bob",
      messageType: "file",
      text: "[文件：plan.pdf]",
      resources: [{ type: "file", fileKey: "file-1", fileName: "plan.pdf" }],
    }];
    await handler.handleFeishuEvent(event({
      message_id: "om_media",
      root_id: "om_plain_root",
      thread_id: "omt_topic",
      message_type: "image",
      content: JSON.stringify({ image_key: "image-1" }),
      resources: [{ type: "image", fileKey: "image-1" }],
    }));

    expect(downloads).toEqual([
      { messageId: "om_history_file", fileKey: "file-1" },
      { messageId: "om_media", fileKey: "image-1" },
    ]);
    expect(uploads.map((upload) => upload.target)).toEqual([RAFT_CHANNEL, RAFT_CHANNEL]);
    expect(sent[0]?.attachmentIds).toEqual(["attachment-1", "attachment-2"]);
    expect(sent[0]?.body).not.toContain("附件：");
    expect(sent[0]?.body).not.toContain("已附加");
  });

  it("forwards post text and its image without generated attachment prose", async () => {
    await handler.handleFeishuEvent(event({
      message_type: "post",
      content: JSON.stringify({
        content: [[
          { tag: "img", image_key: "image-1" },
          { tag: "at", user_id: "@_user_1", user_name: "cyz-raft-shadow" },
          { tag: "text", text: " 回答下" },
        ]],
      }),
      resources: [{ type: "image", fileKey: "image-1" }],
    }));

    expect(sent[0]).toEqual({
      target: RAFT_CHANNEL,
      body: `${TARGET_AGENT}\n\n回答下`,
      attachmentIds: ["attachment-1"],
    });
  });

  it("keeps the message flowing when one resource cannot be downloaded", async () => {
    failDownloadKeys.add("image-bad");
    await handler.handleFeishuEvent(event({
      message_type: "image",
      content: JSON.stringify({ image_key: "image-bad" }),
      resources: [{ type: "image", fileKey: "image-bad" }],
    }));

    expect(sent).toHaveLength(1);
    expect(sent[0]?.attachmentIds).toEqual([]);
    expect(sent[0]?.body).toContain("当前消息的图片转发失败：download denied");
  });

  it("reuses persisted attachment ids when retrying after a send failure", async () => {
    failNextSend = true;
    const mediaEvent = event({
      message_type: "image",
      content: JSON.stringify({ image_key: "image-1" }),
      resources: [{ type: "image", fileKey: "image-1" }],
    });
    await expect(handler.handleFeishuEvent(mediaEvent)).rejects.toThrow("temporary Raft send failure");
    expect(uploads).toHaveLength(1);

    await (handler as unknown as { replayPendingFeishu(): Promise<void> }).replayPendingFeishu();
    expect(uploads).toHaveLength(1);
    expect(sent.at(-1)?.attachmentIds).toEqual(["attachment-1"]);
  });
});
