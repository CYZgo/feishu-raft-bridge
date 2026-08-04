import { describe, it, expect } from "vitest";
import {
  applyFetchedMessageRelation,
  channelMsgToLarkEvent,
  resolveStaleMs,
  shouldRebuildChannel,
} from "./channel.js";
import { parseMessage } from "./message.js";

describe("channelMsgToLarkEvent", () => {
  it("keeps real topic roots when an omt thread id is present", () => {
    expect(channelMsgToLarkEvent({
      messageId: "om_reply",
      chatId: "oc_chat",
      senderId: "ou_user",
      raw: { event: { message: {
        message_id: "om_reply",
        chat_id: "oc_chat",
        thread_id: "omt_topic",
        root_id: "om_root",
        content: JSON.stringify({ text: "hello" }),
      }, sender: { sender_id: { open_id: "ou_user" }, sender_type: "user" } } },
    } as never)).toMatchObject({
      thread_id: "omt_topic",
      root_id: "om_root",
      quoted_message_id: undefined,
    });
  });

  it("treats an om root without an omt thread id as a quote", () => {
    expect(channelMsgToLarkEvent({
      messageId: "om_current",
      chatId: "oc_chat",
      senderId: "ou_user",
      raw: { event: { message: {
        message_id: "om_current",
        chat_id: "oc_chat",
        root_id: "om_quoted",
        parent_id: "om_quoted",
        content: JSON.stringify({ text: "hello" }),
      }, sender: { sender_id: { open_id: "ou_user" }, sender_type: "user" } } },
    } as never)).toMatchObject({
      thread_id: undefined,
      root_id: undefined,
      quoted_message_id: "om_quoted",
    });
  });

  it("reads the SDK direct raw event shape and strips post Bot mentions", () => {
    const event = channelMsgToLarkEvent({
      messageId: "om_post",
      chatId: "oc_chat",
      senderId: "ou_user",
      mentionedBot: true,
      resources: [{ type: "image", fileKey: "img-1" }],
      raw: {
        message: {
          message_id: "om_post",
          chat_id: "oc_chat",
          chat_type: "group",
          message_type: "post",
          content: JSON.stringify({
            content: [[
              { tag: "img", image_key: "img-1" },
              { tag: "at", user_id: "@_user_1", user_name: "cyz-raft-shadow" },
              { tag: "text", text: " 回答下" },
            ]],
          }),
        },
        sender: { sender_id: { open_id: "ou_user" }, sender_type: "user" },
      },
    } as never);

    expect(event).not.toBeNull();
    expect(parseMessage(event!).text).toBe("回答下");
    expect(parseMessage(event!).resources).toEqual([{ type: "image", fileKey: "img-1" }]);
  });

  it("cleans normalized image markup and the Bot mention when raw content is absent", () => {
    const event = channelMsgToLarkEvent({
      messageId: "om_fallback",
      chatId: "oc_chat",
      chatType: "group",
      senderId: "ou_user",
      content: "![image](img-1)\n@cyz-raft-shadow 回答下",
      mentionedBot: true,
      resources: [{ type: "image", fileKey: "img-1" }],
    } as never, "cyz-raft-shadow");

    expect(parseMessage(event!).text).toBe("回答下");
    expect(parseMessage(event!).resources).toEqual([{ type: "image", fileKey: "img-1" }]);
  });
});

describe("applyFetchedMessageRelation", () => {
  const event = {
    message_id: "om_reply",
    chat_id: "oc_chat",
    chat_type: "group",
    sender_id: "ou_user",
    content: JSON.stringify({ text: "hello" }),
    create_time: "1",
  };

  it("restores topic metadata omitted from the WebSocket event", () => {
    expect(applyFetchedMessageRelation(event, {
      thread_id: "omt_topic",
      root_id: "om_root",
    })).toMatchObject({
      thread_id: "omt_topic",
      root_id: "om_root",
      quoted_message_id: undefined,
    });
  });

  it("keeps a top-level quote as quote context", () => {
    const resolved = applyFetchedMessageRelation(event, { root_id: "om_quoted" });
    expect(resolved.quoted_message_id).toBe("om_quoted");
    expect(resolved.thread_id).toBeUndefined();
    expect(resolved.root_id).toBeUndefined();
  });
});

describe("resolveStaleMs", () => {
  it("uses ctor value when given", () => {
    expect(resolveStaleMs(120_000)).toBe(120_000);
  });
  it("0 / negative disables (returns 0)", () => {
    expect(resolveStaleMs(0)).toBe(0);
    expect(resolveStaleMs(-5)).toBe(0);
  });
  it("defaults to 90s when nothing set", () => {
    delete process.env.FRB_CHANNEL_STALE_MS;
    expect(resolveStaleMs()).toBe(90_000);
  });
});

describe("shouldRebuildChannel", () => {
  const base = {
    connected: true,
    rebuilding: false,
    closed: false,
    lastInboundAt: 1000,
    lastReconnectAt: 2000, // reconnect happened AFTER last inbound = suspected deaf
    now: 2000 + 91_000,
    staleMs: 90_000,
  };

  it("rebuilds when reconnect happened after last inbound and silence > staleMs", () => {
    expect(shouldRebuildChannel(base)).toBe(true);
  });

  it("does NOT rebuild a stable idle connection (no reconnect since last inbound)", () => {
    // lastReconnectAt <= lastInboundAt → idle but healthy, never churn.
    expect(shouldRebuildChannel({ ...base, lastReconnectAt: 500 })).toBe(false);
  });

  it("does NOT rebuild before staleMs elapses", () => {
    expect(shouldRebuildChannel({ ...base, now: 2000 + 10_000 })).toBe(false);
  });

  it("disabled when staleMs = 0", () => {
    expect(shouldRebuildChannel({ ...base, staleMs: 0 })).toBe(false);
  });

  it("no rebuild while already rebuilding / closed / disconnected", () => {
    expect(shouldRebuildChannel({ ...base, rebuilding: true })).toBe(false);
    expect(shouldRebuildChannel({ ...base, closed: true })).toBe(false);
    expect(shouldRebuildChannel({ ...base, connected: false })).toBe(false);
  });
});
