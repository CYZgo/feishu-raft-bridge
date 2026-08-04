import { describe, expect, it } from "vitest";
import {
  buildSendArgs,
  isFreshnessHold,
  parseAttachmentId,
  parseInbox,
  parseSendMessageId,
} from "./client.js";

describe("buildSendArgs", () => {
  it("uses the options supported by Raft CLI 0.0.17", () => {
    expect(buildSendArgs("#bridge-tasks", ["attachment-1", "attachment-2"])).toEqual([
      "message",
      "send",
      "--target",
      "#bridge-tasks",
      "--attachment-id",
      "attachment-1",
      "--attachment-id",
      "attachment-2",
    ]);
    expect(buildSendArgs("#bridge-tasks", [], true)).toEqual([
      "message",
      "send",
      "--send-draft",
      "--target",
      "#bridge-tasks",
    ]);
  });
});

describe("isFreshnessHold", () => {
  it("recognizes legacy and Raft CLI 0.0.17 draft receipts", () => {
    expect(isFreshnessHold("Freshness hold: check new messages before sending")).toBe(true);
    expect(
      isFreshnessHold(
        "Your message has been saved as a draft. Review this target's synced context before sending.",
      ),
    ).toBe(true);
    expect(isFreshnessHold("Message sent. Message ID: abcdefab-1234-1234-1234-123456789abc")).toBe(
      false,
    );
  });
});

describe("parseInbox", () => {
  it("parses multiple messages and multiline bodies", () => {
    const output = [
      "[target=#bridge-tasks:12345678 msg=aaaaaaaa time=2026-07-29 20:00:00 type=agent] @worker-agent: 第一行",
      "第二行",
      "[target=#bridge-tasks msg=bbbbbbbb time=2026-07-29 20:00:01 type=system] @system: 状态变化",
      "No more new messages.",
    ].join("\n");
    expect(parseInbox(output)).toEqual([
      {
        target: "#bridge-tasks:12345678",
        messageId: "aaaaaaaa",
        time: "2026-07-29 20:00:00",
        type: "agent",
        sender: "worker-agent",
        body: "第一行\n第二行",
      },
      {
        target: "#bridge-tasks",
        messageId: "bbbbbbbb",
        time: "2026-07-29 20:00:01",
        type: "system",
        sender: "system",
        body: "状态变化",
      },
    ]);
  });

  it("accepts a display suffix after the stable handle", () => {
    const output =
      "[target=#bridge-tasks:12345678 msg=cccccccc time=2026-07-29 20:00:00 type=agent] " +
      "@worker-agent — 中文处理: 已完成";
    expect(parseInbox(output)[0]?.sender).toBe("worker-agent");
    expect(parseInbox(output)[0]?.body).toBe("已完成");
  });
});

describe("parseSendMessageId", () => {
  it("finds an ID in JSON", () => {
    expect(parseSendMessageId('{"message":{"messageId":"12345678-1234-1234-1234-123456789abc"}}')).toBe(
      "12345678-1234-1234-1234-123456789abc",
    );
  });

  it("falls back to the canonical receipt", () => {
    expect(
      parseSendMessageId(
        "Message sent to #bridge-tasks. Message ID: abcdefab-1234-1234-1234-123456789abc",
      ),
    ).toBe("abcdefab-1234-1234-1234-123456789abc");
  });
});

describe("parseAttachmentId", () => {
  it("parses the canonical attachment upload receipt", () => {
    expect(parseAttachmentId(
      "Attachment uploaded. Attachment ID: 12345678-1234-1234-1234-123456789abc",
    )).toBe("12345678-1234-1234-1234-123456789abc");
  });
});
