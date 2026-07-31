import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { beforeEach, describe, expect, it } from "vitest";
import type { BridgeMapping, PendingFeishuMessage, PendingRaftMessage } from "./store.js";
import { StateStore } from "./store.js";

let dir: string;
let snapshotPath: string;
let journalPath: string;

beforeEach(async () => {
  dir = await mkdtemp(path.join(tmpdir(), "frb-state-"));
  snapshotPath = path.join(dir, "state.snapshot.json");
  journalPath = path.join(dir, "events.ndjson");
});

function feishu(): PendingFeishuMessage {
  return {
    messageId: "om_root",
    rootId: "om_root",
    chatId: "oc_chat",
    senderOpenId: "ou_user",
    text: "hello",
    isTopLevel: true,
    receivedAt: 100,
  };
}

function mapping(): BridgeMapping {
  return {
    feishuRootMessageId: "om_root",
    feishuChatId: "oc_chat",
    feishuMessageId: "om_root",
    feishuCardMessageId: "om_card",
    feishuSenderOpenId: "ou_user",
    raftRootMessageId: "12345678-1234-1234-1234-123456789abc",
    raftThreadTarget: "#bridge-tasks:12345678",
    targetAgent: "@worker-agent",
    status: "posted",
    responseText: "",
    createdAt: 100,
    lastActiveAt: 100,
  };
}

describe("StateStore", () => {
  it("persists mappings and both-side dedupe IDs", async () => {
    const store = await StateStore.load(snapshotPath, journalPath, { compactEvery: 100 });
    await store.beginFeishu(feishu());
    await store.setPendingFeishuCard("om_root", "om_card");
    await store.completeFeishu("om_root", mapping());
    const raft: PendingRaftMessage = {
      messageId: "raft_reply",
      target: "#bridge-tasks:12345678",
      sender: "worker-agent",
      type: "agent",
      body: "answer",
      time: "2026-07-29 20:00:00",
      seq: 42,
      receivedAt: 200,
    };
    await store.beginRaft(raft);
    await store.completeRaft("raft_reply", "om_root", "answer", 42);
    await store.close();

    const loaded = await StateStore.load(snapshotPath, journalPath);
    expect(loaded.isFeishuProcessed("om_root")).toBe(true);
    expect(loaded.isRaftProcessed("raft_reply")).toBe(true);
    expect(loaded.pendingFeishuMessages()).toHaveLength(0);
    expect(loaded.pendingRaftMessages()).toHaveLength(0);
    expect(loaded.getMappingByFeishuRoot("om_root")).toMatchObject({
      status: "replied",
      responseText: "answer",
      lastRaftSeq: 42,
    });
  });

  it("persists the latest follow-up card as the active turn", async () => {
    const store = await StateStore.load(snapshotPath, journalPath, { compactEvery: 100 });
    await store.beginFeishu(feishu());
    await store.completeFeishu("om_root", mapping());
    const followUp: PendingFeishuMessage = {
      ...feishu(),
      messageId: "om_reply",
      isTopLevel: false,
      receivedAt: 200,
      cardMessageId: "om_card_2",
    };
    await store.beginFeishu(followUp);
    await store.completeFeishu("om_reply", {
      ...mapping(),
      feishuMessageId: "om_reply",
      feishuCardMessageId: "om_card_2",
      status: "running",
      responseText: "",
      lastActiveAt: 200,
    });
    await store.close();

    const loaded = await StateStore.load(snapshotPath, journalPath);
    expect(loaded.getMappingByFeishuRoot("om_root")).toMatchObject({
      feishuMessageId: "om_reply",
      feishuCardMessageId: "om_card_2",
      responseText: "",
      status: "running",
    });
    expect(loaded.isFeishuProcessed("om_reply")).toBe(true);
  });

  it("retains failed Feishu work for retry", async () => {
    const store = await StateStore.load(snapshotPath, journalPath);
    await store.beginFeishu(feishu());
    await store.failFeishu("om_root", "om_root", "temporary failure");
    expect(store.isFeishuProcessed("om_root")).toBe(false);
    expect(store.pendingFeishuMessages()).toHaveLength(1);
  });

  it("persists prepared media and follow-state changes", async () => {
    const store = await StateStore.load(snapshotPath, journalPath, { compactEvery: 100 });
    await store.beginFeishu({
      ...feishu(),
      resources: [{ type: "image", fileKey: "img-1" }],
      deliveryMode: "request",
    });
    await store.setPendingFeishuMedia("om_root", ["attachment-1"], ["图片已附加"]);
    expect(store.pendingFeishuMessages()[0]).toMatchObject({
      mediaPrepared: true,
      raftAttachmentIds: ["attachment-1"],
      mediaNotes: ["图片已附加"],
    });

    await store.completeFeishu("om_root", mapping());
    await store.beginFeishu({ ...feishu(), messageId: "om_stop", deliveryMode: "stop" });
    await store.completeFeishuFollowing("om_stop", "om_root", false);
    expect(store.getMappingByFeishuRoot("om_root")?.following).toBe(false);
    expect(store.isFeishuProcessed("om_stop")).toBe(true);
  });

  it("defaults pre-0.4 mappings to following", async () => {
    await writeFile(snapshotPath, `${JSON.stringify({
      version: 1,
      mappings: { om_root: mapping() },
      processedFeishuIds: {},
      processedRaftIds: {},
      pendingFeishu: {},
      pendingRaft: {},
    })}\n`, "utf8");
    const store = await StateStore.load(snapshotPath, journalPath);
    expect(store.getMappingByFeishuRoot("om_root")?.following).toBe(true);
  });

  it("ignores a truncated final journal record", async () => {
    await writeFile(
      journalPath,
      `${JSON.stringify({ kind: "feishu_received", at: 1, message: feishu() })}\n{"kind":`,
      "utf8",
    );
    const store = await StateStore.load(snapshotPath, journalPath);
    expect(store.pendingFeishuMessages()).toHaveLength(1);
  });

  it("compacts journal into an atomic snapshot", async () => {
    const store = await StateStore.load(snapshotPath, journalPath, { compactEvery: 1 });
    await store.beginFeishu(feishu());
    const snapshot = JSON.parse(await readFile(snapshotPath, "utf8")) as { pendingFeishu: object };
    expect(Object.keys(snapshot.pendingFeishu)).toEqual(["om_root"]);
    expect(await readFile(journalPath, "utf8")).toBe("");
  });
});
