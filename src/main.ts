import { chmodSync, mkdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import path from "node:path";
import { BridgeHandler } from "./bridge/handler.js";
import { loadConfig } from "./config.js";
import { CardRenderer } from "./lark/card.js";
import { ChannelClient } from "./lark/channel.js";
import { parseMessage } from "./lark/message.js";
import { RaftClient } from "./raft/client.js";
import { StateStore } from "./state/store.js";

const VERSION = "0.4.2";

for (const method of ["log", "warn", "error"] as const) {
  const original = console[method].bind(console);
  console[method] = (...args: unknown[]) => original(`[${new Date().toLocaleTimeString()}]`, ...args);
}

function acquireSingleInstanceLock(pidPath: string): string {
  try {
    const pid = Number(readFileSync(pidPath, "utf8").trim());
    if (Number.isInteger(pid) && pid > 0) {
      let alive = false;
      try {
        process.kill(pid, 0);
        alive = true;
      } catch (error) {
        alive = (error as NodeJS.ErrnoException).code === "EPERM";
      }
      if (alive) {
        throw new Error(`已有 bridge 实例在运行 (pid ${pid})，拒绝启动第二个长连接。`);
      }
    }
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
  writeFileSync(pidPath, String(process.pid), { encoding: "utf8", mode: 0o600 });
  return pidPath;
}

async function runDiscovery(client: ChannelClient): Promise<void> {
  console.log("[discovery] 仅记录白名单 ID，不向 Raft 转发消息。");
  for await (const event of client.events()) {
    const parsed = parseMessage(event);
    console.log(
      `[discovery] chat_id=${parsed.chatId} sender_open_id=${parsed.senderOpenId} message_id=${parsed.messageId}`,
    );
  }
}

async function main(): Promise<void> {
  const config = loadConfig();
  console.log(`feishu-raft-bridge ${VERSION}`);
  mkdirSync(config.stateDir, { recursive: true, mode: 0o700 });
  chmodSync(config.stateDir, 0o700);
  const pidPath = acquireSingleInstanceLock(config.pidPath);

  const client = new ChannelClient({
    appId: config.appId,
    appSecret: config.appSecret,
    allowedChatIds: config.mode === "discover" ? new Set() : config.allowedChatIds,
    receiveAllMessages: config.mode === "run",
  });
  let raft: RaftClient | undefined;
  let state: StateStore | undefined;
  let handler: BridgeHandler | undefined;
  let shuttingDown = false;

  async function shutdown(signal: string): Promise<void> {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`[bridge] ${signal}，正在退出...`);
    await handler?.close();
    await client.close();
    await raft?.close();
    await state?.close();
    try {
      unlinkSync(pidPath);
    } catch {
      // The lock may already have been removed by a previous shutdown path.
    }
  }

  process.on("SIGINT", () => void shutdown("SIGINT").finally(() => process.exit(0)));
  process.on("SIGTERM", () => void shutdown("SIGTERM").finally(() => process.exit(0)));

  try {
    if (config.mode === "discover") {
      await runDiscovery(client);
      return;
    }

    state = await StateStore.load(config.snapshotPath, config.journalPath);
    raft = new RaftClient({
      bin: config.raftBin,
      profile: config.raftProfile,
      expectedHandle: config.raftExpectedHandle,
      pollIntervalMs: config.raftPollIntervalMs,
      commandTimeoutMs: config.raftCommandTimeoutMs,
    });
    await raft.verifyIdentity();
    console.log(
      `[bridge] Raft ${config.raftExpectedHandle} -> ${config.raftChannel} -> ${config.raftTargetAgent}`,
    );
    console.log(
      `[bridge] allowlists chats=${config.allowedChatIds.size} users=${config.allowedUserOpenIds.size}`,
    );

    const cardRenderer = new CardRenderer({ outbound: client.outboundCardClient() });
    handler = new BridgeHandler({
      client,
      raft,
      cardRenderer,
      stateStore: state,
      raftChannel: config.raftChannel,
      targetAgent: config.raftTargetAgent,
      allowedChatIds: config.allowedChatIds,
      allowedUserOpenIds: config.allowedUserOpenIds,
      maxConcurrentTopics: config.maxConcurrentTopics,
    });
    await handler.run();
  } finally {
    if (!shuttingDown) await shutdown("main completed");
  }
}

main().catch((error: unknown) => {
  console.error("[bridge] startup failed:", error);
  process.exitCode = 1;
});
