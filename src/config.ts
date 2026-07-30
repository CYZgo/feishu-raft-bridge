import os from "node:os";
import path from "node:path";
import { config as loadDotenv } from "dotenv";
import { z } from "zod";

loadDotenv();

const DEFAULT_STATE_DIR = path.join(os.homedir(), ".feishu-raft-bridge");

const EnvSchema = z.object({
  FEISHU_APP_ID: z.string().min(1, "FEISHU_APP_ID is required"),
  FEISHU_APP_SECRET: z.string().min(1, "FEISHU_APP_SECRET is required"),
  FEISHU_BOT_OPEN_ID: z.string().optional(),
  BRIDGE_MODE: z.enum(["discover", "run"]).optional(),
  ALLOWED_CHAT_IDS: z.string().optional(),
  ALLOWED_USER_OPEN_IDS: z.string().optional(),
  RAFT_BIN: z.string().optional(),
  RAFT_PROFILE: z
    .string({ required_error: "RAFT_PROFILE is required" })
    .trim()
    .min(1, "RAFT_PROFILE is required"),
  RAFT_EXPECTED_HANDLE: z
    .string({ required_error: "RAFT_EXPECTED_HANDLE is required" })
    .trim()
    .min(1, "RAFT_EXPECTED_HANDLE is required"),
  RAFT_CHANNEL: z
    .string({ required_error: "RAFT_CHANNEL is required" })
    .trim()
    .min(1, "RAFT_CHANNEL is required"),
  RAFT_TARGET_AGENT: z
    .string({ required_error: "RAFT_TARGET_AGENT is required" })
    .trim()
    .min(1, "RAFT_TARGET_AGENT is required"),
  RAFT_POLL_INTERVAL_MS: z.string().optional(),
  RAFT_COMMAND_TIMEOUT_MS: z.string().optional(),
  STATE_DIR: z.string().optional(),
});

export interface Config {
  appId: string;
  appSecret: string;
  botOpenId: string;
  mode: "discover" | "run";
  allowedChatIds: Set<string>;
  allowedUserOpenIds: Set<string>;
  raftBin: string;
  raftProfile: string;
  raftExpectedHandle: string;
  raftChannel: string;
  raftTargetAgent: string;
  raftPollIntervalMs: number;
  raftCommandTimeoutMs: number;
  stateDir: string;
  snapshotPath: string;
  journalPath: string;
  pidPath: string;
}

function csvSet(value: string | undefined): Set<string> {
  return new Set(
    (value ?? "")
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean),
  );
}

function positiveNumber(value: string | undefined, fallback: number): number {
  const parsed = value === undefined ? Number.NaN : Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

export function loadConfig(envSource: NodeJS.ProcessEnv = process.env): Config {
  const parsed = EnvSchema.safeParse(envSource);
  if (!parsed.success) {
    const issues = parsed.error.issues
      .map((i) => `  - ${i.path.join(".")}: ${i.message}`)
      .join("\n");
    throw new Error(`Invalid configuration:\n${issues}\n\n复制 .env.example 为 .env 并填好凭证。`);
  }
  const env = parsed.data;
  const mode = env.BRIDGE_MODE ?? "run";
  const allowedChatIds = csvSet(env.ALLOWED_CHAT_IDS);
  const allowedUserOpenIds = csvSet(env.ALLOWED_USER_OPEN_IDS);
  if (mode === "run" && (allowedChatIds.size === 0 || allowedUserOpenIds.size === 0)) {
    throw new Error(
      "BRIDGE_MODE=run requires non-empty ALLOWED_CHAT_IDS and ALLOWED_USER_OPEN_IDS. " +
        "Use BRIDGE_MODE=discover only to observe IDs without forwarding messages.",
    );
  }

  const raftChannel = env.RAFT_CHANNEL;
  const raftTargetAgent = env.RAFT_TARGET_AGENT;
  const raftExpectedHandle = env.RAFT_EXPECTED_HANDLE;
  if (!raftChannel.startsWith("#")) throw new Error("RAFT_CHANNEL must start with #");
  if (!raftTargetAgent.startsWith("@")) throw new Error("RAFT_TARGET_AGENT must start with @");
  if (!raftExpectedHandle.startsWith("@")) throw new Error("RAFT_EXPECTED_HANDLE must start with @");

  const stateDir = env.STATE_DIR?.trim() || DEFAULT_STATE_DIR;

  return {
    appId: env.FEISHU_APP_ID,
    appSecret: env.FEISHU_APP_SECRET,
    botOpenId: env.FEISHU_BOT_OPEN_ID ?? "",
    mode,
    allowedChatIds,
    allowedUserOpenIds,
    raftBin: env.RAFT_BIN?.trim() || "raft",
    raftProfile: env.RAFT_PROFILE,
    raftExpectedHandle,
    raftChannel,
    raftTargetAgent,
    raftPollIntervalMs: positiveNumber(env.RAFT_POLL_INTERVAL_MS, 2_000),
    raftCommandTimeoutMs: positiveNumber(env.RAFT_COMMAND_TIMEOUT_MS, 30_000),
    stateDir,
    snapshotPath: path.join(stateDir, "state.snapshot.json"),
    journalPath: path.join(stateDir, "events.ndjson"),
    pidPath: path.join(stateDir, "bridge.pid"),
  };
}
