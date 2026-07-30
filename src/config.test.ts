import { describe, expect, it } from "vitest";
import { loadConfig } from "./config.js";

const base = {
  FEISHU_APP_ID: "app",
  FEISHU_APP_SECRET: "secret",
  RAFT_PROFILE: "bridge-profile",
  RAFT_EXPECTED_HANDLE: "@bridge-agent",
  RAFT_CHANNEL: "#bridge-tasks",
  RAFT_TARGET_AGENT: "@worker-agent",
};

describe("loadConfig", () => {
  it("allows empty allowlists only in discovery mode", () => {
    expect(loadConfig({ ...base, BRIDGE_MODE: "discover" }).mode).toBe("discover");
    expect(() => loadConfig({ ...base, BRIDGE_MODE: "run" })).toThrow(/requires non-empty/);
  });

  it("parses run-mode routing and allowlists", () => {
    const config = loadConfig({
      ...base,
      BRIDGE_MODE: "run",
      ALLOWED_CHAT_IDS: "oc_1,oc_2",
      ALLOWED_USER_OPEN_IDS: "ou_1",
    });
    expect([...config.allowedChatIds]).toEqual(["oc_1", "oc_2"]);
    expect([...config.allowedUserOpenIds]).toEqual(["ou_1"]);
    expect(config.raftChannel).toBe("#bridge-tasks");
    expect(config.raftTargetAgent).toBe("@worker-agent");
  });

  it("requires explicit Raft identity and routing configuration", () => {
    expect(() =>
      loadConfig({ FEISHU_APP_ID: "app", FEISHU_APP_SECRET: "secret", BRIDGE_MODE: "discover" }),
    ).toThrow(/RAFT_PROFILE is required/);
  });
});
