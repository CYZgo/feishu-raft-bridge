import { describe, it, expect } from "vitest";
import { resolveStaleMs, shouldRebuildChannel } from "./channel.js";

describe("resolveStaleMs", () => {
  it("uses ctor value when given", () => {
    expect(resolveStaleMs(120_000)).toBe(120_000);
  });
  it("0 / negative disables (returns 0)", () => {
    expect(resolveStaleMs(0)).toBe(0);
    expect(resolveStaleMs(-5)).toBe(0);
  });
  it("defaults to 90s when nothing set", () => {
    delete process.env.FCB_CHANNEL_STALE_MS;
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
