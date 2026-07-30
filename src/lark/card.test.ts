import { describe, expect, it, vi } from "vitest";
import { _buildCardJson, _chunkMarkdown, CardRenderer } from "./card.js";

describe("CardRenderer", () => {
  it("creates and updates a transport-neutral card", async () => {
    const outbound = {
      createCard: vi.fn(async () => ({ messageId: "om_card" })),
      patchCard: vi.fn(async () => undefined),
    };
    const renderer = new CardRenderer({ outbound, maxAttempts: 1 });
    expect(await renderer.start("om_root", { replyInThread: true })).toBe("om_card");
    await renderer.patch("om_card", { status: "reply", text: "answer" });
    expect(outbound.createCard).toHaveBeenCalledWith(
      "om_root",
      expect.stringContaining("正在转交"),
      { replyInThread: true },
    );
    expect(outbound.patchCard).toHaveBeenCalledWith("om_card", expect.stringContaining("answer"));
  });

  it("chunks long markdown and strips leaked tool markup", () => {
    expect(_chunkMarkdown("x".repeat(3_000))).toHaveLength(2);
    expect(_buildCardJson({ status: "reply", text: "ok<invoke>hidden</invoke>done" })).not.toContain(
      "hidden",
    );
  });
});
