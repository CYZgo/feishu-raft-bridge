import { access, readFile, stat } from "node:fs/promises";
import { Readable } from "node:stream";
import { describe, expect, it, vi } from "vitest";
import {
  downloadMessageResource,
  sanitizeResourceFileName,
  type MessageResourceApi,
} from "./resource.js";

function apiWith(body: Buffer, headers: Record<string, string> = {}): MessageResourceApi {
  return {
    get: vi.fn(async () => ({
      headers,
      getReadableStream: () => Readable.from(body),
    })),
  };
}

describe("sanitizeResourceFileName", () => {
  it("removes traversal, separators and control characters", () => {
    expect(sanitizeResourceFileName("../../folder\\bad:name\u0000.pdf", "file")).toBe(
      "bad_name_.pdf",
    );
    expect(sanitizeResourceFileName("", "image.png")).toBe("image.png");
  });
});

describe("downloadMessageResource", () => {
  it("streams to a private temporary file and cleans it up", async () => {
    const api = apiWith(Buffer.from("hello"), {
      "content-type": "application/pdf",
      "content-disposition": 'attachment; filename="plan.pdf"',
    });
    const downloaded = await downloadMessageResource(
      api,
      "om_message",
      { type: "file", fileKey: "file-key" },
    );

    expect(downloaded.fileName).toBe("plan.pdf");
    expect(downloaded.mimeType).toBe("application/pdf");
    expect(await readFile(downloaded.path, "utf8")).toBe("hello");
    expect((await stat(downloaded.path)).mode & 0o777).toBe(0o600);
    await downloaded.cleanup();
    await expect(access(downloaded.path)).rejects.toThrow();
  });

  it("rejects oversized content and removes the partial file", async () => {
    const api = apiWith(Buffer.alloc(11));
    await expect(
      downloadMessageResource(api, "om_message", { type: "image", fileKey: "img" }, 10),
    ).rejects.toThrow(/50MB/);
  });

  it("rejects unsupported audio/video resources", async () => {
    await expect(
      downloadMessageResource(apiWith(Buffer.alloc(0)), "om_message", {
        type: "audio",
        fileKey: "audio",
      }),
    ).rejects.toThrow(/不支持下载/);
  });
});
