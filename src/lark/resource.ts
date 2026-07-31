import { createWriteStream } from "node:fs";
import { chmod, mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { pipeline } from "node:stream/promises";
import { Transform, type Readable } from "node:stream";
import type { LarkMessageResource } from "./transport.js";

export const MAX_RAFT_ATTACHMENT_BYTES = 50 * 1024 * 1024;

interface ResourceDownloadResponse {
  getReadableStream(): Readable;
  headers?: unknown;
}

export interface MessageResourceApi {
  get(payload: {
    path: { message_id: string; file_key: string };
    params: { type: "image" | "file" };
  }): Promise<ResourceDownloadResponse>;
}

export interface DownloadedResource {
  path: string;
  fileName: string;
  mimeType?: string;
  size: number;
  cleanup(): Promise<void>;
}

function headerValue(headers: unknown, name: string): string | undefined {
  if (!headers || typeof headers !== "object") return undefined;
  const getter = (headers as { get?: (key: string) => unknown }).get;
  if (typeof getter === "function") {
    const value = getter.call(headers, name);
    return typeof value === "string" ? value : undefined;
  }
  const object = headers as Record<string, unknown>;
  const value = object[name] ?? object[name.toLowerCase()] ?? object[name.toUpperCase()];
  if (Array.isArray(value)) return typeof value[0] === "string" ? value[0] : undefined;
  return typeof value === "string" || typeof value === "number" ? String(value) : undefined;
}

function contentDispositionFileName(value: string | undefined): string | undefined {
  if (!value) return undefined;
  const encoded = /filename\*\s*=\s*UTF-8''([^;]+)/i.exec(value)?.[1];
  if (encoded) {
    try {
      return decodeURIComponent(encoded.replace(/^"|"$/g, ""));
    } catch {
      // Fall through to the plain filename form.
    }
  }
  return /filename\s*=\s*"([^"]+)"/i.exec(value)?.[1] ?? /filename\s*=\s*([^;]+)/i.exec(value)?.[1]?.trim();
}

function extensionForMime(mimeType: string | undefined): string {
  const extensions: Record<string, string> = {
    "image/gif": ".gif",
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "application/pdf": ".pdf",
    "application/zip": ".zip",
  };
  return mimeType ? (extensions[mimeType] ?? "") : "";
}

export function sanitizeResourceFileName(value: string | undefined, fallback: string): string {
  const base = path.basename((value ?? "").replace(/\\/g, "/"));
  const cleaned = base.replace(/[\u0000-\u001f\u007f/:]/g, "_").trim();
  return (cleaned || fallback).slice(0, 180);
}

class SizeLimitTransform extends Transform {
  private size = 0;

  constructor(private readonly maxBytes: number) {
    super();
  }

  override _transform(
    chunk: Buffer | string,
    encoding: BufferEncoding,
    callback: (error?: Error | null, data?: Buffer | string) => void,
  ): void {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    this.size += bytes.length;
    if (this.size > this.maxBytes) {
      callback(new Error(`飞书附件超过 Raft 50MB 单文件上限 (${this.size} bytes)`));
      return;
    }
    callback(null, bytes);
  }
}

export async function downloadMessageResource(
  api: MessageResourceApi,
  messageId: string,
  resource: Pick<LarkMessageResource, "type" | "fileKey" | "fileName">,
  maxBytes = MAX_RAFT_ATTACHMENT_BYTES,
): Promise<DownloadedResource> {
  if (resource.type !== "image" && resource.type !== "file") {
    throw new Error(`不支持下载 ${resource.type} 消息`);
  }
  const response = await api.get({
    path: { message_id: messageId, file_key: resource.fileKey },
    params: { type: resource.type },
  });
  const mimeType = headerValue(response.headers, "content-type")?.split(";", 1)[0]?.trim();
  const contentLength = Number(headerValue(response.headers, "content-length"));
  if (Number.isFinite(contentLength) && contentLength > maxBytes) {
    throw new Error(`飞书附件超过 Raft 50MB 单文件上限 (${contentLength} bytes)`);
  }

  const fromHeader = contentDispositionFileName(headerValue(response.headers, "content-disposition"));
  const fallback = `${resource.type}${extensionForMime(mimeType)}`;
  const fileName = sanitizeResourceFileName(resource.fileName ?? fromHeader, fallback);
  const directory = await mkdtemp(path.join(tmpdir(), "frb-resource-"));
  await chmod(directory, 0o700);
  const filePath = path.join(directory, fileName);
  try {
    await pipeline(
      response.getReadableStream(),
      new SizeLimitTransform(maxBytes),
      createWriteStream(filePath, { mode: 0o600 }),
    );
    const info = await stat(filePath);
    return {
      path: filePath,
      fileName,
      ...(mimeType ? { mimeType } : {}),
      size: info.size,
      cleanup: async () => rm(directory, { recursive: true, force: true }),
    };
  } catch (error) {
    await rm(directory, { recursive: true, force: true });
    throw error;
  }
}
