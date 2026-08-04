import { spawn } from "node:child_process";

export interface RaftInboxMessage {
  target: string;
  messageId: string;
  time: string;
  type: string;
  sender: string;
  body: string;
  seq?: number;
}

export interface RaftSendResult {
  messageId: string;
}

export interface RaftAttachmentResult {
  attachmentId: string;
}

export interface RaftClientOptions {
  bin: string;
  profile: string;
  expectedHandle: string;
  pollIntervalMs?: number;
  commandTimeoutMs?: number;
}

interface CommandResult {
  stdout: string;
  stderr: string;
  exitCode: number;
}

const HEADER_RE =
  /^\[target=(\S+) msg=([^\s]+) time=(.+?) type=([^\]]+)\] @([A-Za-z0-9_-]+)(?:\s[^:]*)?:\s?(.*)$/;

export function parseInbox(output: string): RaftInboxMessage[] {
  const messages: RaftInboxMessage[] = [];
  let current: RaftInboxMessage | undefined;
  for (const line of output.split(/\r?\n/)) {
    const match = HEADER_RE.exec(line);
    if (match) {
      if (current) messages.push(current);
      current = {
        target: match[1]!,
        messageId: match[2]!,
        time: match[3]!,
        type: match[4]!,
        sender: match[5]!,
        body: match[6] ?? "",
      };
      continue;
    }
    if (!current || line === "No more new messages." || line === "No new messages.") continue;
    current.body += `${current.body ? "\n" : ""}${line}`;
  }
  if (current) messages.push(current);
  return messages;
}

function findMessageId(value: unknown): string | undefined {
  if (typeof value === "string" && /^[0-9a-f]{8}-[0-9a-f-]{27}$/i.test(value)) return value;
  if (Array.isArray(value)) {
    for (const item of value) {
      const found = findMessageId(item);
      if (found) return found;
    }
  } else if (value && typeof value === "object") {
    const object = value as Record<string, unknown>;
    for (const key of ["messageId", "message_id", "id"]) {
      const found = findMessageId(object[key]);
      if (found) return found;
    }
    for (const item of Object.values(object)) {
      const found = findMessageId(item);
      if (found) return found;
    }
  }
  return undefined;
}

export function parseSendMessageId(output: string): string {
  const trimmed = output.trim();
  try {
    const id = findMessageId(JSON.parse(trimmed) as unknown);
    if (id) return id;
  } catch {
    // Fall through to the human-readable receipt parser.
  }
  const match = /Message ID:\s*([0-9a-f-]{36})/i.exec(output);
  if (match?.[1]) return match[1];
  throw new Error(`Raft send returned no message ID: ${output.slice(0, 500)}`);
}

export function parseAttachmentId(output: string): string {
  const match = /Attachment ID:\s*([0-9a-f-]{36})/i.exec(output);
  if (match?.[1]) return match[1];
  throw new Error(`Raft attachment upload returned no attachment ID: ${output.slice(0, 500)}`);
}

export function buildSendArgs(
  target: string,
  attachmentIds: readonly string[] = [],
  sendDraft = false,
): string[] {
  const args = ["message", "send"];
  if (sendDraft) args.push("--send-draft");
  args.push("--target", target);
  for (const attachmentId of attachmentIds) args.push("--attachment-id", attachmentId);
  return args;
}

export function isFreshnessHold(output: string): boolean {
  const normalized = output.toLowerCase();
  return (
    normalized.includes("freshness hold") ||
    (normalized.includes("saved as a draft") &&
      normalized.includes("review this target's synced context"))
  );
}

export class RaftClient {
  private readonly opts: Required<RaftClientOptions>;
  private commandTail: Promise<void> = Promise.resolve();
  private readonly deferredInbox: RaftInboxMessage[] = [];
  private closed = false;

  constructor(opts: RaftClientOptions) {
    this.opts = {
      ...opts,
      pollIntervalMs: opts.pollIntervalMs ?? 2_000,
      commandTimeoutMs: opts.commandTimeoutMs ?? 30_000,
    };
  }

  async verifyIdentity(): Promise<void> {
    const result = await this.enqueue(() => this.run(["profile", "show"]));
    this.ensureSuccess(result, "profile show");
    const match = /^- Handle:\s*(@[A-Za-z0-9_-]+)\s*$/m.exec(result.stdout);
    if (match?.[1] !== this.opts.expectedHandle) {
      throw new Error(
        `RAFT_PROFILE=${this.opts.profile} resolved to ${match?.[1] ?? "an unknown identity"}; ` +
          `expected ${this.opts.expectedHandle}`,
      );
    }
  }

  async uploadAttachment(
    target: string,
    filePath: string,
    mimeType?: string,
  ): Promise<RaftAttachmentResult> {
    return this.enqueue(async () => {
      const args = ["attachment", "upload", "--path", filePath, "--target", target];
      if (mimeType) args.push("--mime-type", mimeType);
      const result = await this.run(args);
      this.ensureSuccess(result, `attachment upload to ${target}`);
      return { attachmentId: parseAttachmentId(result.stdout) };
    });
  }

  async send(
    target: string,
    body: string,
    attachmentIds: readonly string[] = [],
  ): Promise<RaftSendResult> {
    return this.enqueue(async () => {
      let result = await this.run(buildSendArgs(target, attachmentIds), body);
      let combined = `${result.stdout}\n${result.stderr}`;
      if (isFreshnessHold(combined)) {
        const checked = await this.run(["message", "check"]);
        this.ensureSuccess(checked, "message check during freshness recovery");
        this.deferredInbox.push(...parseInbox(checked.stdout));
        result = await this.run(buildSendArgs(target, [], true));
        combined = `${result.stdout}\n${result.stderr}`;
      }
      this.ensureSuccess(result, `message send to ${target}`);
      if (isFreshnessHold(combined)) {
        throw new Error(`Raft freshness hold remained after re-checking ${target}`);
      }
      return { messageId: parseSendMessageId(result.stdout) };
    });
  }

  async lookupSeq(target: string, messageId: string): Promise<number | undefined> {
    return this.enqueue(async () => {
      const result = await this.run(["message", "read", "--target", target, "--around", messageId]);
      if (result.exitCode !== 0) return undefined;
      const escaped = messageId.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const match = new RegExp(`seq=(\\d+)\\s+msg=${escaped}`).exec(result.stdout);
      return match?.[1] ? Number(match[1]) : undefined;
    });
  }

  async *events(): AsyncIterable<RaftInboxMessage> {
    while (!this.closed) {
      while (this.deferredInbox.length > 0) yield this.deferredInbox.shift()!;
      try {
        const messages = await this.enqueue(async () => {
          const result = await this.run(["message", "check"]);
          this.ensureSuccess(result, "message check");
          return parseInbox(result.stdout);
        });
        for (const message of messages) yield message;
      } catch (error) {
        if (!this.closed) console.error("[raft] inbox poll failed; retrying:", error);
      }
      if (!this.closed) await this.sleep(this.opts.pollIntervalMs);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.commandTail;
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const run = this.commandTail.then(operation, operation);
    this.commandTail = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  private run(args: string[], input?: string): Promise<CommandResult> {
    return new Promise((resolve, reject) => {
      const child = spawn(this.opts.bin, args, {
        env: { ...process.env, RAFT_PROFILE: this.opts.profile },
        stdio: ["pipe", "pipe", "pipe"],
      });
      let stdout = "";
      let stderr = "";
      child.stdout.setEncoding("utf8");
      child.stderr.setEncoding("utf8");
      child.stdout.on("data", (chunk: string) => (stdout += chunk));
      child.stderr.on("data", (chunk: string) => (stderr += chunk));
      const timer = setTimeout(() => child.kill("SIGTERM"), this.opts.commandTimeoutMs);
      timer.unref();
      child.once("error", (error) => {
        clearTimeout(timer);
        reject(error);
      });
      child.once("close", (code) => {
        clearTimeout(timer);
        resolve({ stdout, stderr, exitCode: code ?? 1 });
      });
      if (input !== undefined) child.stdin.end(input);
      else child.stdin.end();
    });
  }

  private ensureSuccess(result: CommandResult, operation: string): void {
    if (result.exitCode === 0) return;
    const detail = (result.stderr || result.stdout).trim().slice(0, 1_000);
    throw new Error(`raft ${operation} failed (exit ${result.exitCode}): ${detail}`);
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(resolve, ms);
      timer.unref();
    });
  }
}
