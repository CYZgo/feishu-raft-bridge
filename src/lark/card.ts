export interface OutboundCardClient {
  createCard(
    replyToMessageId: string,
    cardJson: string,
    opts: { replyInThread: boolean },
  ): Promise<{ messageId: string }>;
  patchCard(messageId: string, cardJson: string): Promise<void>;
}

export type CardStatus = "forwarding" | "working" | "reply" | "failure";

export interface CardContent {
  status: CardStatus;
  text?: string;
  failureReason?: string;
}

export interface CardRendererOptions {
  outbound: OutboundCardClient;
  maxAttempts?: number;
}

function stripLeakedToolMarkup(text: string): string {
  return text
    .replace(/<function_calls>[\s\S]*?<\/function_calls>/gi, "")
    .replace(/<invoke\b[^>]*>[\s\S]*?<\/invoke>/gi, "")
    .replace(/<(?:function_calls|invoke|parameter)\b[\s\S]*$/i, "")
    .replace(/<\/?(?:function_calls|invoke|parameter)\b[^>]*>/gi, "")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

function chunkMarkdown(text: string, maxLen = 2_800): string[] {
  if (text.length <= maxLen) return [text];
  const chunks: string[] = [];
  let current = "";
  for (const line of text.split("\n")) {
    if (line.length > maxLen) {
      if (current) chunks.push(current);
      current = "";
      for (let i = 0; i < line.length; i += maxLen) chunks.push(line.slice(i, i + maxLen));
      continue;
    }
    const next = current ? `${current}\n${line}` : line;
    if (next.length > maxLen) {
      if (current) chunks.push(current);
      current = line;
    } else {
      current = next;
    }
  }
  if (current) chunks.push(current);
  return chunks;
}

function buildCardJson(content: CardContent): string {
  const metadata: Record<CardStatus, { title: string; template: string; fallback: string }> = {
    forwarding: { title: "正在转交", template: "blue", fallback: "正在转交到 Raft..." },
    working: { title: "处理中", template: "blue", fallback: "已转交，等待处理结果..." },
    reply: { title: "Raft 回复", template: "green", fallback: "已收到回复。" },
    failure: { title: "转交失败", template: "red", fallback: "消息未能完成转交。" },
  };
  const meta = metadata[content.status];
  const body = stripLeakedToolMarkup(content.text?.trim() || meta.fallback);
  const elements: unknown[] = chunkMarkdown(body).map((chunk, index) => ({
    tag: "markdown",
    content: index === 0 ? chunk : `(续 ${index + 1})\n${chunk}`,
  }));
  if (content.status === "failure" && content.failureReason) {
    elements.push({ tag: "hr" });
    elements.push({ tag: "markdown", content: `错误：${content.failureReason.slice(0, 500)}` });
  }
  return JSON.stringify({
    schema: "2.0",
    header: { title: { tag: "plain_text", content: meta.title }, template: meta.template },
    body: { elements },
  });
}

export class CardRenderer {
  private readonly outbound: OutboundCardClient;
  private readonly maxAttempts: number;

  constructor(opts: CardRendererOptions) {
    this.outbound = opts.outbound;
    this.maxAttempts = opts.maxAttempts ?? 3;
  }

  async start(replyToMessageId: string, opts?: { replyInThread?: boolean }): Promise<string> {
    const result = await this.outbound.createCard(
      replyToMessageId,
      buildCardJson({ status: "forwarding" }),
      { replyInThread: opts?.replyInThread ?? true },
    );
    return result.messageId;
  }

  async patch(messageId: string, content: CardContent): Promise<void> {
    const cardJson = buildCardJson(content);
    let lastError: unknown;
    for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
      try {
        await this.outbound.patchCard(messageId, cardJson);
        return;
      } catch (error) {
        lastError = error;
        if (attempt < this.maxAttempts) {
          const delay = 500 * 2 ** (attempt - 1);
          await new Promise<void>((resolve) => setTimeout(resolve, delay));
        }
      }
    }
    throw lastError;
  }
}

export { buildCardJson as _buildCardJson, chunkMarkdown as _chunkMarkdown };
