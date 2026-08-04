import { describe, expect, it, vi } from "vitest";
import {
  fetchThreadMessagesBefore,
  renderHistoricalMessage,
  type ThreadMessageApi,
} from "./history.js";

describe("fetchThreadMessagesBefore", () => {
  it("paginates the whole thread and stops immediately before the current mention", async () => {
    const get = vi.fn();
    const list = vi
      .fn()
      .mockResolvedValueOnce({
        code: 0,
        data: {
          has_more: true,
          page_token: "next",
          items: [
            {
              message_id: "om_root",
              thread_id: "omt_topic",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Alice" },
              body: { content: JSON.stringify({ text: "根消息" }) },
            },
            {
              message_id: "om_card",
              thread_id: "omt_topic",
              msg_type: "interactive",
              sender: { sender_type: "app", name: "Helper" },
              body: {
                content: JSON.stringify({
                  header: { title: { tag: "plain_text", content: "阶段状态" } },
                  body: { elements: [{ tag: "markdown", content: "处理中" }] },
                }),
              },
            },
          ],
        },
      })
      .mockResolvedValueOnce({
        code: 0,
        data: {
          has_more: false,
          items: [
            {
              message_id: "om_current",
              thread_id: "omt_topic",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Bob" },
              body: { content: JSON.stringify({ text: "@机器人 开始处理" }) },
            },
            {
              message_id: "om_after",
              thread_id: "omt_topic",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Carol" },
              body: { content: JSON.stringify({ text: "后续消息" }) },
            },
          ],
        },
      });
    const api = { get, list } as unknown as ThreadMessageApi;

    await expect(
      fetchThreadMessagesBefore(api, "omt_topic", "om_current", { attempts: 1 }),
    ).resolves.toEqual([
      {
        messageId: "om_root",
        senderName: "Alice",
        messageType: "text",
        text: "根消息",
        resources: [],
      },
      {
        messageId: "om_card",
        senderName: "Helper",
        messageType: "interactive",
        text: "[卡片消息] 阶段状态 / 处理中",
        resources: [],
      },
    ]);
    expect(get).not.toHaveBeenCalled();
    expect(list).toHaveBeenNthCalledWith(1, {
      params: {
        container_id_type: "thread",
        container_id: "omt_topic",
        sort_type: "ByCreateTimeAsc",
        page_size: 50,
      },
    });
    expect(list.mock.calls[1]?.[0].params.page_token).toBe("next");
  });

  it("resolves an old pending message's root id to its thread id", async () => {
    const get = vi.fn(async () => ({
      code: 0,
      data: { items: [{ message_id: "om_root", thread_id: "omt_topic" }] },
    }));
    const list = vi.fn(async (_payload: Parameters<ThreadMessageApi["list"]>[0]) => ({
      code: 0,
      data: {
        has_more: false,
        items: [
          {
            message_id: "om_root",
            msg_type: "text",
            sender: { id: "ou_private", sender_type: "user" },
            body: { content: JSON.stringify({ text: "根消息" }) },
          },
          { message_id: "om_current", msg_type: "text", body: { content: "{}" } },
        ],
      },
    }));
    const api = { get, list } as unknown as ThreadMessageApi;

    const messages = await fetchThreadMessagesBefore(api, "om_root", "om_current", {
      attempts: 1,
    });
    expect(get).toHaveBeenCalledWith({ path: { message_id: "om_root" } });
    expect(list.mock.calls[0]?.[0].params.container_id).toBe("omt_topic");
    expect(messages[0]?.senderName).toBe("群成员 1");
  });

  it("prepends a quoted message that is outside the new thread", async () => {
    const get = vi
      .fn()
      .mockResolvedValueOnce({
        code: 0,
        data: {
          items: [{
            message_id: "om_current",
            thread_id: "omt_new",
            root_id: "om_quoted",
            parent_id: "om_quoted",
          }],
        },
      })
      .mockResolvedValueOnce({
        code: 0,
        data: {
          items: [{
            message_id: "om_quoted",
            msg_type: "file",
            sender: { sender_type: "user", sender_name: "Alice" },
            body: { content: JSON.stringify({ file_key: "file-1", file_name: "plan.pdf" }) },
          }],
        },
      });
    const list = vi.fn(async () => ({
      code: 0,
      data: {
        has_more: false,
        items: [{ message_id: "om_current", msg_type: "text", body: { content: "{}" } }],
      },
    }));
    const api = { get, list } as unknown as ThreadMessageApi;

    await expect(
      fetchThreadMessagesBefore(api, "om_current", "om_current", { attempts: 1 }),
    ).resolves.toEqual([{
      messageId: "om_quoted",
      senderName: "Alice",
      messageType: "file",
      text: "[文件：plan.pdf]",
      resources: [{ type: "file", fileKey: "file-1", fileName: "plan.pdf" }],
    }]);
  });

  it("expands quoted merge-forward children and collects supported resources", async () => {
    const get = vi
      .fn()
      .mockResolvedValueOnce({
        code: 0,
        data: { items: [{ message_id: "om_current", thread_id: "omt_new" }] },
      })
      .mockResolvedValueOnce({
        code: 0,
        data: {
          items: [{
            message_id: "om_forward",
            msg_type: "merge_forward",
            sender: { id: "ou_forwarder", sender_type: "user" },
            body: { content: "{}" },
          }],
        },
      })
      .mockResolvedValueOnce({
        code: 0,
        data: {
          items: [
            {
              message_id: "om_forward",
              msg_type: "merge_forward",
              sender: { id: "ou_forwarder", sender_type: "user" },
              body: { content: "{}" },
            },
            {
              message_id: "om_child_text",
              upper_message_id: "om_forward",
              create_time: "1",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Alice" },
              body: { content: JSON.stringify({ text: "第一条正文" }) },
            },
            {
              message_id: "om_child_file",
              upper_message_id: "om_child_text",
              create_time: "2",
              msg_type: "file",
              sender: { sender_type: "user", sender_name: "Bob" },
              body: { content: JSON.stringify({ file_key: "file-1", file_name: "plan.pdf" }) },
            },
            {
              message_id: "om_child_video",
              upper_message_id: "om_forward",
              create_time: "3",
              msg_type: "media",
              sender: { sender_type: "user", sender_name: "Carol" },
              body: { content: JSON.stringify({ file_key: "video-1" }) },
            },
          ],
        },
      });
    const list = vi.fn(async () => ({
      code: 0,
      data: {
        has_more: false,
        items: [{ message_id: "om_current", msg_type: "text", body: { content: "{}" } }],
      },
    }));
    const api = { get, list } as unknown as ThreadMessageApi;

    const messages = await fetchThreadMessagesBefore(
      api,
      "om_current",
      "om_current",
      { attempts: 1 },
      "om_forward",
    );
    expect(messages).toHaveLength(1);
    expect(messages[0]?.text).toBe([
      "[合并转发]",
      "- Alice：第一条正文",
      "  - Bob：[文件：plan.pdf]",
      "- Carol：[视频消息]",
    ].join("\n"));
    expect(messages[0]?.resources).toEqual([
      { type: "file", fileKey: "file-1", fileName: "plan.pdf" },
    ]);
    expect(get).toHaveBeenNthCalledWith(3, { path: { message_id: "om_forward" } });
  });

  it("groups merge-forward messages by topic before sorting within each topic", async () => {
    const get = vi
      .fn()
      .mockResolvedValueOnce({
        code: 0,
        data: { items: [{ message_id: "om_current", thread_id: "omt_current" }] },
      })
      .mockResolvedValueOnce({
        code: 0,
        data: {
          items: [{ message_id: "om_forward", msg_type: "merge_forward", body: { content: "{}" } }],
        },
      })
      .mockResolvedValueOnce({
        code: 0,
        data: {
          items: [
            { message_id: "om_forward", msg_type: "merge_forward", body: { content: "{}" } },
            {
              message_id: "om_topic_b_root",
              thread_id: "omt_b",
              upper_message_id: "om_forward",
              create_time: "2",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Carol" },
              body: { content: JSON.stringify({ text: "话题 B" }) },
            },
            {
              message_id: "om_topic_b_reply",
              thread_id: "omt_b",
              root_id: "om_topic_b_root",
              upper_message_id: "om_forward",
              create_time: "3",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Dave" },
              body: { content: JSON.stringify({ text: "B 的较早回复" }) },
            },
            {
              message_id: "om_topic_a_reply",
              thread_id: "omt_a",
              root_id: "om_topic_a_root",
              upper_message_id: "om_forward",
              create_time: "4",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Bob" },
              body: { content: JSON.stringify({ text: "A 的较晚回复" }) },
            },
            {
              message_id: "om_topic_a_root",
              thread_id: "omt_a",
              upper_message_id: "om_forward",
              create_time: "1",
              msg_type: "text",
              sender: { sender_type: "user", sender_name: "Alice" },
              body: { content: JSON.stringify({ text: "话题 A" }) },
            },
          ],
        },
      });
    const list = vi.fn(async () => ({
      code: 0,
      data: {
        has_more: false,
        items: [{ message_id: "om_current", msg_type: "text", body: { content: "{}" } }],
      },
    }));
    const api = { get, list } as unknown as ThreadMessageApi;

    const messages = await fetchThreadMessagesBefore(
      api,
      "om_current",
      "om_current",
      { attempts: 1 },
      "om_forward",
    );

    expect(messages[0]?.text).toBe([
      "[合并转发]",
      "【话题 1】",
      "- Alice：话题 A",
      "  - Bob：A 的较晚回复",
      "【话题 2】",
      "- Carol：话题 B",
      "  - Dave：B 的较早回复",
    ].join("\n"));
  });
});

describe("renderHistoricalMessage", () => {
  it("keeps non-text messages in the history as readable placeholders", () => {
    expect(renderHistoricalMessage("file", JSON.stringify({ file_name: "方案.pdf" }))).toBe(
      "[文件：方案.pdf]",
    );
    expect(renderHistoricalMessage("image", JSON.stringify({ image_key: "img" }))).toBe("[图片]");
    expect(renderHistoricalMessage("text", "{}", true)).toBe("[已删除消息]");
  });
});
