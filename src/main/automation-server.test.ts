import { mkdtemp, readFile, rm } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DEFAULT_AGENT_DEFAULTS, isQueuedMessageReceipt, type QueuedMessageReceipt } from "@openbot/contracts/ipc";
import { isDynamicRecord, isNumber, isString } from "@openbot/contracts/runtime-values";
import { registerSecretValue } from "@openbot/logging";
import { Effect } from "effect";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import {
  type AgentFraming,
  OPENBOT_FORK_BRIDGE_PROTOCOL,
  OpenBotForkBridge,
} from "../backend/agent/openbot-fork-bridge";
import { AutomationServer } from "./automation-server";

interface Delivery {
  id: string;
  agentId: string;
  text: string;
}

interface BridgeFrame {
  type: string;
  sequence?: number;
  reason?: string;
  data?: unknown;
}

interface BridgeHttpError {
  error: { code: string };
}

describe("OpenBot fork bridge", () => {
  let root = "";
  let bridge: OpenBotForkBridge;
  let server: AutomationServer;
  let baseUrl = "";
  let token = "";
  const deliveries = new Map<string, Delivery>();
  const receipts = new Map<string, QueuedMessageReceipt>();
  let messages = 0;

  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), "openbot-fork-bridge-"));
    bridge = new OpenBotForkBridge();
    deliveries.clear();
    receipts.clear();
    messages = 0;
    server = new AutomationServer({
      root,
      bridge,
      listAgents: () => [
        {
          id: "agent-1",
          name: "Ada",
          allowAutomation: true,
          provider: "claude",
          model: "claude-sonnet-5-5",
          reasoningEffort: "high",
        },
      ],
      agentDefaults: () => ({ ...DEFAULT_AGENT_DEFAULTS, automationRunsPerHour: 1 }),
      listModels: () => [],
      providerStatuses: () => [],
      listRoutines: () => [],
      runRoutine: () => Effect.die(new Error("Unused")),
      sendMessage: (input, framing) => {
        messages += 1;
        const key = `${input.agentId}\0${input.clientMessageId}`;
        const existing = receipts.get(key);
        if (existing) return Effect.succeed(existing);
        const id = `delivery-${deliveries.size + 1}`;
        deliveries.set(id, { id, agentId: input.agentId, text: input.text });
        const receipt: QueuedMessageReceipt = {
          messageId: `message-${id}`,
          deliveries: [{ id, recipientAgentId: input.agentId, status: "queued", position: 1 }],
        };
        receipts.set(key, receipt);
        bridge.setDeliveryFraming([id], input.agentId, framing);
        return Effect.succeed(receipt);
      },
      messageIsRetry: (input) => receipts.has(`${input.agentId}\0${input.clientMessageId}`),
      getLocalAttention: () => ({ prompts: [], approvals: [], browserTakeovers: [] }),
      respondToLocalAttention: () => Effect.void,
      delivery: (deliveryId) => {
        const delivery = deliveries.get(deliveryId);
        return delivery
          ? {
              recipientAgentId: delivery.agentId,
              status: "queued",
              turnId: null,
              error: null,
              text: delivery.text,
            }
          : null;
      },
      turnAnswer: () => null,
      updateAgent: (input) =>
        Effect.succeed({
          id: input.agentId,
          name: "Ada",
          provider: input.provider ?? "claude",
          model: input.model ?? "claude-sonnet-5-5",
          reasoningEffort: input.reasoningEffort ?? "high",
        }),
      clearAgentContext: () => Effect.void,
      marketplace: () => ({
        plugins: [
          {
            slug: "example",
            name: "Example",
            installed: true,
            enabled: false,
          },
        ],
        servers: [{ id: "server-1", name: "Example", transport: "http", enabled: false, catalogSlug: "example" }],
      }),
    });
    await Effect.runPromise(server.sync());
    baseUrl = (await readFile(join(root, "url"), "utf8")).trim();
    token = (await readFile(join(root, "token"), "utf8")).trim();
  });

  afterEach(async () => {
    await Effect.runPromise(server.stop());
    await rm(root, { recursive: true, force: true });
  });

  it("publishes a loopback status and protocol file with intact bearer, Host, and Origin checks", async () => {
    const status = await fetch(`${baseUrl}/v1/status`, { headers: { authorization: `Bearer ${token}` } });
    expect(status.status).toBe(200);
    expect(await status.json()).toMatchObject({
      protocol: OPENBOT_FORK_BRIDGE_PROTOCOL,
      available: true,
      capabilities: expect.arrayContaining(["messaging", "prompt_overrides", "events"]),
    });
    expect(new URL(baseUrl).hostname).toBe("127.0.0.1");
    expect((await readFile(join(root, "protocol"), "utf8")).trim()).toBe(OPENBOT_FORK_BRIDGE_PROTOCOL);

    const missingToken = await fetch(`${baseUrl}/v1/status`);
    await expect(missingToken.json()).resolves.toMatchObject({
      error: { code: "unauthorized", retryable: false },
    });
    const origin = await fetch(`${baseUrl}/v1/status`, {
      headers: { authorization: `Bearer ${token}`, origin: "https://example.test" },
    });
    expect(origin.status).toBe(403);
    expect(await origin.json()).toMatchObject({ error: { code: "forbidden" } });

    const foreignHost = await rawRequest(`${baseUrl}/v1/status`, token, { Host: "example.test" });
    expect(foreignHost.status).toBe(403);
    expect(foreignHost.body).toMatchObject({ error: { code: "forbidden" } });
  });

  it("returns a stable error envelope and enforces the 32 KiB body limit", async () => {
    const invalid = await fetch(`${baseUrl}/v1/agents/agent-1/messages`, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: "{",
    });

    expect(invalid.status).toBe(400);
    expect(await invalid.json()).toEqual({
      error: {
        code: "invalid_request",
        message: "The request body is not JSON.",
        retryable: false,
        retryAfterSeconds: null,
      },
    });

    const large = await fetch(`${baseUrl}/v1/agents/agent-1/messages`, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: JSON.stringify({ text: "x".repeat(34 * 1024), clientMessageId: "large" }),
    });
    expect(large.status).toBe(413);
    expect(await large.json()).toMatchObject({ error: { code: "payload_too_large" } });
  });

  it("returns redacted marketplace catalog and installed state", async () => {
    const response = await fetch(`${baseUrl}/v1/marketplace`, {
      headers: { authorization: `Bearer ${token}` },
    });
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({
      plugins: [{ slug: "example", name: "Example", installed: true, enabled: false }],
      servers: [{ id: "server-1", name: "Example", transport: "http", enabled: false, catalogSlug: "example" }],
    });
  });

  it("keeps retry receipts stable, rejects mismatched payloads, and applies per-message framing precedence", async () => {
    const persistent = await fetch(`${baseUrl}/v1/agents/agent-1/framing`, {
      method: "PUT",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: JSON.stringify({ systemPrompt: "persistent", role: "worker" }),
    });
    expect(persistent.status).toBe(200);

    const first = await sendMessage("hello", "retry-1", {
      systemPrompt: "override",
      role: "focused",
      instructions: "inspect only",
    });
    const second = await sendMessage("hello", "retry-1", {
      systemPrompt: "override",
      role: "focused",
      instructions: "inspect only",
    });
    expect(first.status).toBe(202);
    expect(second.status).toBe(202);
    const firstPayload = await first.json();
    expect(isQueuedMessageReceipt(firstPayload)).toBe(true);
    if (!isQueuedMessageReceipt(firstPayload)) throw new Error("Expected a message receipt.");
    expect(await second.json()).toEqual(firstPayload);
    expect(messages).toBe(2);

    const [delivery] = firstPayload.deliveries;
    if (!delivery) throw new Error("Expected one delivery.");
    const deliveryId = delivery.id;
    expect(bridge.framingForTurn("agent-1", [deliveryId])).toEqual({
      systemPrompt: "override",
      role: "focused",
      instructions: "inspect only",
    });
    expect(bridge.framingForTurn("agent-1", [])).toEqual({ systemPrompt: "persistent", role: "worker" });
    bridge.setDeliveryFraming(["parallel-a"], "agent-1", { systemPrompt: "thread A" });
    bridge.setDeliveryFraming(["parallel-b"], "agent-1", { systemPrompt: "thread B" });
    expect(bridge.framingForTurn("agent-1", ["parallel-a"])).toEqual({ systemPrompt: "thread A" });
    expect(bridge.framingForTurn("agent-1", ["parallel-b"])).toEqual({ systemPrompt: "thread B" });

    const mismatch = await sendMessage("different", "retry-1", {
      systemPrompt: "override",
      role: "focused",
      instructions: "inspect only",
    });
    expect(mismatch.status).toBe(202);
    expect(await mismatch.json()).toEqual(firstPayload);

    const rateLimited = await sendMessage("new work", "new-key");
    expect(rateLimited.status).toBe(429);
    expect(await rateLimited.json()).toMatchObject({ error: { code: "rate_limited" } });
  });

  it("streams events, replays on reconnect, and resets when history expires", async () => {
    expect(await rejectedSocketStatus({ authorization: "Bearer wrong" })).toBe(401);
    expect(
      await rejectedSocketStatus({
        authorization: `Bearer ${token}`,
        origin: "https://example.test",
      }),
    ).toBe(403);
    const secret = "bridge-token-9c5d";
    registerSecretValue(secret);
    const firstEvent = bridge.publish("delivery.changed", "agent-1", {
      deliveryId: "delivery-seed",
      status: "queued",
      error: `authorization=Bearer ${secret}`,
    });
    const { client, messages: frames } = await connectSocket();
    client.send(
      JSON.stringify({
        type: "subscribe",
        protocol: OPENBOT_FORK_BRIDGE_PROTOCOL,
        resumeAfter: 0,
        agentIds: ["agent-1"],
      }),
    );
    await waitFor(() => frames.some((frame) => frame.type === "event" && frame.sequence === firstEvent.sequence));
    expect(JSON.stringify(frames)).not.toContain(secret);
    const live = bridge.publish("attention.changed", "agent-1", { prompts: [] });
    await waitFor(() => frames.some((frame) => frame.sequence === live.sequence));
    client.close();
    await waitFor(() => client.readyState === WebSocket.CLOSED);

    const reconnect = await connectSocket();
    reconnect.client.send(
      JSON.stringify({
        type: "subscribe",
        protocol: OPENBOT_FORK_BRIDGE_PROTOCOL,
        resumeAfter: firstEvent.sequence,
        agentIds: ["agent-1"],
      }),
    );
    await waitFor(() => reconnect.messages.some((frame) => frame.sequence === live.sequence));
    reconnect.client.close();

    for (let index = 0; index < 520; index += 1) bridge.publish("engine.status", null, { index });
    const expired = await connectSocket();
    expired.client.send(
      JSON.stringify({
        type: "subscribe",
        protocol: OPENBOT_FORK_BRIDGE_PROTOCOL,
        resumeAfter: 0,
        agentIds: [],
      }),
    );
    await waitFor(() => expired.messages.some((frame) => frame.type === "reset"));
    expect(expired.messages.find((frame) => frame.type === "reset")).toEqual({
      type: "reset",
      reason: "history-expired",
    });
    expired.client.close();
  });

  async function sendMessage(text: string, clientMessageId: string, framing?: AgentFraming) {
    return fetch(`${baseUrl}/v1/agents/agent-1/messages`, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: JSON.stringify({ text, clientMessageId, ...(framing ? { framing } : {}) }),
    });
  }

  async function connectSocket() {
    const client = new WebSocket(`${baseUrl.replace("http", "ws")}/v1/events`, {
      headers: { authorization: `Bearer ${token}` },
    });
    const frames: BridgeFrame[] = [];
    await new Promise<void>((resolve, reject) => {
      client.once("open", resolve);
      client.once("error", reject);
    });
    client.on("message", (raw) => {
      const frame = JSON.parse(raw.toString());
      if (isBridgeFrame(frame)) frames.push(frame);
    });
    return { client, messages: frames };
  }

  function rejectedSocketStatus(headers: Record<string, string>) {
    return new Promise<number>((resolve, reject) => {
      const client = new WebSocket(`${baseUrl.replace("http", "ws")}/v1/events`, { headers });
      client.once("unexpected-response", (_request, response) => {
        const status = response.statusCode ?? 0;
        response.resume();
        client.terminate();
        resolve(status);
      });
      client.once("error", reject);
    });
  }
});

function rawRequest(
  url: string,
  token: string,
  headers: Record<string, string>,
): Promise<{ status: number; body: BridgeHttpError }> {
  const target = new URL(url);
  return new Promise((resolve, reject) => {
    const request = httpRequest(
      {
        hostname: target.hostname,
        port: target.port,
        path: target.pathname,
        headers: { authorization: `Bearer ${token}`, ...headers },
      },
      (response) => {
        const chunks: Buffer[] = [];
        response.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
        response.on("end", () => {
          const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
          if (!isBridgeHttpError(body)) reject(new Error("Expected a bridge error body."));
          else resolve({ status: response.statusCode ?? 0, body });
        });
      },
    );
    request.on("error", reject);
    request.end();
  });
}

function isBridgeFrame(value: unknown): value is BridgeFrame {
  return (
    isDynamicRecord(value) &&
    isString(value.type) &&
    (value.sequence === undefined || isNumber(value.sequence)) &&
    (value.reason === undefined || isString(value.reason))
  );
}

function isBridgeHttpError(value: unknown): value is BridgeHttpError {
  return isDynamicRecord(value) && isDynamicRecord(value.error) && isString(value.error.code);
}

async function waitFor(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 5_000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for bridge state.");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}
