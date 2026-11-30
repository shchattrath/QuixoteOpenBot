export const OPENBOT_FORK_BRIDGE_PROTOCOL = "openbot-fork-bridge-v1";
export const OPENBOT_FORK_BRIDGE_REVISION = "1";

export interface AgentFraming {
  systemPrompt: string;
  role?: string;
  instructions?: string;
}

export type BridgeEventKind = "engine.status" | "agent.changed" | "delivery.changed" | "attention.changed";

export interface BridgeEvent {
  type: "event";
  eventId: string;
  sequence: number;
  occurredAt: string;
  kind: BridgeEventKind;
  agentId: string | null;
  data: unknown;
}

interface DeliveryFraming {
  agentId: string;
  framing: AgentFraming;
}

interface BridgeRevision {
  revision: number;
  framing: AgentFraming;
}

const EVENT_LIMIT = 512;

export class OpenBotForkBridge {
  readonly #agentFraming = new Map<string, BridgeRevision>();
  readonly #deliveryFraming = new Map<string, DeliveryFraming>();
  readonly #events: BridgeEvent[] = [];
  readonly #listeners = new Set<(event: BridgeEvent) => void>();
  #sequence = 0;

  setAgentFraming(agentId: string, framing: AgentFraming): number {
    const next = (this.#agentFraming.get(agentId)?.revision ?? 0) + 1;
    this.#agentFraming.set(agentId, { framing, revision: next });
    return next;
  }

  setDeliveryFraming(deliveryIds: readonly string[], agentId: string, framing: AgentFraming | undefined): void {
    if (!framing) return;
    for (const deliveryId of deliveryIds) this.#deliveryFraming.set(deliveryId, { agentId, framing });
  }

  framingForTurn(agentId: string, deliveryIds: readonly string[]): AgentFraming | null {
    let deliveryFraming: AgentFraming | undefined;
    for (const deliveryId of deliveryIds) {
      const found = this.#deliveryFraming.get(deliveryId);
      if (found?.agentId === agentId) deliveryFraming = found.framing;
    }
    return deliveryFraming ?? this.#agentFraming.get(agentId)?.framing ?? null;
  }

  forgetDeliveries(deliveryIds: readonly string[]): void {
    for (const deliveryId of deliveryIds) this.#deliveryFraming.delete(deliveryId);
  }

  publish(kind: BridgeEventKind, agentId: string | null, data: unknown): BridgeEvent {
    const sequence = ++this.#sequence;
    const event: BridgeEvent = {
      type: "event",
      eventId: `bridge-${sequence}`,
      sequence,
      occurredAt: new Date().toISOString(),
      kind,
      agentId,
      data,
    };
    this.#events.push(event);
    if (this.#events.length > EVENT_LIMIT) this.#events.splice(0, this.#events.length - EVENT_LIMIT);
    for (const listener of this.#listeners) listener(event);
    return event;
  }

  subscribe(listener: (event: BridgeEvent) => void): () => void {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  }

  eventsAfter(sequence: number): readonly BridgeEvent[] {
    return this.#events.filter((event) => event.sequence > sequence);
  }

  firstSequence(): number | null {
    return this.#events[0]?.sequence ?? null;
  }

  lastSequence(): number {
    return this.#sequence;
  }
}
