import { describe, expect, it, vi } from "vitest";
import { type BrokersCluster, topicGone, untilEveryBroker } from "./every-broker";

import type { KafkaReadBroker } from "./message-fetch";

const brokerError = (type: string) => Object.assign(new Error(type), { type });

/** A cluster whose brokers are told apart by their node id alone. */
function cluster(
  nodeIds: string[],
  unreachable: string[] = [],
): BrokersCluster & { refreshMetadata: ReturnType<typeof vi.fn> } {
  return {
    refreshMetadata: vi.fn(async () => undefined),
    getNodeIds: () => nodeIds,
    findBroker: async ({ nodeId }) => {
      if (unreachable.includes(nodeId)) throw new Error("connect ECONNREFUSED");
      return { nodeId } as unknown as KafkaReadBroker;
    },
  };
}

const nodeIdOf = (broker: KafkaReadBroker) => (broker as unknown as { nodeId: string }).nodeId;

describe("untilEveryBroker", () => {
  it("waits for the slowest broker and asks no broker again once it has applied the change", async () => {
    const appliesAt: Record<string, number> = { "1": 1, "2": 4, "3": 2 };
    const asked: Record<string, number> = { "1": 0, "2": 0, "3": 0 };
    const brokers = cluster(["1", "2", "3"]);

    await untilEveryBroker(
      async () => brokers,
      async (broker) => {
        asked[nodeIdOf(broker)] += 1;
        return asked[nodeIdOf(broker)] >= appliesAt[nodeIdOf(broker)];
      },
      { timeoutMs: 5_000, pollMs: 1 },
    );

    expect(asked).toEqual(appliesAt);
    expect(brokers.refreshMetadata).toHaveBeenCalledOnce();
  });

  it("does not wait for a broker that cannot be asked", async () => {
    const asked: string[] = [];

    await untilEveryBroker(
      async () => cluster(["1", "2", "3"], ["1"]),
      async (broker) => {
        asked.push(nodeIdOf(broker));
        if (nodeIdOf(broker) === "2") throw new Error("the connection was closed");
        return asked.filter((nodeId) => nodeId === "3").length === 3;
      },
      { timeoutMs: 5_000, pollMs: 1 },
    );

    expect(asked.filter((nodeId) => nodeId === "2")).toHaveLength(1);
    expect(asked.filter((nodeId) => nodeId === "3")).toHaveLength(3);
  });

  it("stops waiting, and asking, after the limit", async () => {
    const applied = vi.fn(async () => false);

    await untilEveryBroker(async () => cluster(["1"]), applied, { timeoutMs: 30, pollMs: 1 });

    const asked = applied.mock.calls.length;
    expect(asked).toBeGreaterThan(1);
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(applied.mock.calls.length).toBeLessThanOrEqual(asked + 1);
  });

  it("never fails: the change is made already", async () => {
    const closed = async (): Promise<BrokersCluster> => {
      throw new Error("Kafka connection is disconnected");
    };

    await expect(untilEveryBroker(closed, async () => true, { timeoutMs: 5_000 })).resolves.toBeUndefined();
  });
});

describe("topicGone", () => {
  const broker = (metadata: () => Promise<unknown>) => ({ metadata: vi.fn(metadata) }) as unknown as KafkaReadBroker;

  it("asks the broker for that topic alone", async () => {
    const listed = broker(async () => ({ topicMetadata: [] }));

    await expect(topicGone(listed, "orders")).resolves.toBe(false);
    expect(listed.metadata).toHaveBeenCalledExactlyOnceWith(["orders"]);
  });

  it.each([
    { type: "UNKNOWN_TOPIC_OR_PARTITION", gone: true },
    { type: "LEADER_NOT_AVAILABLE", gone: false },
  ])("is $gone when the broker answers $type", async ({ type, gone }) => {
    const failing = broker(async () => {
      throw brokerError(type);
    });

    await expect(topicGone(failing, "orders")).resolves.toBe(gone);
  });
});
