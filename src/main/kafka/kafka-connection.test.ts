import { describe, expect, it, vi } from "vitest";
import { untilEveryBroker } from "./every-broker";
import { KafkaConnection } from "./kafka-connection";

import type { KafkaReadCluster } from "./message-fetch";

vi.mock("./every-broker", async (importOriginal) => {
  const original = await importOriginal<typeof import("./every-broker")>();
  return { ...original, untilEveryBroker: vi.fn(original.untilEveryBroker) };
});

describe("KafkaConnection read cluster lifecycle", () => {
  it("waits for a pending read cluster and disconnects it exactly once", async () => {
    const connection = await KafkaConnection.connect({ bootstrap: "127.0.0.1:1" });
    let releaseCluster!: (cluster: KafkaReadCluster) => void;
    const pendingCluster = new Promise<KafkaReadCluster>((resolve) => {
      releaseCluster = resolve;
    });
    const disconnect = vi.fn(async () => undefined);
    const cluster = { disconnect } as unknown as KafkaReadCluster;
    const internals = connection as unknown as {
      messageCluster?: KafkaReadCluster;
      messageClusterConnect?: Promise<KafkaReadCluster>;
    };
    internals.messageClusterConnect = pendingCluster;

    let completed = false;
    const closing = connection.disconnect().then(() => {
      completed = true;
    });
    await Promise.resolve();
    expect(completed).toBe(false);
    expect(disconnect).not.toHaveBeenCalled();

    releaseCluster(cluster);
    await closing;

    expect(disconnect).toHaveBeenCalledOnce();
    expect(internals.messageCluster).toBeUndefined();
    expect(internals.messageClusterConnect).toBeUndefined();
  });
});

describe("KafkaConnection.onDisconnect", () => {
  it("runs its listeners once on disconnect, and at once when already disconnected", async () => {
    const connection = await KafkaConnection.connect({ bootstrap: "127.0.0.1:1" });
    const calls: string[] = [];

    connection.onDisconnect(() => {
      calls.push("sync");
    });
    connection.onDisconnect(async () => {
      calls.push("async");
      throw new Error("a failing listener does not stop the others");
    });
    await connection.disconnect();
    await connection.disconnect();
    expect(calls).toEqual(["sync", "async"]);

    connection.onDisconnect(() => {
      calls.push("late");
    });
    await vi.waitFor(() => expect(calls).toEqual(["sync", "async", "late"]));
  });
});

describe("KafkaConnection.deleteTopic", () => {
  it("deletes exactly the named topic through a connected admin client", async () => {
    const connection = await KafkaConnection.connect({ bootstrap: "127.0.0.1:1" });
    const admin = {
      connect: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      deleteTopics: vi.fn(async () => undefined),
    };
    (connection as unknown as { kafka: unknown }).kafka = { admin: () => admin };

    await expect(connection.deleteTopic("orders")).resolves.toEqual({ topic: "orders" });

    expect(admin.connect).toHaveBeenCalledOnce();
    expect(admin.deleteTopics).toHaveBeenCalledWith({ topics: ["orders"] });
    expect(admin.disconnect).toHaveBeenCalledOnce();
  });

  it("refuses an empty topic name and still disconnects after a broker error", async () => {
    const connection = await KafkaConnection.connect({ bootstrap: "127.0.0.1:1" });
    const admin = {
      connect: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      deleteTopics: vi.fn(async () => {
        throw new Error("This server does not host this topic-partition");
      }),
    };
    (connection as unknown as { kafka: unknown }).kafka = { admin: () => admin };

    await expect(connection.deleteTopic("")).rejects.toThrow("a topic name is required");
    expect(admin.connect).not.toHaveBeenCalled();

    await expect(connection.deleteTopic("missing")).rejects.toThrow("does not host");
    expect(admin.disconnect).toHaveBeenCalledOnce();
  });
});

describe("KafkaConnection.deleteTopics", () => {
  it("deletes the topics one by one in a single admin session and reports each outcome", async () => {
    const connection = await KafkaConnection.connect({ bootstrap: "127.0.0.1:1" });
    const admin = {
      connect: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      deleteTopics: vi.fn(async ({ topics }: { topics: string[] }) => {
        if (topics[0] === "missing") throw new Error("This server does not host this topic-partition");
      }),
    };
    (connection as unknown as { kafka: unknown }).kafka = { admin: () => admin };

    await expect(connection.deleteTopics(["orders", "missing", "orders", "", "payments"])).resolves.toEqual({
      deleted: ["orders", "payments"],
      failed: [{ topic: "missing", error: "This server does not host this topic-partition" }],
    });

    expect(admin.connect).toHaveBeenCalledOnce();
    expect(admin.deleteTopics.mock.calls.map(([call]) => call)).toEqual([
      { topics: ["orders"] },
      { topics: ["missing"] },
      { topics: ["payments"] },
    ]);
    expect(admin.disconnect).toHaveBeenCalledOnce();
  });

  it("refuses an empty selection without connecting", async () => {
    const connection = await KafkaConnection.connect({ bootstrap: "127.0.0.1:1" });
    const admin = { connect: vi.fn(async () => undefined), disconnect: vi.fn(async () => undefined) };
    (connection as unknown as { kafka: unknown }).kafka = { admin: () => admin };

    await expect(connection.deleteTopics([])).rejects.toThrow("at least one topic name is required");
    await expect(connection.deleteTopics([""])).rejects.toThrow("at least one topic name is required");
    expect(admin.connect).not.toHaveBeenCalled();
  });
});

describe("KafkaConnection changes that every broker has to apply", () => {
  const unknownTopic = () =>
    Object.assign(new Error("This server does not host this topic-partition"), { type: "UNKNOWN_TOPIC_OR_PARTITION" });

  /** A connection to three brokers; the last one shows the change at the third time it is asked. */
  async function connect(answer: (nodeId: string, shows: boolean, topics: string[]) => unknown) {
    const connection = await KafkaConnection.connect({ bootstrap: "127.0.0.1:1" });
    const asked: Record<string, number> = { "1": 0, "2": 0, "3": 0 };
    const topicsAsked = new Set<string>();
    const ask = async (nodeId: string, topics: string[] = []) => {
      asked[nodeId] += 1;
      for (const topic of topics) topicsAsked.add(topic);
      return answer(nodeId, nodeId !== "3" || asked[nodeId] >= 3, topics);
    };
    const admin = {
      connect: vi.fn(async () => undefined),
      disconnect: vi.fn(async () => undefined),
      deleteTopics: vi.fn(async ({ topics }: { topics: string[] }) => {
        if (topics[0] === "missing") throw unknownTopic();
      }),
      createAcls: vi.fn(async () => undefined),
      deleteAcls: vi.fn(async () => undefined),
    };
    const internals = connection as unknown as { kafka: unknown; messageCluster: unknown };
    internals.kafka = { admin: () => admin };
    internals.messageCluster = {
      refreshMetadata: async () => undefined,
      getNodeIds: () => Object.keys(asked),
      findBroker: async ({ nodeId }: { nodeId: string }) => ({
        metadata: (topics: string[]) => ask(nodeId, topics),
        describeAcls: () => ask(nodeId),
      }),
    };
    return { connection, admin, asked, topicsAsked };
  }

  const listsTopicUntilItShows = (_nodeId: string, shows: boolean) => {
    if (shows) throw unknownTopic();
    return {};
  };

  it("answers a topic deletion when no broker lists the topic", async () => {
    const { connection, asked, topicsAsked } = await connect(listsTopicUntilItShows);

    await expect(connection.deleteTopic("orders")).resolves.toEqual({ topic: "orders" });

    expect(asked).toEqual({ "1": 1, "2": 1, "3": 3 });
    expect([...topicsAsked]).toEqual(["orders"]);
    expect(vi.mocked(untilEveryBroker).mock.lastCall?.[2]).toEqual({ timeoutMs: 10_000 });
  });

  it("answers a batch when no broker lists the last topic it deleted", async () => {
    const { connection, asked, topicsAsked } = await connect(listsTopicUntilItShows);

    await expect(connection.deleteTopics(["orders", "payments", "missing"])).resolves.toMatchObject({
      deleted: ["orders", "payments"],
      failed: [{ topic: "missing" }],
    });

    expect(asked).toEqual({ "1": 1, "2": 1, "3": 3 });
    expect([...topicsAsked]).toEqual(["payments"]);
    // Half a second more for each of the two topics that are deleted.
    expect(vi.mocked(untilEveryBroker).mock.lastCall?.[2]).toEqual({ timeoutMs: 11_000 });
  });

  it("asks no broker when the batch deleted nothing", async () => {
    const { connection, asked } = await connect(listsTopicUntilItShows);

    await expect(connection.deleteTopics(["missing"])).resolves.toMatchObject({ deleted: [] });

    expect(asked).toEqual({ "1": 0, "2": 0, "3": 0 });
  });

  const acl = {
    resourceType: "TOPIC",
    resourceName: "orders",
    patternType: "LITERAL",
    principal: "User:ops",
    host: "*",
    operation: "READ",
    permissionType: "ALLOW",
  };

  it("answers the creation of an ACL when every broker shows the rule", async () => {
    const { connection, admin, asked } = await connect((_nodeId, shows) => ({ resources: shows ? [{}] : [] }));

    await connection.createAcl(acl);

    expect(admin.createAcls).toHaveBeenCalledOnce();
    expect(asked).toEqual({ "1": 1, "2": 1, "3": 3 });
  });

  it("answers the deletion of an ACL when no broker shows the rule", async () => {
    const { connection, admin, asked } = await connect((_nodeId, shows) => ({ resources: shows ? [] : [{}] }));

    await connection.deleteAcl(acl);

    expect(admin.deleteAcls).toHaveBeenCalledOnce();
    expect(asked).toEqual({ "1": 1, "2": 1, "3": 3 });
  });
});
