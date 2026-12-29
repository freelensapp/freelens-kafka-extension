import { setTimeout as delay } from "node:timers/promises";

import type { KafkaReadBroker } from "./message-fetch";

/** The part of the read cluster the wait needs. */
export interface BrokersCluster {
  refreshMetadata(): Promise<void>;
  getNodeIds(): string[];
  findBroker(request: { nodeId: string }): Promise<KafkaReadBroker>;
}

/**
 * Kafka answers a deletion of topics or a change of the ACLs once it is recorded, and each broker applies it a moment
 * later: until then that broker lists what it listed before. Wait until all of them have applied it, so that the list
 * read next is right whichever broker answers.
 *
 * The change is made whatever happens here: a broker that cannot be asked is not waited for, and none is after `timeoutMs`.
 */
export async function untilEveryBroker(
  openCluster: () => Promise<BrokersCluster>,
  applied: (broker: KafkaReadBroker) => Promise<boolean>,
  { timeoutMs, pollMs = 100 }: { timeoutMs: number; pollMs?: number },
): Promise<void> {
  const over = new AbortController();
  const everyBroker = async () => {
    const cluster = await openCluster();
    await cluster.refreshMetadata();
    await Promise.allSettled(
      cluster.getNodeIds().map(async (nodeId) => {
        const broker = await cluster.findBroker({ nodeId });
        while (!over.signal.aborted && !(await applied(broker))) await delay(pollMs);
      }),
    );
  };
  await Promise.race([everyBroker(), delay(timeoutMs, undefined, { signal: over.signal })]).catch(() => undefined);
  over.abort();
}

/** The topic is gone from the list of the broker. */
export async function topicGone(broker: KafkaReadBroker, topic: string): Promise<boolean> {
  try {
    await broker.metadata([topic]);
    return false;
  } catch (error) {
    // Listed still, with a partition that has no leader; any other error is a topic that is gone, or a broker that cannot tell.
    return (error as { type?: string }).type !== "LEADER_NOT_AVAILABLE";
  }
}
