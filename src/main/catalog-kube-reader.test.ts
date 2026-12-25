import { beforeEach, describe, expect, it, vi } from "vitest";

const queryCluster = vi.hoisted(() => vi.fn());

vi.mock("@freelensapp/extensions", () => ({ Main: { K8s: { queryCluster } } }));

import { createCatalogKubeReader } from "./catalog-kube-reader";
import { UnsupportedVersionError } from "./kafka/served-version";

import type { CustomResourceRef, KubeObject } from "./kafka/kube-reader";

const strimziKafka: CustomResourceRef = {
  group: "kafka.strimzi.io",
  versions: ["v1", "v1beta2"],
  plural: "kafkas",
  kind: "Kafka",
};
const kafka: KubeObject = { metadata: { name: "my-cluster", namespace: "kafka" } };

/** A cluster with one more definition and, when given, the one of the Strimzi Kafkas; it fails as Freelens does. */
function cluster(strimziVersions?: string[]): void {
  const definitions: KubeObject[] = [
    { metadata: { name: "certificates.cert-manager.io" }, spec: { versions: [{ name: "v1", served: true }] } },
  ];
  if (strimziVersions) {
    definitions.push({
      metadata: { name: "kafkas.kafka.strimzi.io" },
      spec: { versions: strimziVersions.map((name) => ({ name, served: true })) },
    });
  }
  queryCluster.mockImplementation(async (_clusterId: string, query: { apiVersion: string; kind: string }) => {
    if (query.kind === "CustomResourceDefinition") return definitions;
    if (strimziVersions?.some((version) => query.apiVersion === `kafka.strimzi.io/${version}`)) return [kafka];
    throw new Error("Unknown error");
  });
}

const askedFor = () => queryCluster.mock.calls.map(([, query]) => query.apiVersion);

describe("listCustomResources of the catalog reader", () => {
  const reader = createCatalogKubeReader("cluster-a");

  beforeEach(() => {
    queryCluster.mockReset();
  });

  it.each([
    { served: ["v1"], read: "v1" },
    { served: ["v1beta2"], read: "v1beta2" },
    { served: ["v1beta2", "v1"], read: "v1" },
  ])("lists at $read when the cluster serves $served", async ({ served, read }) => {
    cluster(served);

    await expect(reader.listCustomResources(strimziKafka, "kafka")).resolves.toEqual([kafka]);
    expect(askedFor()).toEqual(["apiextensions.k8s.io/v1", `kafka.strimzi.io/${read}`]);
    expect(queryCluster).toHaveBeenLastCalledWith("cluster-a", {
      apiVersion: `kafka.strimzi.io/${read}`,
      kind: "Kafka",
      namespace: "kafka",
    });
  });

  it("is empty on a cluster without the type", async () => {
    cluster();

    await expect(reader.listCustomResources(strimziKafka)).resolves.toEqual([]);
    expect(askedFor()).toEqual(["apiextensions.k8s.io/v1"]);
  });

  it("says so when the cluster serves no version it reads", async () => {
    cluster(["v2"]);

    await expect(reader.listCustomResources(strimziKafka)).rejects.toBeInstanceOf(UnsupportedVersionError);
    expect(askedFor()).toEqual(["apiextensions.k8s.io/v1"]);
  });
});
