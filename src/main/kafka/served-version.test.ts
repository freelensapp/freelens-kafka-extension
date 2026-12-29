import { describe, expect, it } from "vitest";
import { servedVersion, UnsupportedVersionError } from "./served-version";

import type { CustomResourceRef, KubeObject } from "./kube-reader";

const strimziKafka: CustomResourceRef = {
  group: "kafka.strimzi.io",
  versions: ["v1", "v1beta2"],
  plural: "kafkas",
  kind: "Kafka",
};

/** A definition with these versions, each served or not. */
function definition(versions: Record<string, boolean>): KubeObject {
  return { spec: { versions: Object.entries(versions).map(([name, served]) => ({ name, served })) } };
}

describe("servedVersion", () => {
  it.each<{ serves: string; versions: Record<string, boolean>; expected: string }>([
    { serves: "v1 alone, as Strimzi 1.x", versions: { v1: true }, expected: "v1" },
    { serves: "v1beta2 alone, as Strimzi up to 0.48", versions: { v1beta2: true }, expected: "v1beta2" },
    { serves: "both, as Strimzi 0.49 to 0.51", versions: { v1beta2: true, v1: true }, expected: "v1" },
    { serves: "v1beta2, with v1 defined but not served", versions: { v1: false, v1beta2: true }, expected: "v1beta2" },
  ])("reads $expected when the cluster serves $serves", ({ versions, expected }) => {
    expect(servedVersion(strimziKafka, definition(versions))).toBe(expected);
  });

  it.each<{ versions: Record<string, boolean>; served: string }>([
    { versions: { v1: false, v2: true, v3: true }, served: "v2, v3" },
    { versions: { v1: false }, served: "no version" },
  ])("names what the cluster serves, $served, when it can read none of it", ({ versions, served }) => {
    const read = () => servedVersion(strimziKafka, definition(versions));

    expect(read).toThrow(UnsupportedVersionError);
    expect(read).toThrow(
      `This cluster serves the Kafka resources of kafka.strimzi.io in ${served}. The extension reads v1 or v1beta2.`,
    );
  });
});
