import type { CustomResourceRef, KubeObject } from "./kube-reader";

/** The cluster serves a custom resource type in none of the versions the extension reads. */
export class UnsupportedVersionError extends Error {
  constructor(ref: CustomResourceRef, served: string[]) {
    super(
      `This cluster serves the ${ref.kind} resources of ${ref.group} in ${served.join(", ") || "no version"}. ` +
        `The extension reads ${ref.versions.join(" or ")}.`,
    );
    this.name = "UnsupportedVersionError";
  }
}

/** The first of the versions of `ref` that the cluster serves, from the definition of the type. Pure. */
export function servedVersion(ref: CustomResourceRef, definition: KubeObject): string {
  const served: string[] = (definition.spec?.versions ?? [])
    .filter((version: { served: boolean }) => version.served)
    .map((version: { name: string }) => version.name);
  const version = ref.versions.find((candidate) => served.includes(candidate));

  if (!version) throw new UnsupportedVersionError(ref, served);

  return version;
}
