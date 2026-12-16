import type { NodeRuntimeInstallation, NodeView } from './types';

// Node state the admin node reads carry only on releases that report it, and
// some only on one substrate: Direct has no cordon. An absent field renders as
// nothing, never as "no" or "false".

// One line per installation: "fc 1.15.1 · linux/x86_64".
export function runtimeInstallationLines(installations: NodeRuntimeInstallation[] | undefined): string[] | null {
  if (installations === undefined) return null;
  return installations.map((installation) => {
    const guests = installation.guests.length ? ` · ${installation.guests.join(', ')}` : '';
    return `${installation.runtime} ${installation.runtime_version}${guests}`;
  });
}

// "yes" or "no" where the API said, null where it did not.
export function cordonedText(cordoned: boolean | undefined): string | null {
  if (cordoned === undefined) return null;
  return cordoned ? 'yes' : 'no';
}

type RoleFacts = Pick<NodeView, 'role' | 'managed_by' | 'node_group_id' | 'runtime_installations'>;

// Compare peers: a builder without a group says nothing about worker groups.
export function differingNodeFacts(nodes: readonly RoleFacts[]) {
  const differs = (fact: (node: RoleFacts) => string | undefined) => {
    const first = new Map<RoleFacts['role'], string | undefined>();
    for (const node of nodes) {
      const value = fact(node);
      if (!first.has(node.role)) first.set(node.role, value);
      else if (first.get(node.role) !== value) return true;
    }
    return false;
  };
  return {
    substrate: differs((node) => node.managed_by),
    group: differs((node) => node.node_group_id),
    // Compare versions and guests, not order or observation time. A missing
    // report is different from a known empty inventory.
    runtimes: differs(({ runtime_installations }) => JSON.stringify(
      runtime_installations?.map(({ runtime, runtime_version, guests }) =>
        [runtime, runtime_version, [...guests].sort()]).sort(),
    )),
  };
}
