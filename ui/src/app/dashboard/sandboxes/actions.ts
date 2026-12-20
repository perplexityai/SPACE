import { bringUpAction } from '../../../lib/sandbox-lifecycle.ts';
import type { Sandbox } from '../../../lib/types.ts';

type Routine = NonNullable<ReturnType<typeof bringUpAction>> | { action: 'pause'; label: 'Pause' };
export type DestructiveAction = 'stop' | 'kill' | 'delete';
export type SandboxAction = Routine['action'] | 'wake' | 'suspend' | DestructiveAction;

interface Eligibility {
  routine: Routine | null;
  wake: boolean;
  suspend: boolean;
  stop: boolean;
  kill: boolean;
  delete: boolean;
}

const none: Eligibility = { routine: null, wake: false, suspend: false, stop: false, kill: false, delete: false };
// New filter states must not implicitly authorize a destructive action.
const deleteOnlyStates = new Set([
  'starting', 'pausing', 'resuming', 'suspending', 'restoring', 'stopping',
  'checkpointing', 'quarantined', 'failed', 'cleanup_required', 'cleanup_failed',
]);

export function sandboxActions({ status, resource_type }: Pick<Sandbox, 'status' | 'resource_type'>): Eligibility {
  if (status === 'deleted' || status === 'deleting') return none;
  // Node-only resources have their own delete path, independent of managed lifecycle.
  if (resource_type === 'pool_slot' || resource_type === 'observed_local') return { ...none, delete: true };
  if (resource_type !== 'sandbox') return none;
  if (status === 'started' || status === 'running') {
    return {
      routine: { action: 'pause', label: 'Pause' },
      wake: false, suspend: true, stop: true, kill: true, delete: true,
    };
  }
  const routine = bringUpAction(status);
  if (routine) return { ...none, routine, wake: true, delete: true };
  if (status === 'creating') return { ...none, kill: true, delete: true };
  return status && deleteOnlyStates.has(status) ? { ...none, delete: true } : none;
}

type ActionTarget = Pick<Sandbox, 'id' | 'resource_type' | 'org_id' | 'active_node_id' | 'active_node' | 'pool_template'>;

// Close stale confirmations if polling changes the target or eligibility.
export function actionTargetKey(sandbox: Sandbox) {
  return JSON.stringify([
    sandbox.id, sandbox.resource_type, sandbox.org_id, sandbox.active_node_id || sandbox.active_node?.id,
    sandbox.pool_template, sandbox.status,
  ]);
}

export function actionConfirmation(sandbox: ActionTarget, action: DestructiveAction) {
  const { id, resource_type, pool_template, org_id, active_node_id, active_node } = sandbox;
  const scope = [
    org_id && `Organization: ${org_id}`,
    (active_node_id || active_node) && `Node: ${active_node_id || active_node?.id}`,
  ].filter(Boolean).join(' · ');
  if (action === 'stop') return {
    title: `Stop sandbox ${id}?`, scope,
    description: 'Stopping interrupts current execution without saving VM memory. Start boots the sandbox again, but does not resume running processes.',
  };
  if (action === 'kill') return {
    title: `Kill sandbox ${id}?`, scope,
    description: 'Kill terminates the sandbox without a graceful shutdown. Unsaved work and pending writes may be lost. This does not delete the sandbox.',
  };
  if (resource_type === 'pool_slot') return {
    title: `Delete this ${pool_template || 'template'} pool slot ${id}?`, scope,
    description: 'The pool controller may recreate it to maintain the configured target size.',
  };
  if (resource_type === 'observed_local') return {
    title: `Delete observed local sandbox ${id}?`, scope,
    description: 'This deletes node-local runtime state that is not tracked by a control-plane sandbox row.',
  };
  return {
    title: `Delete sandbox ${id}?`, scope,
    description: 'This permanently removes the sandbox. You cannot start it again.',
  };
}
