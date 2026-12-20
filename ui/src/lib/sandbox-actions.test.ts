import assert from 'node:assert/strict';
import { test } from 'node:test';
import { actionConfirmation, sandboxActions } from './sandbox-actions.ts';

const managed = (status: string | null) => sandboxActions({ status, resource_type: 'sandbox' });

test('both live status spellings allow the same routine and secondary actions', () => {
  for (const status of ['running', 'started']) {
    assert.deepEqual(managed(status), {
      routine: { action: 'pause', label: 'Pause' },
      wake: false, suspend: true, stop: true, kill: true, delete: true,
    });
  }
});

test('bring-up preserves the exact path as well as the wake alternative', () => {
  for (const [state, action] of Object.entries({ created: 'start', stopped: 'start', paused: 'resume', suspended: 'restore' })) {
    const eligible = managed(state);
    assert.equal(eligible.routine?.action, action);
    assert.equal(eligible.wake, true);
    assert.equal(eligible.stop || eligible.kill || eligible.suspend, false);
  }
});

test('unknown states and tombstones grant no managed actions', () => {
  for (const status of [null, '', 'unspecified', 'new_state', '__proto__', 'constructor', 'deleting', 'deleted']) {
    assert.equal(Object.values(managed(status)).some(Boolean), false);
  }
});

test('creation allows kill; failure and node-only resources are delete-only', () => {
  const deleteOnly = { routine: null, wake: false, stop: false, kill: false, suspend: false, delete: true };
  assert.deepEqual(managed('creating'), { ...deleteOnly, kill: true });
  assert.deepEqual(managed('failed'), deleteOnly);
  for (const resource_type of ['pool_slot', 'observed_local'] as const) {
    assert.deepEqual(sandboxActions({ resource_type, status: 'running' }), deleteOnly);
  }
});

test('confirmations identify the target, scope and distinct consequences', () => {
  const target = {
    id: 'sandbox-1', resource_type: 'sandbox', org_id: 'org-1', active_node_id: 'worker-1',
    active_node: null, pool_template: null,
  } as const;
  const stop = actionConfirmation(target, 'stop');
  assert.match(stop.title, /sandbox-1/);
  assert.match(stop.scope, /org-1.*worker-1/);
  assert.match(stop.description, /without saving VM memory/);
  assert.match(actionConfirmation(target, 'kill').description, /without a graceful shutdown/);
  assert.match(actionConfirmation({ ...target, resource_type: 'pool_slot' }, 'delete').description, /recreate/);
  assert.match(actionConfirmation({ ...target, resource_type: 'observed_local' }, 'delete').description, /node-local/);
});
