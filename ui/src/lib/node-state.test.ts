import assert from 'node:assert/strict';
import { test } from 'node:test';
import { cordonedText, differingNodeFacts, runtimeInstallationLines } from './node-state.ts';

test('only differing role facts need to be repeated in a mixed fleet', () => {
  const fc = { runtime: 'fc', runtime_version: '1', guests: ['linux/x86_64', 'linux/aarch64'], observed_at: '2026-01-01T00:00:00Z' };
  const other = { ...fc, runtime: 'other' };
  const row = { role: 'worker' as const, managed_by: 'k8s', node_group_id: 'a', runtime_installations: [fc, other] };
  const builder = { role: 'builder' as const, managed_by: 'space', runtime_installations: [other] };
  const same = { substrate: false, group: false, runtimes: false };
  assert.deepEqual(differingNodeFacts([]), same);
  assert.deepEqual(differingNodeFacts([row, builder, row]), same);
  assert.deepEqual(differingNodeFacts([row, builder, { ...row, node_group_id: 'b' }]), { ...same, group: true });
  assert.deepEqual(differingNodeFacts([row, { ...row, runtime_installations: [
    other, { ...fc, guests: [...fc.guests].reverse(), observed_at: '2026-01-02T00:00:00Z' },
  ] }]), same);
  assert.deepEqual(differingNodeFacts([row, { ...row, managed_by: 'space' }]), { ...same, substrate: true });
  assert.deepEqual(differingNodeFacts([row, { ...row, node_group_id: undefined }]), { ...same, group: true });
  assert.deepEqual(differingNodeFacts([row, { ...row, runtime_installations: [{ ...fc, runtime_version: '2' }, other] }]), { ...same, runtimes: true });
  assert.deepEqual(differingNodeFacts([builder, row, { ...builder, runtime_installations: [] }]), { ...same, runtimes: true });
  assert.deepEqual(differingNodeFacts([builder, row, { ...builder, managed_by: 'k8s' }]), { ...same, substrate: true });
  assert.deepEqual(differingNodeFacts([{ ...row, runtime_installations: [] }, { ...row, runtime_installations: undefined }]), { ...same, runtimes: true });
});

test('cordon reads as yes or no where reported, and as nothing where not (Direct, older releases)', () => {
  assert.equal(cordonedText(true), 'yes');
  assert.equal(cordonedText(false), 'no');
  assert.equal(cordonedText(undefined), null);
});

test('runtime installations list each runtime, version and guest; an empty report differs from none sent', () => {
  assert.deepEqual(
    runtimeInstallationLines([
      { runtime: 'fc', runtime_version: '1.15.1', guests: ['linux/x86_64', 'linux/aarch64'], observed_at: '2026-11-03T00:00:00Z' },
      { runtime: 'other', runtime_version: '2', guests: [], observed_at: '2026-11-03T00:00:00Z' },
    ]),
    ['fc 1.15.1 · linux/x86_64, linux/aarch64', 'other 2'],
  );
  assert.deepEqual(runtimeInstallationLines([]), []);
  assert.equal(runtimeInstallationLines(undefined), null);
});
