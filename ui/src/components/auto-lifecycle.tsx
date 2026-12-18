import type { AutoLifecycleActivitySource, AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction, AutoLifecyclePolicy, AutoLifecycleStage, AutoLifecycleStatus, AutoLifecycleWakeSource } from '@/lib/types';
import { IconCircleMinus, IconPlus } from '@tabler/icons-react';
import { Button, Card, Form, Input, Select, Space, Typography } from 'antd';
import type { NamePath } from 'antd/es/form/interface';

const { Text } = Typography;

type ConditionName = AutoLifecycleConditionSetId;

interface StageFormValue {
  at?: string;
  action?: AutoLifecycleIdleAction;
}

export interface AutoLifecycleFormValue {
  wake_on?: AutoLifecycleWakeSource[];
  access_idle?: StageFormValue[];
  command_idle?: StageFormValue[];
  guest_activity?: StageFormValue[];
  max_guest_idle_extension?: string;
}

const CONDITION_ORDER: ConditionName[] = ['access_idle', 'command_idle', 'guest_activity'];

const CONDITION_LABELS: Record<ConditionName, string> = {
  access_idle: 'Access idle',
  command_idle: 'Command idle',
  guest_activity: 'Guest activity idle',
};

const CONDITION_HELP: Record<ConditionName, string> = {
  access_idle: 'Reset on guest-facing access such as exec, file reads and file writes.',
  command_idle: 'Reset only when a new command or process is started.',
  guest_activity: 'Armed and delayed by guest-originated activity hints through HostControl.',
};

const DURATION_PATTERN = /^(\d+(?:\.\d+)?)\s*([smhd])$/;

const NANOS_PER_UNIT: Record<string, bigint> = {
  s: BigInt(1_000_000_000),
  m: BigInt(60_000_000_000),
  h: BigInt(3_600_000_000_000),
  d: BigInt(86_400_000_000_000),
};
const NANOS_PER_SEC = BigInt(1_000_000_000);
const MAX_U64_SECONDS = BigInt('18446744073709551615');

function parsePositiveDurationNanos(value: string): { canonical: string; totalNanos: bigint } | null {
  const trimmed = value.trim();
  const match = trimmed.match(DURATION_PATTERN);
  if (!match) {
    return null;
  }
  const [, numStr, unit] = match;
  const unitNanos = NANOS_PER_UNIT[unit];
  if (!unitNanos) {
    return null;
  }
  const [wholeStr, fracStr] = numStr.split('.');
  const normWhole = wholeStr.replace(/^0+(?=\d)/, '');
  const normFrac = fracStr !== undefined ? fracStr.replace(/0+$/, '') : '';
  let totalNanos = BigInt(normWhole) * unitNanos;
  if (normFrac.length > 0) {
    const scale = BigInt(10) ** BigInt(normFrac.length);
    const fracNanos = BigInt(normFrac) * unitNanos;
    if (fracNanos % scale !== BigInt(0)) {
      return null;
    }
    totalNanos += fracNanos / scale;
  }
  if (totalNanos <= BigInt(0)) {
    return null;
  }
  if (totalNanos / NANOS_PER_SEC > MAX_U64_SECONDS) {
    return null;
  }
  const canonical = normFrac.length > 0 ? `${normWhole}.${normFrac}${unit}` : `${normWhole}${unit}`;
  return { canonical, totalNanos };
}

export function normalizePositiveDuration(value: string): string | null {
  return parsePositiveDurationNanos(value)?.canonical ?? null;
}

function normalizeStageDuration(value: string): string | null {
  const parsed = parsePositiveDurationNanos(value);
  if (!parsed || parsed.totalNanos % NANOS_PER_SEC !== BigInt(0)) {
    return null;
  }
  return parsed.canonical;
}

function withPrefix(prefix: NamePath | undefined, key: string): NamePath {
  const parts = Array.isArray(prefix) ? prefix : prefix ? [prefix] : [];
  return [...parts, key];
}

function normalizeWakeSources(values?: AutoLifecycleWakeSource[]): AutoLifecycleWakeSource[] {
  const unique = Array.from(new Set(values ?? []));
  return unique.sort((left, right) => {
    const rank = (value: AutoLifecycleWakeSource) => (value === 'access' ? 0 : 1);
    return rank(left) - rank(right);
  });
}

function stageCondition(
  conditionName: ConditionName,
  maxGuestIdleExtension?: string,
): AutoLifecycleConditionSet {
  switch (conditionName) {
    case 'access_idle':
      return { kind: 'inactivity', activity_source: 'access' as AutoLifecycleActivitySource };
    case 'command_idle':
      return { kind: 'inactivity', activity_source: 'command' as AutoLifecycleActivitySource };
    case 'guest_activity': {
      const canonical = maxGuestIdleExtension ? normalizePositiveDuration(maxGuestIdleExtension) : null;
      return canonical
        ? { kind: 'guest_activity', max_guest_idle_extension: canonical }
        : { kind: 'guest_activity' };
    }
  }
}

function stageActionRank(action: AutoLifecycleIdleAction): number {
  switch (action) {
    case 'none':
      return 0;
    case 'pause':
      return 1;
    case 'suspend':
      return 2;
    case 'stop':
      return 3;
    case 'delete':
      return 4;
  }
}

function parseDuration(value: string): number {
  const normalized = value.trim();
  const match = normalized.match(DURATION_PATTERN);
  if (!match) {
    return Number.NaN;
  }
  const amount = Number.parseFloat(match[1]);
  const unit = match[2];
  switch (unit) {
    case 's':
      return amount;
    case 'm':
      return amount * 60;
    case 'h':
      return amount * 60 * 60;
    case 'd':
      return amount * 60 * 60 * 24;
    default:
      return Number.NaN;
  }
}

function isValidStageDuration(value: string): boolean {
  return normalizeStageDuration(value) !== null;
}

function formatDuration(value: number): string {
  if (value > 0 && value % 86_400 === 0) return `${value / 86_400}d`;
  if (value > 0 && value % 3_600 === 0) return `${value / 3_600}h`;
  if (value > 0 && value % 60 === 0) return `${value / 60}m`;
  return `${value}s`;
}

export function disabledAutoLifecycle(): AutoLifecyclePolicy {
  return { wake: { on: [] }, condition_sets: {}, stages: [] };
}

export function policyToFormValue(policy?: AutoLifecyclePolicy | null): AutoLifecycleFormValue {
  const stages = policy?.stages ?? [];
  const forCondition = (conditionName: ConditionName): StageFormValue[] =>
    stages
      .filter((stage) => stage.condition_set === conditionName)
      .map((stage) => ({
        at: stage.at,
        action: stage.action,
      }));

  return {
    wake_on: normalizeWakeSources(policy?.wake?.on),
    access_idle: forCondition('access_idle'),
    command_idle: forCondition('command_idle'),
    guest_activity: forCondition('guest_activity'),
    max_guest_idle_extension:
      policy?.condition_sets?.guest_activity?.max_guest_idle_extension ?? undefined,
  };
}

export function formValueToPolicy(value?: AutoLifecycleFormValue | null): AutoLifecyclePolicy {
  const wakeOn = normalizeWakeSources(value?.wake_on);
  const conditionSets: Partial<Record<ConditionName, AutoLifecycleConditionSet>> = {};
  const stages: AutoLifecycleStage[] = [];

  for (const conditionName of CONDITION_ORDER) {
    const entries = (value?.[conditionName] ?? []).filter(
      (entry): entry is Required<StageFormValue> =>
        !!entry?.at && !!entry?.action && isValidStageDuration(entry.at),
    );
    if (entries.length === 0) {
      continue;
    }
    conditionSets[conditionName] = stageCondition(conditionName, value?.max_guest_idle_extension);
    for (const entry of entries) {
      stages.push({
        condition_set: conditionName,
        at: normalizeStageDuration(entry.at) ?? entry.at.trim(),
        action: entry.action,
      });
    }
  }

  stages.sort((left, right) => {
    const leftCondition = CONDITION_ORDER.indexOf(left.condition_set as ConditionName);
    const rightCondition = CONDITION_ORDER.indexOf(right.condition_set as ConditionName);
    return leftCondition - rightCondition
      || parseDuration(left.at) - parseDuration(right.at)
      || stageActionRank(left.action) - stageActionRank(right.action);
  });

  if (wakeOn.length === 0 && stages.length === 0) {
    return disabledAutoLifecycle();
  }

  return {
    wake: { on: wakeOn },
    condition_sets: conditionSets,
    stages,
  };
}

export function summarizeAutoLifecycle(policy?: AutoLifecyclePolicy | null): string {
  const normalized = policy ?? disabledAutoLifecycle();
  const wakeOn = normalizeWakeSources(normalized.wake?.on);
  const parts: string[] = [];

  if (wakeOn.length > 0) {
    parts.push(`wake:${wakeOn.join('+')}`);
  }

  for (const conditionName of CONDITION_ORDER) {
    const stages = (normalized.stages ?? [])
      .filter((stage) => stage.condition_set === conditionName)
      .map((stage) => `${stage.action}@${stage.at}`);
    if (stages.length > 0) {
      parts.push(`${conditionName}:${stages.join('->')}`);
    }
  }

  return parts.length > 0 ? parts.join(' | ') : 'off';
}

export function formatNextAutoEvent(status?: AutoLifecycleStatus | null): string {
  const seconds = status?.next_auto_event_at;
  if (!seconds) return '—';
  const now = Math.floor(Date.now() / 1000);
  const delta = seconds - now;
  if (delta === 0) return 'now';
  const formatted = formatDuration(Math.abs(delta));
  return delta > 0 ? `in ${formatted}` : `${formatted} ago`;
}

function StageList({ conditionName, disabled, prefix }: {
  conditionName: ConditionName;
  disabled?: boolean;
  prefix?: NamePath;
}) {
  return (
    <Card size="small" title={CONDITION_LABELS[conditionName]}>
      <Text type="secondary" style={{ display: 'block', marginBottom: 12 }}>
        {CONDITION_HELP[conditionName]}
      </Text>
      {conditionName === 'guest_activity' && (
        <Form.Item
          label="Max guest idle extension"
          name={withPrefix(prefix, 'max_guest_idle_extension')}
          dependencies={[withPrefix(prefix, 'guest_activity')]}
          tooltip="Required when guest activity stages are configured. Caps how long guest hints can delay idle actions."
          rules={[
            ({ getFieldValue }) => ({
              validator: async (_, current) => {
                const stages = getFieldValue(withPrefix(prefix, 'guest_activity'));
                const hasStages = Array.isArray(stages) && stages.length > 0;
                if (!hasStages) {
                  return;
                }
                const trimmed = typeof current === 'string' ? current.trim() : '';
                if (!trimmed) {
                  throw new Error('Max guest idle extension is required when guest activity stages are configured');
                }
                if (!normalizePositiveDuration(trimmed)) {
                  throw new Error('Use positive durations like 0.5s, 30s, 1.5m, 2h, 1d');
                }
              },
            }),
          ]}
        >
          <Input placeholder="30m" style={{ width: 160 }} disabled={disabled} />
        </Form.Item>
      )}
      <Form.List name={withPrefix(prefix, conditionName)}>
        {(fields, { add, remove }) => (
          <Space orientation="vertical" size={8} style={{ width: '100%' }}>
            {fields.map((field) => (
              <Space key={field.key} align="baseline" wrap>
                <Form.Item
                  label={field.name === 0 ? 'After' : undefined}
                  name={[field.name, 'at']}
                  rules={[
                    { required: true, message: 'Delay required' },
                    {
                      validator: async (_, current) => {
                        if (!current || isValidStageDuration(current)) {
                          return;
                        }
                        throw new Error('Use positive whole-second durations like 30s, 1.5m, 2h, 1d');
                      },
                    },
                  ]}
                >
                  <Input placeholder="5m" style={{ width: 112 }} disabled={disabled} />
                </Form.Item>
                <Form.Item
                  label={field.name === 0 ? 'Action' : undefined}
                  name={[field.name, 'action']}
                  initialValue="pause"
                  rules={[{ required: true, message: 'Action required' }]}
                >
                    <Select style={{ width: 132 }} disabled={disabled}>
                      <Select.Option value="pause">Pause</Select.Option>
                      <Select.Option value="suspend">Suspend</Select.Option>
                      <Select.Option value="stop">Stop</Select.Option>
                      <Select.Option value="delete">Delete</Select.Option>
                    </Select>
                </Form.Item>
                <Button
                  type="text"
                  danger
                  icon={<IconCircleMinus size={14} stroke={1.75} />}
                  onClick={() => remove(field.name)}
                  disabled={disabled}
                />
              </Space>
            ))}
            <Button
              type="dashed"
              block
              icon={<IconPlus size={14} stroke={1.75} />}
              onClick={() => add({ at: '5m', action: 'pause' })}
              disabled={disabled}
            >
              Add Stage
            </Button>
          </Space>
        )}
      </Form.List>
    </Card>
  );
}

export function AutoLifecycleEditor({ prefix, disabled }: { prefix?: NamePath; disabled?: boolean }) {
  return (
    <Space orientation="vertical" size={12} style={{ width: '100%' }}>
      <Form.Item
        label="Wake on"
        name={withPrefix(prefix, 'wake_on')}
        tooltip="Which external access should revive a dormant sandbox."
      >
        <Select
          mode="multiple"
          allowClear
          placeholder="Select wake sources"
          disabled={disabled}
          options={[
            { value: 'access', label: 'Access' },
            { value: 'command', label: 'Command' },
          ]}
        />
      </Form.Item>
      <StageList conditionName="access_idle" prefix={prefix} disabled={disabled} />
      <StageList conditionName="command_idle" prefix={prefix} disabled={disabled} />
      <StageList conditionName="guest_activity" prefix={prefix} disabled={disabled} />
      <Text type="secondary">
        Stage delays are cumulative from the last activity or idle epoch. Use values like
        {' '}
        <code>5m</code>
        , <code>15m</code>, and <code>2h</code>.
      </Text>
    </Space>
  );
}
