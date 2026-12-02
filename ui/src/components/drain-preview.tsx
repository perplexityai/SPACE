'use client';

import Link from 'next/link';
import { Alert, Button, Card, Descriptions, Progress, Space, Table, Tag, Typography } from 'antd';

import {
  PREVIEW_TOOLTIP,
  failureLabel,
  isWait,
  pendingCounts,
  previewReadiness,
  readinessSummary,
  refusalsText,
  type DrainPreview,
  type PreviewFailure,
  type Readiness,
} from '@/lib/drain-preview';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';

const { Text, Title } = Typography;

// A sandbox the node names, linked to its page.
function SandboxRef({ id }: { id: string }) {
  const publicId = publicSandboxIdFromAny(id);
  return <Link href={`/dashboard/sandboxes/${publicId}`}><code>{publicId}</code></Link>;
}

// With `failure`, as the nodes list passes for a failed check, the badge
// also says why the check failed and what `:drain` would refuse.
export function ReadinessBadge({ result, failure }: { result?: Readiness; failure?: PreviewFailure | null }) {
  if (!result) return <Text type="secondary">Not checked</Text>;
  const [label, color] = {
    clean: ['CLEAN', 'green'],
    not_clean: ['NOT CLEAN', 'red'],
    unknown: ['UNKNOWN', 'gold'],
  }[result.verdict];
  const summary = readinessSummary(result);
  return (
    <Space orientation="vertical" size={0}>
      <Tag color={color} data-testid="drain-preview-verdict-tag">{label}</Tag>
      {summary ? <Text type="secondary">{summary}</Text> : null}
      {failure ? <Text type="secondary" data-testid="drain-preview-failure">{failure.message}</Text> : null}
      {failure && refusalsText(failure.refusals) ? (
        <Text type="secondary" data-testid="drain-preview-failure-refusals">{refusalsText(failure.refusals)}</Text>
      ) : null}
      {result.checkedAt ? (
        <Text type="secondary">
          Checked <time dateTime={result.checkedAt} title={result.checkedAt}>
            {new Date(result.checkedAt).toLocaleTimeString()}
          </time>
        </Text>
      ) : null}
    </Space>
  );
}

// Rows keyed by their position: the node may report the same item twice,
// such as two uploads of one sandbox.
function byPosition<T extends object>(rows: T[]): (T & { key: number })[] {
  return rows.map((row, key) => ({ ...row, key }));
}

// What a pending sandbox waits on, colored by whether a drain moves it.
function waitTag(wait: string) {
  return <Tag color={isWait(wait) ? 'gold' : undefined}>{wait}</Tag>;
}

// The node page's panel: the last preview's verdict, every blocker, and what
// a drain would do or wait for.
export function DrainPreviewPanel({
  preview,
  failure,
  loading,
  failureReadiness,
}: {
  preview: DrainPreview | null;
  failure: PreviewFailure | null;
  loading: boolean;
  failureReadiness: Readiness | null;
}) {
  const pending = Array.isArray(preview?.pending) ? preview.pending : [];
  const counts = pendingCounts(pending);
  const result = loading ? null : preview ? previewReadiness(preview) : failureReadiness;
  return (
    <Card
      size="small"
      title="V2 drain readiness"
      id="drain-preview"
      loading={loading}
    >
      <Alert
        type="info"
        showIcon
        title={PREVIEW_TOOLTIP}
        style={{ marginBottom: 12 }}
      />
      {result ? (
        <div data-testid="drain-preview-verdict" style={{ marginBottom: 12 }}><ReadinessBadge result={result} /></div>
      ) : null}
      {failure ? (
        <Alert
          type={failure.kind === 'error' ? 'error' : 'warning'}
          showIcon
          title={`Could not check this node (${failureLabel(failure.kind)})`}
          description={
            <>
              <div>{failure.message}</div>
              {refusalsText(failure.refusals) ? (
                <div data-testid="drain-preview-refusals">{refusalsText(failure.refusals)}</div>
              ) : null}
            </>
          }
          style={{ marginBottom: 12 }}
        />
      ) : null}
      {result?.reasons.length ? (
        <>
          <Title level={5}>Reasons</Title>
          <Table
            size="small"
            dataSource={byPosition(result.reasons)}
            pagination={result.reasons.length > 20 ? { pageSize: 20 } : false}
            columns={[
              { title: 'Reason', dataIndex: 'code', render: (code: string) => code.replaceAll('_', ' ') },
              { title: 'Sandbox', dataIndex: 'sandbox_id', render: (id?: string) => id ? <SandboxRef id={id} /> : null },
              { title: 'Source', dataIndex: 'source' },
              { title: 'Detail', dataIndex: 'detail' },
            ]}
          />
        </>
      ) : null}
      {result?.orphanInventoryCoverage ? (
        <Descriptions size="small" column={1} title="Orphan inventory coverage">
          <Descriptions.Item label="Gateway run directories">
            {result.orphanInventoryCoverage.gateway_run_dirs === 'enumerated' ? 'Enumerated' : 'Confirmed absent'}
          </Descriptions.Item>
          <Descriptions.Item label="Forward chain (root network namespace only)">
            {result.orphanInventoryCoverage.root_forward_chain === 'enumerated' ? 'Enumerated' : 'Confirmed absent'}
          </Descriptions.Item>
        </Descriptions>
      ) : null}
      {preview ? (
        <>
          <Descriptions size="small" column={2}>
            <Descriptions.Item label="Already evacuated">{Array.isArray(preview.evacuated) ? preview.evacuated.length : 0}</Descriptions.Item>
            <Descriptions.Item label="Running">{pending.filter((p) => p.running).length}</Descriptions.Item>
            {preview.warm_pool_evictions !== undefined ? (
              <Descriptions.Item label="Unclaimed warm-pool VMs" span="filled">
                {preview.warm_pool_evictions}; evicted after cordon
              </Descriptions.Item>
            ) : null}
            <Descriptions.Item label="Pending, by wait" span="filled">
              {counts.length ? (
                <Space size={4} wrap>
                  {counts.map(([wait, n]) => <span key={wait}>{waitTag(wait)} {n}</span>)}
                </Space>
              ) : <Text type="secondary">nothing</Text>}
            </Descriptions.Item>
          </Descriptions>

          <Title level={5} style={{ marginTop: 12 }}>Planned evacuation and waits ({pending.length})</Title>
          <Table
            size="small"
            dataSource={byPosition(pending)}
            pagination={pending.length > 20 ? { pageSize: 20 } : false}
            locale={{ emptyText: 'Nothing to do or wait for' }}
            columns={[
              { title: 'Sandbox', dataIndex: 'sandbox_id', width: 340, render: (v: string) => <SandboxRef id={v} /> },
              { title: 'Wait', dataIndex: 'wait', width: 120, render: (v: string) => waitTag(v) },
              { title: 'Running', dataIndex: 'running', width: 90, render: (v: boolean) => (v ? 'yes' : 'no') },
              { title: 'Reason', dataIndex: 'reason', render: (v: string | undefined) => v ?? <Text type="secondary">—</Text> },
            ]}
          />
        </>
      ) : !failure && !loading ? (
        <Text type="secondary">Not checked.</Text>
      ) : null}
    </Card>
  );
}

export function DrainPreviewAll({
  total,
  checked,
  running,
  onCancel,
}: {
  total: number;
  checked: number;
  running: boolean;
  onCancel: () => void;
}) {
  return (
    <Space style={{ marginBottom: 16 }} wrap>
      <Progress
        percent={total ? Math.round((checked / total) * 100) : 100}
        size="small"
        status={running ? 'active' : 'normal'}
        style={{ width: 180 }}
      />
      <Text data-testid="drain-preview-progress" aria-live="polite">{checked} of {total} workers checked</Text>
      {running ? <Button size="small" onClick={onCancel}>Stop</Button> : null}
    </Space>
  );
}
