import { Link } from 'wouter';
import { Alert, Button, Card, Descriptions, Progress, Space, Table, Typography } from 'antd';

import { StatusPill, stackColumns, type SemanticTone } from './ui-primitives';

import {
  PREVIEW_TOOLTIP,
  isWait,
  pendingCounts,
  previewPanel,
  readinessSummary,
  refusalsText,
  type DrainPreview,
  type DrainPreviewPending,
  type PreviewReason,
  type PreviewFailure,
  type Readiness,
} from '@/lib/drain-preview';
import { publicSandboxIdFromAny } from '@/lib/sandbox-id';

const { Text, Title } = Typography;
const evidenceTableStyles = { body: { cell: { overflowWrap: 'anywhere' } } } as const;

// A sandbox the node names, linked to its page.
function SandboxRef({ id }: { id: string }) {
  const publicId = publicSandboxIdFromAny(id);
  return <Link href={`/dashboard/sandboxes/${publicId}`}><code>{publicId}</code></Link>;
}

// With `failure`, as the nodes list passes for a failed check, the badge
// also says why the check failed and what `:drain` would refuse.
export function ReadinessBadge({ result, failure }: { result?: Readiness; failure?: PreviewFailure | null }) {
  if (!result) return <Text type="secondary">Not checked</Text>;
  const [label, tone]: readonly [string, SemanticTone] = ({
    clean: ['CLEAN', 'positive'],
    not_clean: ['NOT CLEAN', 'negative'],
    unknown: ['UNKNOWN', 'warning'],
  } as const)[result.verdict];
  const summary = readinessSummary(result, failure);
  const refusals = refusalsText(failure?.refusals ?? result.refusals ?? []);
  return (
    <Space orientation="vertical" size={0}>
      <StatusPill tone={tone} dataTestId="drain-preview-verdict-tag">{label}</StatusPill>
      {summary ? <Text type={result.activityOnly ? undefined : 'secondary'}>{summary}</Text> : null}
      {failure ? (
        <Typography.Paragraph ellipsis={{ rows: 3 }} style={{ margin: 0 }} data-testid="drain-preview-failure">
          {failure.message}
        </Typography.Paragraph>
      ) : null}
      {refusals ? (
        <Text type="danger" data-testid="drain-preview-failure-refusals">{refusals}</Text>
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
  return <StatusPill tone={isWait(wait) ? 'warning' : 'neutral'}>{wait}</StatusPill>;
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
  const { readiness: result, errorBox } = previewPanel(preview, failure, failureReadiness, loading);
  const pending = result?.pending ?? [];
  const counts = pendingCounts(pending);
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
      {errorBox ? (
        <Alert
          type={errorBox.type}
          showIcon
          title={errorBox.title}
          description={
            <>
              <div>{errorBox.message}</div>
              {errorBox.refusals ? (
                <div data-testid="drain-preview-refusals">{errorBox.refusals}</div>
              ) : null}
            </>
          }
          style={{ marginBottom: 12 }}
        />
      ) : null}
      {result?.reasons.length ? (
        <div data-testid="drain-preview-reasons" style={{ marginBottom: 12 }}>
          <Title level={5}>Reasons</Title>
          <Table
            className="compact-table space-stacked-table"
            size="small"
            styles={evidenceTableStyles}
            dataSource={byPosition(result.reasons)}
            pagination={result.reasons.length > 20 ? { pageSize: 20 } : false}
            columns={stackColumns<PreviewReason & { key: number }>([
              { title: 'Reason', dataIndex: 'code', render: (code: string) => code.replaceAll('_', ' ') },
              { title: 'Sandbox', dataIndex: 'sandbox_id', render: (id?: string) => id ? <SandboxRef id={id} /> : null },
              { title: 'Source', dataIndex: 'source' },
              { title: 'Detail', dataIndex: 'detail' },
            ])}
          />
        </div>
      ) : null}
      {result?.blocked?.length ? (
        <Table
          className="compact-table"
          size="small"
          styles={evidenceTableStyles}
          dataSource={byPosition(result.blocked)}
          pagination={result.blocked.length > 20 ? { pageSize: 20 } : false}
          columns={[{ title: 'Reported blockers', dataIndex: 'reason' }]}
        />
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
      {preview || pending.length ? (
        <>
          <Descriptions size="small" column={{ xs: 1, sm: 2, md: 2, lg: 2, xl: 2, xxl: 2 }}>
            {preview ? (
              <Descriptions.Item label="Already evacuated">{Array.isArray(preview.evacuated) ? preview.evacuated.length : 0}</Descriptions.Item>
            ) : null}
            <Descriptions.Item label="Running">{pending.filter((p) => p.running).length}</Descriptions.Item>
            {preview?.warm_pool_evictions !== undefined ? (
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
            className="compact-table space-stacked-table"
            size="small"
            styles={evidenceTableStyles}
            dataSource={byPosition(pending)}
            pagination={pending.length > 20 ? { pageSize: 20 } : false}
            locale={{ emptyText: 'Nothing to do or wait for' }}
            columns={stackColumns<DrainPreviewPending & { key: number }>([
              { title: 'Sandbox', dataIndex: 'sandbox_id', render: (v: string) => <SandboxRef id={v} /> },
              { title: 'Wait', dataIndex: 'wait', render: (v: string) => waitTag(v) },
              { title: 'Running', dataIndex: 'running', render: (v: boolean) => (v ? 'yes' : 'no') },
              { title: 'Reason', dataIndex: 'reason', render: (v: string | undefined) => v ?? <Text type="secondary">—</Text> },
            ])}
          />
        </>
      ) : !result && !loading ? (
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
