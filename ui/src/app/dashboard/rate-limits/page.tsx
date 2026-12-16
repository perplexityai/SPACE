import { useEffect, useRef, useState } from 'react';
import { Alert, App, Button, Descriptions, Input, Space, Typography } from 'antd';
import { ReloadOutlined } from '@ant-design/icons';

import { ApiError, adminApi } from '@/lib/api';
import { rateLimitsProblem, requestGenerations } from '@/lib/rate-limits';

const { Title, Text, Paragraph } = Typography;

// `GET|PUT /admin/api/v1/rate-limits` (routes/admin/rate_limits.rs): the
// request-rate limits the API pods read from their ConfigMap at startup.
interface StoredLimits {
  limits: string | null;
  version: string | null;
  updated_by: string | null;
  updated_at: string | null;
  default_rps: number;
}

export default function RateLimitsPage() {
  const { modal, message } = App.useApp();
  const [stored, setStored] = useState<StoredLimits | null>(null);
  const [draft, setDraft] = useState('');
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const generations = useRef(requestGenerations());

  const load = () => {
    const isCurrent = generations.current.start();
    setLoading(true);
    adminApi
      .get<StoredLimits>('/v1/rate-limits')
      .then((body) => {
        if (!isCurrent()) return;
        setStored(body);
        setDraft(body.limits ?? '{}');
        setError(null);
      })
      .catch((err: unknown) => {
        if (!isCurrent()) return;
        setError(err instanceof Error ? err.message : 'Failed to load rate limits');
      })
      .finally(() => {
        if (isCurrent()) setLoading(false);
      });
  };

  useEffect(load, []);

  const problem = rateLimitsProblem(draft);
  const busy = loading || saving;

  // Saving the stored document unchanged is allowed: after a failed
  // rotation, Reload and Save retries it.
  const save = () => {
    modal.confirm({
      title: 'Save rate limits',
      content: 'This will rotate the API pods. Continue?',
      okText: 'Save and rotate',
      onOk: async () => {
        // A load still in flight must not overwrite what this save returns.
        generations.current.supersede();
        setLoading(false);
        setSaving(true);
        try {
          const body = await adminApi.put<StoredLimits>('/v1/rate-limits', {
            limits: draft,
            version: stored?.version ?? null,
          });
          setStored(body);
          setDraft(body.limits ?? '{}');
          setError(null);
          message.success('Saved; rotating the API pods');
        } catch (err: unknown) {
          if (err instanceof ApiError && err.status === 409) {
            setError('Someone else saved the limits since you loaded them. Reload, then reapply your change.');
          } else {
            setError(err instanceof Error ? err.message : 'Failed to save rate limits');
          }
        } finally {
          setSaving(false);
        }
      },
    });
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Space style={{ justifyContent: 'space-between', width: '100%' }}>
        <Title level={3} style={{ margin: 0 }}>Rate limits</Title>
        <Button icon={<ReloadOutlined />} onClick={load} loading={loading} disabled={saving}>Reload</Button>
      </Space>
      <Paragraph type="secondary" style={{ margin: 0 }}>
        Cluster-wide requests per second for each public route, as a JSON object from route key
        (for example <Text code>POST /v1/sandboxes</Text>) to its limit, plus an optional{' '}
        <Text code>default</Text> for every other route. Without one, a route gets{' '}
        {stored?.default_rps ?? 1000}. The API pods read these at startup, so saving rotates them.
      </Paragraph>
      {error && <Alert type="error" showIcon message={error} />}
      {stored && (
        <Descriptions size="small" column={2}>
          <Descriptions.Item label="Last saved by">{stored.updated_by ?? 'never saved here'}</Descriptions.Item>
          <Descriptions.Item label="Saved at">{stored.updated_at ?? '-'}</Descriptions.Item>
        </Descriptions>
      )}
      <Input.TextArea
        value={draft}
        onChange={(event) => setDraft(event.target.value)}
        autoSize={{ minRows: 8, maxRows: 24 }}
        spellCheck={false}
        style={{ fontFamily: 'monospace' }}
        disabled={stored === null || busy}
        status={problem ? 'error' : undefined}
        aria-label="Rate limits JSON"
      />
      {problem && <Text type="danger">{problem}</Text>}
      <Button type="primary" onClick={save} loading={saving} disabled={stored === null || busy || problem !== null}>
        Save
      </Button>
    </Space>
  );
}
