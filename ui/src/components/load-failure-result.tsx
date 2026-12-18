import { Link } from 'wouter';
import { Button, Result, Space } from 'antd';
import { IconArrowLeft, IconRefresh } from '@tabler/icons-react';

import { loadFailureView, type LoadFailure } from '@/lib/load-failure';

export default function LoadFailureResult({
  failure,
  noun,
  id,
  backHref,
  backLabel,
  onRetry,
}: {
  failure: LoadFailure;
  noun: string;
  id: string;
  backHref: string;
  backLabel: string;
  onRetry: () => void;
}) {
  const view = loadFailureView(failure, noun);
  return (
    <Result
      status="warning"
      title={view.title}
      subTitle={<>{failure.message} <code>{id}</code></>}
      extra={
        <Space>
          {view.retry ? (
            <Button type="primary" icon={<IconRefresh size={14} stroke={1.75} />} onClick={onRetry}>
              Retry
            </Button>
          ) : null}
          <Link href={backHref} style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}><IconArrowLeft size={14} stroke={1.75} /> {backLabel}</Link>
        </Space>
      }
    />
  );
}
