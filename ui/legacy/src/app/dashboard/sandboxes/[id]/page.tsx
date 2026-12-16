import { getRuntimeConfig } from '@/lib/runtime-config';
import SandboxDetailPage from './sandbox-detail';

export default function Page() {
  const { datadogDashboardUrl, datadogLogsUrl } = getRuntimeConfig();
  return (
    <SandboxDetailPage
      dashboardUrl={datadogDashboardUrl}
      logsUrl={datadogLogsUrl}
    />
  );
}
