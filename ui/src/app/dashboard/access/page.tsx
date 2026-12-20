import { SectionTabs } from '@/components/section-tabs';
import { useSearchParams } from 'wouter';

import { PageHeader } from '@/components/ui-primitives';
import ApiKeysPage from '@/app/dashboard/api-keys/page';
import CredentialRulesPage from '@/app/dashboard/credential-rules/page';
import UsersPage from '@/app/dashboard/users/page';

type AccessTab = 'users' | 'api-keys' | 'credential-rules';
const VALID_TABS: AccessTab[] = ['users', 'api-keys', 'credential-rules'];

export default function AccessPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const rawTab = searchParams.get('tab');
  const activeTab: AccessTab = VALID_TABS.includes(rawTab as AccessTab) ? (rawTab as AccessTab) : 'users';

  const handleTabChange = (key: string) => {
    setSearchParams((prev) => {
      const next = new URLSearchParams(prev);
      next.set('tab', key);
      return next;
    });
  };

  return (
    <div>
      <PageHeader
        title="Access & Security"
        subtitle="Manage operator accounts, service API keys, and sandbox credential rules"
      />

      <SectionTabs
        activeKey={activeTab}
        onChange={handleTabChange}
        destroyOnHidden
        items={[
          {
            key: 'users',
            label: 'Users',
            children: activeTab === 'users' ? <UsersPage embedded /> : null,
          },
          {
            key: 'api-keys',
            label: 'API Keys',
            children: activeTab === 'api-keys' ? <ApiKeysPage embedded /> : null,
          },
          {
            key: 'credential-rules',
            label: 'Credential Rules',
            children: activeTab === 'credential-rules' ? <CredentialRulesPage embedded /> : null,
          },
        ]}
      />
    </div>
  );
}
