import { useEffect, useRef, useState } from 'react';
import { Link, useLocation } from 'wouter';
import { useAuth } from '@/lib/auth';
import { useTheme, useCuriosityTheme } from '@/lib/theme';
import { consoleAccess } from '@/lib/console-access';
import { providerSignOutOnly } from '@/lib/console-auth';
import { App, Layout, Menu, Typography, Button, ConfigProvider, Avatar, Space, Segmented, Modal, Result } from 'antd';
import {
  DashboardOutlined,
  TeamOutlined,
  UserOutlined,
  CloudServerOutlined,
  AppstoreOutlined,
  ClusterOutlined,
  KeyOutlined,
  LogoutOutlined,
  UnorderedListOutlined,
  AuditOutlined,
  ReloadOutlined,
} from '@ant-design/icons';

const { Sider, Content } = Layout;
const { Text } = Typography;

type DashboardMenuItem = {
  key: string;
  icon: React.ReactNode;
  label: React.ReactNode;
};

// Every page reads the admin API, which answers only organization admins of
// the cluster's managing organization; other users get the notice below.
const menuItems: DashboardMenuItem[] = [
  { key: '/dashboard', icon: <DashboardOutlined />, label: <Link href="/dashboard">Overview</Link> },
  { key: '/dashboard/orgs', icon: <TeamOutlined />, label: <Link href="/dashboard/orgs">Organizations</Link> },
  { key: '/dashboard/users', icon: <UserOutlined />, label: <Link href="/dashboard/users">Users</Link> },
  { key: '/dashboard/api-keys', icon: <KeyOutlined />, label: <Link href="/dashboard/api-keys">API Keys</Link> },
  { key: '/dashboard/sandboxes', icon: <CloudServerOutlined />, label: <Link href="/dashboard/sandboxes">Sandboxes</Link> },
  { key: '/dashboard/credential-rules', icon: <KeyOutlined />, label: <Link href="/dashboard/credential-rules">Credential Rules</Link> },
  { key: '/dashboard/templates', icon: <AppstoreOutlined />, label: <Link href="/dashboard/templates">Templates</Link> },
  { key: '/dashboard/nodes', icon: <ClusterOutlined />, label: <Link href="/dashboard/nodes">Nodes</Link> },
  { key: '/dashboard/operations', icon: <UnorderedListOutlined />, label: <Link href="/dashboard/operations">Operations</Link> },
  { key: '/dashboard/audit', icon: <AuditOutlined />, label: <Link href="/dashboard/audit">Audit log</Link> },
];

export default function DashboardLayout({ children }: { children: React.ReactNode }) {
  const { user, org, cluster, loading, logout, reloadCluster, authMode } = useAuth();
  const [reloadingCluster, setReloadingCluster] = useState(false);
  const [clusterRetryError, setClusterRetryError] = useState<string | null>(null);
  const { mode, setMode, isDark } = useTheme();
  const { config, buttonClassName, primaryColor, surfaces } = useCuriosityTheme(org?.theme_primary);
  const [pathname, setLocation] = useLocation();
  const [logoutConfirmationOpen, setLogoutConfirmationOpen] = useState(false);
  const [isLoggingOut, setIsLoggingOut] = useState(false);
  const logoutPending = useRef(false);

  const handleLogout = async () => {
    if (logoutPending.current) return;
    logoutPending.current = true;
    setIsLoggingOut(true);
    try {
      await logout();
    } finally {
      logoutPending.current = false;
      setIsLoggingOut(false);
      setLogoutConfirmationOpen(false);
    }
  };

  useEffect(() => {
    if (!loading && !user) {
      setLocation('/login');
    }
  }, [loading, user, setLocation]);

  if (loading || !user || !org) return null;

  const access = consoleAccess(user, cluster);
  const signOutProvider = providerSignOutOnly(authMode);
  const visibleItems = access === 'operator' ? menuItems : [];

  const retryCluster = async () => {
    setReloadingCluster(true);
    try {
      await reloadCluster();
      setClusterRetryError(null);
    } catch (err) {
      // The notice stays up with the error; the next Retry tries again.
      setClusterRetryError(err instanceof Error ? err.message : 'request failed');
    } finally {
      setReloadingCluster(false);
    }
  };

  const selectedKey = visibleItems
    .filter((item) => pathname.startsWith(item.key))
    .sort((a, b) => b.key.length - a.key.length)[0]?.key || '/dashboard';

  return (
    <ConfigProvider theme={config} button={{ className: buttonClassName }}>
      <App>
        <Layout style={{ minHeight: '100vh' }}>
          <Sider
            width={200}
            theme={isDark ? 'dark' : 'light'}
            style={{ background: surfaces.sidebar, borderRight: `1px solid ${surfaces.sidebarBorder}` }}
          >
            <div style={{ padding: '16px 24px', borderBottom: `1px solid ${surfaces.sidebarBorder}` }}>
              {org.logo_url ? (
                <img src={org.logo_url} alt={org.name} style={{ maxWidth: 160, marginBottom: 8 }} />
              ) : (
                <Text strong style={{ fontSize: 16 }}>{org.name}</Text>
              )}
            </div>
            <Menu
              mode="inline"
              selectedKeys={[selectedKey]}
              items={visibleItems}
              style={{ borderRight: 0, background: 'transparent' }}
            />
            <div style={{ position: 'absolute', bottom: 0, width: '100%', padding: '16px 24px', borderTop: `1px solid ${surfaces.sidebarBorder}` }}>
              <Space orientation="vertical" size={8} style={{ width: '100%' }}>
                <Segmented
                  size="small"
                  block
                  value={mode}
                  onChange={(v) => setMode(v as 'light' | 'dark' | 'auto')}
                  options={[
                    { label: 'Light', value: 'light' },
                    { label: 'Dark', value: 'dark' },
                    { label: 'Auto', value: 'auto' },
                  ]}
                />
                <Button
                  size="small"
                  block
                  href={(() => {
                    const search = typeof window !== 'undefined' ? window.location.search : '';
                    const params = new URLSearchParams(search);
                    params.set('ui', 'new');
                    return `${pathname}?${params.toString()}`;
                  })()}
                >
                  Switch to new UI
                </Button>
                <Space>
                  <Avatar size="small" icon={<UserOutlined />} style={{ background: primaryColor }} />
                  <div>
                    <Text style={{ fontSize: 13 }}>{user.display_name}</Text>
                    <br />
                    <Text type="secondary" style={{ fontSize: 11 }}>{user.role}</Text>
                  </div>
                </Space>
                {signOutProvider ? (
                  // Logging out here would only return to /login and sign the
                  // same account back in.
                  <Text type="secondary" style={{ fontSize: 11 }}>
                    Sign out of {signOutProvider} to end your session.
                  </Text>
                ) : (
                  <Button type="text" icon={<LogoutOutlined />} onClick={() => setLogoutConfirmationOpen(true)} size="small" block>
                    Log out
                  </Button>
                )}
              </Space>
            </div>
          </Sider>
          <Content style={{ padding: 24, minWidth: 0, overflowX: 'auto', background: surfaces.page }}>
            {access === 'operator' ? children : access === 'cluster-unknown' ? (
              <Result
                status="warning"
                title="Could not load cluster information"
                subTitle={
                  <>
                    The console needs the cluster record to tell whether your organization manages this cluster.
                    {clusterRetryError ? <><br />Retry failed: {clusterRetryError}</> : null}
                  </>
                }
                extra={
                  <Button type="primary" icon={<ReloadOutlined />} loading={reloadingCluster} onClick={retryCluster}>
                    Retry
                  </Button>
                }
              />
            ) : (
              <Result
                status="403"
                title="This console is for cluster operators"
                subTitle={
                  <>
                    You are signed in as {user.email} ({org.name}). The admin console requires an organization admin of the
                    organization that manages this cluster.
                    {signOutProvider ? (
                      <><br />To use another account, sign out of {signOutProvider}.</>
                    ) : null}
                  </>
                }
                extra={
                  // External sign-in without a logout URL can only return to
                  // /login, which signs the same account in again.
                  signOutProvider ? null : (
                    <Button type="primary" icon={<LogoutOutlined />} onClick={() => setLogoutConfirmationOpen(true)}>
                      Log out
                    </Button>
                  )
                }
              />
            )}
          </Content>
        </Layout>
        <Modal
          title="Log out?"
          open={logoutConfirmationOpen}
          onOk={handleLogout}
          onCancel={() => {
            if (!logoutPending.current) setLogoutConfirmationOpen(false);
          }}
          okText="Log out"
          cancelText="Cancel"
          confirmLoading={isLoggingOut}
          cancelButtonProps={{ disabled: isLoggingOut }}
          closable={!isLoggingOut}
          keyboard={!isLoggingOut}
          mask={{ closable: !isLoggingOut }}
        >
          Are you sure you want to log out of SPACE?
        </Modal>
      </App>
    </ConfigProvider>
  );
}
