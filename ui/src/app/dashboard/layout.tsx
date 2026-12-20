import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation } from 'wouter';
import { App, Button, ConfigProvider, Drawer, Modal, Result, Tooltip } from 'antd';
import {
  IconActivity,
  IconBox,
  IconBuilding,
  IconChevronRight,
  IconFileText,
  IconGauge,
  IconHistory,
  IconLayersSubtract,
  IconLayoutDashboard,
  IconLayoutSidebarLeftCollapse,
  IconLayoutSidebarLeftExpand,
  IconLogout,
  IconMenu2,
  IconRefresh,
  IconSearch,
  IconServer2,
  IconShieldLock,
  IconX,
} from '@tabler/icons-react';
import { useAuth } from '@/lib/auth';
import { useTheme, useCuriosityTheme } from '@/lib/theme';
import { consoleAccess } from '@/lib/console-access';
import { providerSignOutOnly, resolveConsoleOperatorDisplay } from '@/lib/console-auth';
import { getConsoleSandboxList } from '@/lib/public-api';
import { getRuntimeConfig } from '@/lib/runtime-config';
import { BrandMark, ThemeSwitcher } from '@/components/ui-primitives';
import CommandPalette, { clearCommandPaletteCache } from '@/components/command-palette';
import type { Sandbox } from '@/lib/types';

interface NavItem {
  key: string;
  href: string;
  label: string;
  icon: React.ReactNode;
  badge?: number | string;
  badgeTitle?: string;
  badgeAriaLabel?: string;
  badgeMuted?: boolean;
  match?: (pathname: string) => boolean;
}

interface NavGroup {
  key: string;
  label?: string;
  items: NavItem[];
}

type AttentionBadgeState = {
  badge: number | string | undefined;
  status: 'fresh' | 'stale' | 'unavailable';
};

const SIDEBAR_COLLAPSED_KEY = 'space-console-sidebar-collapsed';
const ATTENTION_BADGE_TTL_MS = 60_000;
const ATTENTION_BADGE_LIMIT = 25;
const ATTENTION_BADGE_QUERY = `cursor=&limit=${ATTENTION_BADGE_LIMIT}&lifecycle=failed,quarantined`;

let attentionBadgeCache: {
  sessionKey: string;
  fetchedAt: number;
  badge: number | string | undefined;
  status: 'fresh' | 'stale' | 'unavailable';
} | null = null;

function readSidebarCollapsed(): boolean {
  try {
    return window.localStorage.getItem(SIDEBAR_COLLAPSED_KEY) === 'true';
  } catch {
    return false;
  }
}

interface BreadcrumbSegment {
  label: string;
  href?: string;
}

function formatRole(role: string): string {
  return role
    .split('_')
    .filter(Boolean)
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join(' ');
}

function isFailedOrQuarantined(sbx: Sandbox): boolean {
  const lifecycle = (sbx.lifecycle ?? '').toLowerCase();
  const status = (sbx.status ?? '').toLowerCase();
  return (
    lifecycle === 'failed' ||
    lifecycle === 'quarantined' ||
    status === 'failed' ||
    status === 'quarantined'
  );
}

function buildBreadcrumbs(pathname: string): BreadcrumbSegment[] {
  const clean = pathname.replace(/\/+$/, '') || '/dashboard';
  if (clean === '/dashboard') {
    return [{ label: 'Overview' }];
  }

  const rest = clean.replace(/^\/dashboard\/?/, '');
  const parts = rest.split('/').filter(Boolean).map((p) => {
    try {
      return decodeURIComponent(p);
    } catch {
      return p;
    }
  });

  const section = parts[0];
  const detail = parts[1];

  switch (section) {
    case 'sandboxes':
      return detail
        ? [
            { label: 'Fleet', href: '/dashboard/sandboxes' },
            { label: 'Sandboxes', href: '/dashboard/sandboxes' },
            { label: detail },
          ]
        : [{ label: 'Fleet' }, { label: 'Sandboxes' }];
    case 'nodes':
      return detail
        ? [
            { label: 'Fleet', href: '/dashboard/nodes' },
            { label: 'Nodes', href: '/dashboard/nodes' },
            { label: detail },
          ]
        : [{ label: 'Fleet' }, { label: 'Nodes' }];
    case 'templates':
      return detail
        ? [
            { label: 'Fleet', href: '/dashboard/templates' },
            { label: 'Templates & Pools', href: '/dashboard/templates' },
            { label: detail },
          ]
        : [{ label: 'Fleet' }, { label: 'Templates & Pools' }];
    case 'operations':
      return [{ label: 'Activity' }, { label: 'Operations' }];
    case 'audit':
      return [{ label: 'Activity' }, { label: 'Audit Log' }];
    case 'orgs':
      return detail
        ? [
            { label: 'Admin', href: '/dashboard/orgs' },
            { label: 'Organizations', href: '/dashboard/orgs' },
            { label: 'Organization details' },
          ]
        : [{ label: 'Admin' }, { label: 'Organizations' }];
    case 'access':
      return [{ label: 'Admin' }, { label: 'Access & Security' }];
    case 'rate-limits':
      return [{ label: 'Admin' }, { label: 'Rate Limits' }];
    case 'users':
      return detail
        ? [
            { label: 'Access & Security', href: '/dashboard/access' },
            { label: 'Users', href: '/dashboard/users' },
            { label: 'User details' },
          ]
        : [
            { label: 'Access & Security', href: '/dashboard/access' },
            { label: 'Users' },
          ];
    case 'api-keys':
      return [
        { label: 'Access & Security', href: '/dashboard/access' },
        { label: 'API Keys' },
      ];
    case 'credential-rules':
      return [
        { label: 'Access & Security', href: '/dashboard/access' },
        { label: 'Credential Rules' },
      ];
    default:
      return [{ label: 'Overview', href: '/dashboard' }, { label: section }];
  }
}

export default function DashboardLayout({ children }: { children: React.ReactNode }) {
  const { user, externalIdentity, org, cluster, loading, logout, reloadCluster, authMode } = useAuth();
  const [reloadingCluster, setReloadingCluster] = useState(false);
  const [clusterRetryError, setClusterRetryError] = useState<string | null>(null);
  const { mode, setMode, isDark } = useTheme();
  const { config, buttonClassName } = useCuriosityTheme(org?.theme_primary);
  const [pathname, setLocation] = useLocation();
  const [logoutConfirmationOpen, setLogoutConfirmationOpen] = useState(false);
  const [isLoggingOut, setIsLoggingOut] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const menuTrigger = useRef<HTMLButtonElement>(null);
  const mobileNav = useRef<HTMLElement>(null);
  const [sidebarCollapsed, setSidebarCollapsed] = useState<boolean>(readSidebarCollapsed);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const sessionKey = user && org ? `${user.id}:${org.id}` : '';
  const [attentionBadgeState, setAttentionBadgeState] = useState<AttentionBadgeState>(
    () =>
      attentionBadgeCache && attentionBadgeCache.sessionKey === sessionKey
        ? { badge: attentionBadgeCache.badge, status: attentionBadgeCache.status }
        : { badge: undefined, status: 'fresh' },
  );
  const logoutPending = useRef(false);

  const toggleSidebarCollapsed = () => {
    setSidebarCollapsed((prev) => {
      const next = !prev;
      try {
        window.localStorage.setItem(SIDEBAR_COLLAPSED_KEY, String(next));
      } catch {
        // Ignore storage restrictions.
      }
      return next;
    });
  };

  const access = user ? consoleAccess(user, cluster) : null;

  useEffect(() => {
    if (!loading && !user) {
      setLocation('/login');
    }
  }, [loading, user, setLocation]);

  useEffect(() => {
    setMobileNavOpen(false);
  }, [pathname]);

  useEffect(() => {
    if (!mobileNavOpen) return;
    const desktop = window.matchMedia('(min-width: 1025px)');
    const dismiss = () => { if (desktop.matches) setMobileNavOpen(false); };
    desktop.addEventListener('change', dismiss);
    return () => desktop.removeEventListener('change', dismiss);
  }, [mobileNavOpen]);

  useEffect(() => {
    if (access !== 'operator') return;
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
        event.preventDefault();
        setMobileNavOpen(false);
        setPaletteOpen((prev) => !prev);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [access]);

  useEffect(() => {
    if (access !== 'operator' || !sessionKey) {
      attentionBadgeCache = null;
      clearCommandPaletteCache();
      setAttentionBadgeState({ badge: undefined, status: 'fresh' });
      return;
    }
    if (attentionBadgeCache && attentionBadgeCache.sessionKey !== sessionKey) {
      attentionBadgeCache = null;
      clearCommandPaletteCache();
      setAttentionBadgeState({ badge: undefined, status: 'fresh' });
    }

    let cancelled = false;
    let activeController: AbortController | null = null;
    let timer: ReturnType<typeof setTimeout> | null = null;

    const scheduleNext = (delayMs: number) => {
      if (cancelled) return;
      timer = setTimeout(() => {
        if (typeof document !== 'undefined' && document.hidden) {
          scheduleNext(ATTENTION_BADGE_TTL_MS);
          return;
        }
        void fetchBadge();
      }, delayMs);
    };

    const fetchBadge = async () => {
      activeController?.abort();
      const controller = new AbortController();
      activeController = controller;
      try {
        const res = await getConsoleSandboxList(ATTENTION_BADGE_QUERY, controller.signal);
        if (cancelled) return;
        let nextBadge: number | string | undefined;
        if (res.mode === 'paged') {
          if (res.nextCursor !== null) {
            nextBadge = `${ATTENTION_BADGE_LIMIT}+`;
          } else {
            nextBadge = res.sandboxes.length > 0 ? res.sandboxes.length : undefined;
          }
        } else {
          const count = res.sandboxes.filter(isFailedOrQuarantined).length;
          const isFullSample = res.sandboxes.length >= ATTENTION_BADGE_LIMIT;
          if (isFullSample) {
            nextBadge = count > 0 ? `${count}+` : '?';
          } else {
            nextBadge = count > 0 ? count : undefined;
          }
        }
        attentionBadgeCache = { sessionKey, fetchedAt: Date.now(), badge: nextBadge, status: 'fresh' };
        setAttentionBadgeState({ badge: nextBadge, status: 'fresh' });
      } catch {
        if (cancelled || controller.signal.aborted) return;
        // Distinguish unavailable/stale reads from a confirmed zero count.
        setAttentionBadgeState((prev) => {
          const hasPriorCount = prev.status !== 'unavailable' && prev.badge !== undefined && prev.badge !== '?';
          const nextState: AttentionBadgeState = hasPriorCount
            ? { badge: prev.badge, status: 'stale' }
            : { badge: '?', status: 'unavailable' };
          attentionBadgeCache = {
            sessionKey,
            fetchedAt: Date.now(),
            badge: nextState.badge,
            status: nextState.status,
          };
          return nextState;
        });
      } finally {
        if (activeController === controller) {
          scheduleNext(ATTENTION_BADGE_TTL_MS);
        }
      }
    };

    const age =
      attentionBadgeCache && attentionBadgeCache.sessionKey === sessionKey
        ? Date.now() - attentionBadgeCache.fetchedAt
        : Infinity;
    if (
      attentionBadgeCache &&
      attentionBadgeCache.sessionKey === sessionKey &&
      attentionBadgeCache.status === 'fresh' &&
      age < ATTENTION_BADGE_TTL_MS
    ) {
      setAttentionBadgeState({ badge: attentionBadgeCache.badge, status: attentionBadgeCache.status });
      scheduleNext(Math.max(1_000, ATTENTION_BADGE_TTL_MS - age));
    } else {
      void fetchBadge();
    }

    return () => {
      cancelled = true;
      activeController?.abort();
      if (timer !== null) clearTimeout(timer);
    };
  }, [access, sessionKey]);

  const navGroups = useMemo<NavGroup[]>(() => {
    const sandboxesBadgeTitle =
      attentionBadgeState.status === 'unavailable'
        ? 'Could not read failed/quarantined sandbox count'
        : attentionBadgeState.status === 'stale'
          ? `Last known failed/quarantined count (${attentionBadgeState.badge}) — latest refresh failed`
          : attentionBadgeState.badge === '?'
            ? 'Sampled failed/quarantined count — open Sandboxes to check'
            : attentionBadgeState.badge !== undefined
              ? `${attentionBadgeState.badge} failed or quarantined sandboxes`
              : undefined;
    const sandboxesBadgeAria =
      attentionBadgeState.status === 'unavailable'
        ? 'Sandbox triage count unavailable'
        : attentionBadgeState.status === 'stale'
          ? `${attentionBadgeState.badge} needing attention (stale)`
          : attentionBadgeState.badge !== undefined
            ? `${attentionBadgeState.badge} needing attention`
            : undefined;
    return [
      {
        key: 'overview',
        items: [
          {
            key: '/dashboard',
            href: '/dashboard',
            label: 'Overview',
            icon: <IconLayoutDashboard size={18} stroke={1.75} />,
            match: (p) => p === '/dashboard' || p === '/dashboard/',
          },
        ],
      },
      {
        key: 'fleet',
        label: 'Fleet',
        items: [
          {
            key: '/dashboard/sandboxes',
            href: '/dashboard/sandboxes',
            label: 'Sandboxes',
            icon: <IconBox size={18} stroke={1.75} />,
            badge: attentionBadgeState.badge,
            badgeTitle: sandboxesBadgeTitle,
            badgeAriaLabel: sandboxesBadgeAria,
            badgeMuted: attentionBadgeState.status !== 'fresh' || attentionBadgeState.badge === '?',
            match: (p) => p.startsWith('/dashboard/sandboxes'),
          },
          {
            key: '/dashboard/nodes',
            href: '/dashboard/nodes',
            label: 'Nodes',
            icon: <IconServer2 size={18} stroke={1.75} />,
            match: (p) => p.startsWith('/dashboard/nodes'),
          },
          {
            key: '/dashboard/templates',
            href: '/dashboard/templates',
            label: 'Templates & Pools',
            icon: <IconLayersSubtract size={18} stroke={1.75} />,
            match: (p) => p.startsWith('/dashboard/templates'),
          },
        ],
      },
      {
        key: 'activity',
        label: 'Activity',
        items: [
          {
            key: '/dashboard/operations',
            href: '/dashboard/operations',
            label: 'Operations',
            icon: <IconActivity size={18} stroke={1.75} />,
            match: (p) => p.startsWith('/dashboard/operations'),
          },
          {
            key: '/dashboard/audit',
            href: '/dashboard/audit',
            label: 'Audit Log',
            icon: <IconFileText size={18} stroke={1.75} />,
            match: (p) => p.startsWith('/dashboard/audit'),
          },
        ],
      },
      {
        key: 'admin',
        label: 'Admin',
        items: [
          {
            key: '/dashboard/orgs',
            href: '/dashboard/orgs',
            label: 'Organizations',
            icon: <IconBuilding size={18} stroke={1.75} />,
            match: (p) => p.startsWith('/dashboard/orgs'),
          },
          {
            key: '/dashboard/access',
            href: '/dashboard/access',
            label: 'Access & Security',
            icon: <IconShieldLock size={18} stroke={1.75} />,
            match: (p) =>
              p.startsWith('/dashboard/access') ||
              p.startsWith('/dashboard/users') ||
              p.startsWith('/dashboard/api-keys') ||
              p.startsWith('/dashboard/credential-rules'),
          },
          {
            key: '/dashboard/rate-limits',
            href: '/dashboard/rate-limits',
            label: 'Rate Limits',
            icon: <IconGauge size={18} stroke={1.75} />,
          },
        ],
      },
    ];
  }, [attentionBadgeState]);

  const breadcrumbs = useMemo(() => buildBreadcrumbs(pathname), [pathname]);
  const isAdminPage = navGroups.find(group => group.key === 'admin')?.items
    .some(item => item.match ? item.match(pathname) : pathname === item.href);

  if (loading || !user || !org) return null;

  const signOutProvider = providerSignOutOnly(authMode);
  const operatorDisplay = resolveConsoleOperatorDisplay(
    user,
    externalIdentity,
    authMode,
    formatRole(user.role),
  );

  const handleLogout = async () => {
    if (logoutPending.current) return;
    logoutPending.current = true;
    setIsLoggingOut(true);
    try {
      attentionBadgeCache = null;
      clearCommandPaletteCache();
      await logout();
    } finally {
      logoutPending.current = false;
      setIsLoggingOut(false);
      setLogoutConfirmationOpen(false);
    }
  };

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

  const renderSidebarBody = (collapsed: boolean, onNavigate?: () => void) => (
    <div
      className="space-sidebar-inner"
      onKeyDown={onNavigate ? (event) => {
        if (event.key !== 'Tab' || event.defaultPrevented) return;
        const controls = Array.from(event.currentTarget.querySelectorAll<HTMLElement>(
          'a[href],button:not(:disabled):not([tabindex="-1"])',
        )).filter((element) => element.getClientRects().length);
        const first = controls[0];
        const last = controls[controls.length - 1];
        if (!first || !last) return;
        if (event.target === (event.shiftKey ? first : last)) {
          event.preventDefault();
          (event.shiftKey ? last : first).focus();
        }
      } : undefined}
    >
      <div className="space-sidebar-brand">
        <BrandMark
          isDark={isDark}
          compact={collapsed}
          orgLogoUrl={org.logo_url}
          orgName={org.name}
          onNavigate={onNavigate}
        />
        {onNavigate ? (
          <button
            type="button"
            className="space-sidebar-toggle"
            aria-label="Close navigation menu"
            onClick={onNavigate}
          >
            <IconX size={20} stroke={1.75} aria-hidden />
          </button>
        ) : (
          <Tooltip title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'} placement="right">
            <button
              type="button"
              className="space-sidebar-toggle"
              aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
              aria-expanded={!collapsed}
              onClick={toggleSidebarCollapsed}
            >
              {collapsed ? (
                <IconLayoutSidebarLeftExpand size={17} stroke={1.75} />
              ) : (
                <IconLayoutSidebarLeftCollapse size={17} stroke={1.75} />
              )}
            </button>
          </Tooltip>
        )}
      </div>

      <nav ref={onNavigate ? mobileNav : undefined} className="space-sidebar-nav" aria-label="Primary navigation">
        {access === 'operator'
          ? navGroups.map((group, groupIdx) => (
              <div key={group.key} className="space-nav-group">
                {group.label && !collapsed && (
                  <div className="space-nav-group-label">{group.label}</div>
                )}
                {collapsed && groupIdx > 0 && (
                  <div className="space-nav-divider" aria-hidden="true" />
                )}
                {group.items.map((item) => {
                  const active = item.match ? item.match(pathname) : pathname === item.href;
                  const linkEl = (
                    <Link
                      key={item.key}
                      href={item.href}
                      className="space-nav-link"
                      data-active={active ? 'true' : undefined}
                      aria-current={active ? 'page' : undefined}
                      aria-label={collapsed ? item.label : undefined}
                      onClick={onNavigate}
                    >
                      <span className="space-nav-link-main">
                        <span className="space-nav-icon" aria-hidden="true">
                          {item.icon}
                        </span>
                        {!collapsed && (
                          <span className="space-nav-label">{item.label}</span>
                        )}
                      </span>
                      {!collapsed && item.badge !== undefined && (
                        <Tooltip title={item.badgeTitle} placement="right">
                          <span
                            className="space-nav-badge"
                            aria-label={item.badgeAriaLabel ?? `${item.badge} needing attention`}
                            style={
                              item.badgeMuted
                                ? {
                                    backgroundColor: 'var(--warning-bg-soft)',
                                    color: 'var(--warning-fg)',
                                    border: '1px solid var(--warning-border)',
                                  }
                                : undefined
                            }
                          >
                            {item.badge}
                          </span>
                        </Tooltip>
                      )}
                      {collapsed && item.badge !== undefined && (
                        <span
                          className="space-nav-dot"
                          aria-label={item.badgeAriaLabel ?? `${item.badge} needing attention`}
                          style={item.badgeMuted ? { backgroundColor: 'var(--warning-fg)' } : undefined}
                        />
                      )}
                    </Link>
                  );
                  return collapsed ? (
                    <Tooltip
                      key={item.key}
                      title={
                        item.badgeTitle
                          ? `${item.label} — ${item.badgeTitle}`
                          : item.badge !== undefined
                            ? `${item.label} (${item.badge})`
                            : item.label
                      }
                      placement="right"
                    >
                      {linkEl}
                    </Tooltip>
                  ) : (
                    linkEl
                  );
                })}
              </div>
            ))
          : null}
      </nav>

      {getRuntimeConfig().legacyUiAvailable && (
        <div
          style={{
            padding: collapsed ? '6px 10px 0' : '6px 12px 0',
            display: 'flex',
            justifyContent: collapsed ? 'center' : 'stretch',
          }}
        >
          <Tooltip
            title="Switch to the classic SPACE console (sets a browser cookie)"
            placement={collapsed ? 'right' : 'top'}
          >
            <a
              href={(() => {
                const search = typeof window !== 'undefined' ? window.location.search : '';
                const params = new URLSearchParams(search);
                params.set('ui', 'legacy');
                return `${pathname}?${params.toString()}`;
              })()}
              className="space-nav-link"
              style={{
                width: collapsed ? 'auto' : '100%',
                justifyContent: collapsed ? 'center' : 'flex-start',
                color: 'var(--fg-tertiary)',
                fontSize: 'var(--type-compact)',
                textDecoration: 'none',
              }}
              aria-label="Switch to classic UI"
            >
              <span className="space-nav-icon" aria-hidden="true">
                <IconHistory size={16} stroke={1.75} />
              </span>
              {!collapsed && <span className="space-nav-label">Classic UI</span>}
            </a>
          </Tooltip>
        </div>
      )}

      <div className="space-sidebar-footer">
        {!collapsed && (
          <Tooltip title={operatorDisplay.tooltip} placement="topLeft">
            <div className="space-user-chip">
              <div className="space-user-avatar" aria-hidden="true">
                {operatorDisplay.initials}
              </div>
              <div className="space-user-meta">
                <span className="space-user-name">
                  {operatorDisplay.label}
                </span>
                <span className="space-user-role">
                  {operatorDisplay.subtitle}
                </span>
              </div>
            </div>
          </Tooltip>
        )}
        {collapsed && (
          <Tooltip title={operatorDisplay.tooltip} placement="right">
            <div className="space-user-avatar" aria-label={operatorDisplay.label}>
              {operatorDisplay.initials}
            </div>
          </Tooltip>
        )}
        {signOutProvider ? (
          <Tooltip title={`Sign out of ${signOutProvider} to end your session.`} placement={collapsed ? 'right' : 'top'}>
            <span
              className="space-icon-circle-btn"
              style={{ opacity: 0.5, cursor: 'not-allowed' }}
              aria-label={`Sign out managed by ${signOutProvider}`}
            >
              <IconLogout size={15} stroke={1.75} />
            </span>
          </Tooltip>
        ) : (
          <Tooltip title="Log out" placement={collapsed ? 'right' : 'top'}>
            <button
              type="button"
              className="space-icon-circle-btn"
              aria-label="Log out"
              onClick={() => setLogoutConfirmationOpen(true)}
            >
              <IconLogout size={15} stroke={1.75} />
            </button>
          </Tooltip>
        )}
      </div>
    </div>
  );

  const renderConsoleEmpty = (componentName?: string) => (
    <div className="space-table-empty">
      {componentName === 'Select' ? 'No options' : 'No data'}
    </div>
  );

  return (
    <ConfigProvider theme={config} button={{ className: buttonClassName }} renderEmpty={renderConsoleEmpty}>
      <App>
        <div className="space-shell">
          <aside className="space-sidebar" data-collapsed={sidebarCollapsed ? 'true' : undefined}>
            {renderSidebarBody(sidebarCollapsed)}
          </aside>

          <div className="space-main-column">
            <header className="space-topbar">
              <div className="space-topbar-left">
                <button
                  type="button"
                  ref={menuTrigger}
                  className="space-icon-circle-btn space-mobile-menu-btn"
                  aria-label="Open navigation menu"
                  aria-haspopup="dialog"
                  aria-expanded={mobileNavOpen}
                  onClick={() => setMobileNavOpen(true)}
                >
                  <IconMenu2 size={17} stroke={1.75} />
                </button>

                {access === 'operator' && (
                  <nav className="space-breadcrumbs" aria-label="Breadcrumb">
                    {breadcrumbs.map((crumb, idx) => {
                      const isLast = idx === breadcrumbs.length - 1;
                      return (
                        <span
                          key={`${crumb.label}-${idx}`}
                          className={isLast ? 'space-crumb-item space-crumb-item-last' : 'space-crumb-item space-crumb-item-parent'}
                          style={{ display: 'inline-flex', alignItems: 'center', gap: 6, minWidth: 0 }}
                        >
                          {idx > 0 && (
                            <span className="space-crumb-sep" style={{ display: 'inline-flex', color: 'var(--fg-tertiary)', flexShrink: 0 }} aria-hidden="true">
                              <IconChevronRight size={13} stroke={1.75} />
                            </span>
                          )}
                          {isLast || !crumb.href ? (
                            <span className={isLast ? 'space-crumb-current' : undefined}>{crumb.label}</span>
                          ) : (
                            <Link href={crumb.href} className="space-crumb-link">
                              {crumb.label}
                            </Link>
                          )}
                        </span>
                      );
                    })}
                  </nav>
                )}
              </div>

              <div className="space-topbar-right">
                {access === 'operator' && (
                  <button
                    type="button"
                    className="space-cmd-trigger"
                    onClick={() => setPaletteOpen(true)}
                    aria-haspopup="dialog"
                    aria-keyshortcuts="Control+k Meta+k"
                  >
                    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8, minWidth: 0 }}>
                      <IconSearch size={15} stroke={1.75} />
                      <span className="space-cmd-trigger-text">Search sandboxes, nodes, templates</span>
                    </span>
                    <kbd className="space-kbd" aria-hidden="true">⌘K</kbd>
                  </button>
                )}

                {cluster && (
                  <Tooltip title={`Cluster ${cluster.name}`}>
                    <div className="space-cluster-pill">
                      <span className="space-cluster-dot" aria-hidden="true" />
                      <span className="space-cluster-pill-text">
                        <strong style={{ fontWeight: 'var(--fw-medium)', color: 'var(--fg-primary)' }}>
                          {cluster.name}
                        </strong>
                      </span>
                    </div>
                  </Tooltip>
                )}

                <ThemeSwitcher mode={mode} onChange={setMode} responsive />
              </div>
            </header>

            <main className="space-workspace ant-layout-content" data-admin={isAdminPage || undefined}>
              {access === 'operator' ? (
                children
              ) : access === 'cluster-unknown' ? (
                <Result
                  status="warning"
                  title="Could not load cluster information"
                  subTitle={
                    <>
                      The console needs the cluster record to tell whether your organization manages this cluster.
                      {clusterRetryError ? (
                        <>
                          <br />
                          Retry failed: {clusterRetryError}
                        </>
                      ) : null}
                    </>
                  }
                  extra={
                    <Button
                      type="primary"
                      icon={<IconRefresh size={15} stroke={1.75} />}
                      loading={reloadingCluster}
                      onClick={retryCluster}
                    >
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
                      You are signed in as {operatorDisplay.email} ({org.name}). The admin console requires an organization admin
                      of the organization that manages this cluster.
                      {signOutProvider ? (
                        <>
                          <br />
                          To use another account, sign out of {signOutProvider}.
                        </>
                      ) : null}
                    </>
                  }
                  extra={
                    // External sign-in without a logout URL can only return to
                    // /login, which signs the same account in again.
                    signOutProvider ? null : (
                      <Button
                        type="primary"
                        icon={<IconLogout size={15} stroke={1.75} />}
                        onClick={() => setLogoutConfirmationOpen(true)}
                      >
                        Log out
                      </Button>
                    )
                  }
                />
              )}
            </main>
          </div>
        </div>

        <Drawer
          rootClassName="space-navigation-drawer"
          aria-label="Navigation menu"
          open={mobileNavOpen}
          onClose={() => setMobileNavOpen(false)}
          afterOpenChange={(open) => {
            if (open) {
              const nav = mobileNav.current;
              const active = nav?.querySelector<HTMLElement>('[aria-current="page"]');
              if (nav) nav.scrollTop = 0;
              active?.scrollIntoView({ block: 'nearest' });
            } else if (!paletteOpen && !logoutConfirmationOpen) {
              menuTrigger.current?.focus({ preventScroll: true });
            }
          }}
          placement="left"
          size="min(320px, calc(100vw - 48px))"
          closable={false}
          styles={{
            mask: { backgroundColor: 'rgba(0, 0, 0, 0.38)' },
            body: {
              padding: 0,
              overflow: 'hidden',
              backgroundColor: 'var(--bg-underlay)',
            },
          }}
        >
          {renderSidebarBody(false, () => setMobileNavOpen(false))}
        </Drawer>

        {access === 'operator' && (
          <CommandPalette
            open={paletteOpen}
            onClose={() => setPaletteOpen(false)}
            sessionKey={sessionKey}
          />
        )}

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
