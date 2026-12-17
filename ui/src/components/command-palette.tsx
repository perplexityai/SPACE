import { useEffect, useId, useMemo, useRef, useState } from 'react';
import { useLocation } from 'wouter';
import { Modal } from 'antd';
import {
  IconActivity,
  IconAlertTriangle,
  IconArrowRight,
  IconBox,
  IconBuilding,
  IconCornerDownLeft,
  IconFileText,
  IconGauge,
  IconKey,
  IconLayersSubtract,
  IconLayoutDashboard,
  IconLockAccess,
  IconSearch,
  IconServer2,
  IconShieldLock,
  IconTag,
  IconUsers,
} from '@tabler/icons-react';
import { adminApi } from '@/lib/api';
import { getConsoleSandboxList } from '@/lib/public-api';
import { parseSandboxRef } from '@/lib/sandbox-id';
import { isSearchUnsupported } from '@/lib/sandbox-list';
import type { AdminNodeResponse, Organization, Sandbox, Template } from '@/lib/types';

interface CommandPaletteProps {
  open: boolean;
  onClose: () => void;
  sessionKey?: string;
}

interface PaletteItem {
  id: string;
  group: 'Direct Jump' | 'Navigation' | 'Sandboxes' | 'Nodes' | 'Templates' | 'Organizations';
  title: string;
  subtitle?: string;
  badge?: string;
  href: string;
  keywords: string;
  icon: React.ReactNode;
}

interface EntityCache {
  sessionKey: string;
  nodesFetchedAt: number;
  templatesFetchedAt: number;
  orgsFetchedAt: number;
  nodes: AdminNodeResponse[];
  templates: Template[];
  orgs: Organization[];
}

const CACHE_TTL_MS = 90_000;
const SANDBOX_SEARCH_DEBOUNCE_MS = 250;
const HEX_SEARCH_PATTERN = /^(?:sbx_)?[0-9a-f-]+$/i;
const OP_ID_PATTERN = /^op_[0-9a-z_-]+$/i;

function extractSandboxSearchHex(raw: string): string | null {
  if (!HEX_SEARCH_PATTERN.test(raw)) return null;
  const hex = raw.replace(/^sbx_/i, '').replaceAll('-', '');
  return hex.length >= 4 && hex.length <= 32 ? hex : null;
}

function matchesSandboxLocally(sbx: Sandbox, query: string): boolean {
  const needle = query.toLowerCase();
  const compactNeedle = needle.replace(/^sbx_/, '').replaceAll('-', '');
  const fields = [
    sbx.id,
    sbx.id.replace(/^sbx_/, '').replaceAll('-', ''),
    sbx.name ?? '',
    sbx.template ?? '',
    sbx.active_node?.name ?? '',
    sbx.active_node_id ?? '',
  ];
  return fields.some((field) => {
    const lower = field.toLowerCase();
    return lower.includes(needle) || (compactNeedle.length >= 2 && lower.includes(compactNeedle));
  });
}

let cachedEntities: EntityCache | null = null;

export function clearCommandPaletteCache(): void {
  cachedEntities = null;
}

const NAV_ITEMS: PaletteItem[] = [
  {
    id: 'nav-overview',
    group: 'Navigation',
    title: 'Overview',
    subtitle: 'Control plane health, fleet distribution, and recent activity',
    href: '/dashboard',
    keywords: 'overview dashboard home control plane summary',
    icon: <IconLayoutDashboard size={16} stroke={1.75} />,
  },
  {
    id: 'nav-sandboxes',
    group: 'Navigation',
    title: 'Sandboxes',
    subtitle: 'Inspect, triage, and manage active sandboxes',
    href: '/dashboard/sandboxes',
    keywords: 'sandboxes containers vms compute fleet',
    icon: <IconBox size={16} stroke={1.75} />,
  },
  {
    id: 'nav-sandboxes-attention',
    group: 'Navigation',
    title: 'Needs attention sandboxes',
    subtitle: 'Failed or quarantined sandboxes',
    href: '/dashboard/sandboxes?status=failed,quarantined',
    keywords: 'attention failed error quarantined triage sandboxes',
    icon: <IconAlertTriangle size={16} stroke={1.75} />,
  },
  {
    id: 'nav-nodes',
    group: 'Navigation',
    title: 'Nodes',
    subtitle: 'Worker, builder, and cluster node fleet',
    href: '/dashboard/nodes',
    keywords: 'nodes workers builders drain cordon fleet hosts',
    icon: <IconServer2 size={16} stroke={1.75} />,
  },
  {
    id: 'nav-templates',
    group: 'Navigation',
    title: 'Templates & Warm Pools',
    subtitle: 'Template catalog, warm pools, and policies',
    href: '/dashboard/templates',
    keywords: 'templates warm pools policies images catalog',
    icon: <IconLayersSubtract size={16} stroke={1.75} />,
  },
  {
    id: 'nav-releases',
    group: 'Navigation',
    title: 'All releases',
    subtitle: 'Every published template release across runtimes',
    href: '/dashboard/templates?tab=releases',
    keywords: 'releases template versions content hash tags',
    icon: <IconTag size={16} stroke={1.75} />,
  },
  {
    id: 'nav-operations',
    group: 'Navigation',
    title: 'Operations',
    subtitle: 'Control plane lifecycle operations and failures',
    href: '/dashboard/operations',
    keywords: 'operations jobs lifecycle tasks activity',
    icon: <IconActivity size={16} stroke={1.75} />,
  },
  {
    id: 'nav-audit',
    group: 'Navigation',
    title: 'Audit Log',
    subtitle: 'Recorded admin API mutations and operator actions',
    href: '/dashboard/audit',
    keywords: 'audit log events security history compliance',
    icon: <IconFileText size={16} stroke={1.75} />,
  },
  {
    id: 'nav-orgs',
    group: 'Navigation',
    title: 'Organizations',
    subtitle: 'Tenant organizations, quotas, and master keys',
    href: '/dashboard/orgs',
    keywords: 'organizations orgs tenants byok',
    icon: <IconBuilding size={16} stroke={1.75} />,
  },
  {
    id: 'nav-access',
    group: 'Navigation',
    title: 'Access & Security',
    subtitle: 'Unified hub for users, API keys, and credential rules',
    href: '/dashboard/access',
    keywords: 'access security hub iam permissions',
    icon: <IconShieldLock size={16} stroke={1.75} />,
  },
  {
    id: 'nav-rate-limits',
    group: 'Navigation',
    title: 'Rate limits',
    subtitle: 'Set the default request rate and per-route overrides',
    href: '/dashboard/rate-limits',
    keywords: 'rate limits requests per second rps throttling',
    icon: <IconGauge size={16} stroke={1.75} />,
  },
  {
    id: 'nav-users',
    group: 'Navigation',
    title: 'Users',
    subtitle: 'Operator and organization user accounts',
    href: '/dashboard/users',
    keywords: 'users accounts members admins',
    icon: <IconUsers size={16} stroke={1.75} />,
  },
  {
    id: 'nav-api-keys',
    group: 'Navigation',
    title: 'API Keys',
    subtitle: 'Programmatic access credentials and surfaces',
    href: '/dashboard/api-keys',
    keywords: 'api keys tokens secrets credentials',
    icon: <IconKey size={16} stroke={1.75} />,
  },
  {
    id: 'nav-credential-rules',
    group: 'Navigation',
    title: 'Credential Rules',
    subtitle: 'Network credential injection rules and bindings',
    href: '/dashboard/credential-rules',
    keywords: 'credential rules network egress headers',
    icon: <IconLockAccess size={16} stroke={1.75} />,
  },
];

export default function CommandPalette({ open, onClose, sessionKey = '' }: CommandPaletteProps) {
  const idPrefix = useId();
  const listboxId = `${idPrefix}-listbox`;
  const optionId = (index: number) => `${idPrefix}-option-${index}`;
  const [, setLocation] = useLocation();
  const [query, setQuery] = useState('');
  const [activeIndex, setActiveIndex] = useState(0);
  const [loadingEntities, setLoadingEntities] = useState(false);
  const [entityLoadErrors, setEntityLoadErrors] = useState<string[]>([]);
  const [entityRetryNonce, setEntityRetryNonce] = useState(0);
  const [searchingSandboxes, setSearchingSandboxes] = useState(false);
  const [sandboxResults, setSandboxResults] = useState<Sandbox[]>([]);
  const [sandboxResultsSampled, setSandboxResultsSampled] = useState(false);
  const [sandboxSearchError, setSandboxSearchError] = useState<string | null>(null);
  const [searchRetryNonce, setSearchRetryNonce] = useState(0);
  const [entities, setEntities] = useState<{
    nodes: AdminNodeResponse[];
    templates: Template[];
    orgs: Organization[];
  }>(() => {
    if (cachedEntities && cachedEntities.sessionKey === sessionKey) {
      return {
        nodes: cachedEntities.nodes,
        templates: cachedEntities.templates,
        orgs: cachedEntities.orgs,
      };
    }
    return { nodes: [], templates: [], orgs: [] };
  });

  const inputRef = useRef<HTMLInputElement | null>(null);
  const listRef = useRef<HTMLDivElement | null>(null);
  const searchSeqRef = useRef(0);

  useEffect(() => {
    if (cachedEntities && cachedEntities.sessionKey !== sessionKey) {
      cachedEntities = null;
      setEntities({ nodes: [], templates: [], orgs: [] });
    }
  }, [sessionKey]);

  useEffect(() => {
    if (!open) {
      setSandboxResults([]);
      setSandboxSearchError(null);
      setSearchingSandboxes(false);
      return;
    }
    setQuery('');
    setActiveIndex(0);
    setSandboxResults([]);
    setSandboxSearchError(null);
    setSearchingSandboxes(false);

    const timer = window.setTimeout(() => {
      inputRef.current?.focus();
    }, 20);

    const now = Date.now();
    const validCache = cachedEntities && cachedEntities.sessionKey === sessionKey ? cachedEntities : null;
    if (!validCache) {
      cachedEntities = null;
      setEntities({ nodes: [], templates: [], orgs: [] });
    } else {
      setEntities({
        nodes: validCache.nodes,
        templates: validCache.templates,
        orgs: validCache.orgs,
      });
    }

    const needNodes = !validCache || now - validCache.nodesFetchedAt >= CACHE_TTL_MS;
    const needTemplates = !validCache || now - validCache.templatesFetchedAt >= CACHE_TTL_MS;
    const needOrgs = !validCache || now - validCache.orgsFetchedAt >= CACHE_TTL_MS;

    if (!needNodes && !needTemplates && !needOrgs) {
      return () => window.clearTimeout(timer);
    }

    let cancelled = false;
    setLoadingEntities(true);

    Promise.allSettled([
      needNodes
        ? adminApi.get<AdminNodeResponse[]>('/v1/nodes?include_occupancy=false')
        : Promise.resolve(validCache!.nodes),
      needTemplates
        ? adminApi.get<Template[]>('/v1/templates')
        : Promise.resolve(validCache!.templates),
      needOrgs
        ? adminApi.get<Organization[]>('/v1/orgs')
        : Promise.resolve(validCache!.orgs),
    ]).then(([nodeRes, tplRes, orgRes]) => {
      if (cancelled) return;
      const fetchedAt = Date.now();
      const base = cachedEntities && cachedEntities.sessionKey === sessionKey ? cachedEntities : null;
      const nodesOk = nodeRes.status === 'fulfilled' && Array.isArray(nodeRes.value);
      const templatesOk = tplRes.status === 'fulfilled' && Array.isArray(tplRes.value);
      const orgsOk = orgRes.status === 'fulfilled' && Array.isArray(orgRes.value);

      const next: EntityCache = {
        sessionKey,
        nodesFetchedAt: nodesOk ? (needNodes ? fetchedAt : (base?.nodesFetchedAt ?? 0)) : 0,
        templatesFetchedAt: templatesOk ? (needTemplates ? fetchedAt : (base?.templatesFetchedAt ?? 0)) : 0,
        orgsFetchedAt: orgsOk ? (needOrgs ? fetchedAt : (base?.orgsFetchedAt ?? 0)) : 0,
        nodes: nodesOk ? nodeRes.value : [],
        templates: templatesOk ? tplRes.value : [],
        orgs: orgsOk ? orgRes.value : [],
      };
      const failedCategories: string[] = [];
      if (!nodesOk) failedCategories.push('nodes');
      if (!templatesOk) failedCategories.push('templates');
      if (!orgsOk) failedCategories.push('organizations');
      cachedEntities = next;
      setEntities({
        nodes: next.nodes,
        templates: next.templates,
        orgs: next.orgs,
      });
      setEntityLoadErrors(failedCategories);
      setLoadingEntities(false);
    });

    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [open, sessionKey, entityRetryNonce]);

  useEffect(() => {
    const trimmed = query.trim();
    if (!open || trimmed.length < 2 || OP_ID_PATTERN.test(trimmed)) {
      searchSeqRef.current += 1;
      setSandboxResults([]);
      setSandboxResultsSampled(false);
      setSandboxSearchError(null);
      setSearchingSandboxes(false);
      return;
    }

    const seq = ++searchSeqRef.current;
    const controller = new AbortController();
    setSandboxResults([]);
    setSandboxResultsSampled(false);
    setSandboxSearchError(null);
    setSearchingSandboxes(true);

    const timer = window.setTimeout(async () => {
      try {
        const hex = extractSandboxSearchHex(trimmed);
        let merged: Sandbox[] = [];
        let sampled = false;
        if (hex) {
          const [idRes, prefixRes] = await Promise.allSettled([
            getConsoleSandboxList(
              `cursor=&limit=8&search=${encodeURIComponent(hex)}`,
              controller.signal,
            ),
            getConsoleSandboxList(
              `cursor=&limit=8&prefix=${encodeURIComponent(trimmed)}`,
              controller.signal,
            ),
          ]);
          if (controller.signal.aborted || seq !== searchSeqRef.current) return;

          const idUnsupported = idRes.status === 'rejected' && isSearchUnsupported(idRes.reason);
          const idRejected = idRes.status === 'rejected' && !idUnsupported;
          const prefixRejected = prefixRes.status === 'rejected';
          if (prefixRejected && (idRejected || idUnsupported)) {
            throw prefixRes.reason;
          }
          if (idRejected && idRes.status === 'rejected' && prefixRes.status === 'fulfilled' && prefixRes.value.sandboxes.length === 0) {
            throw idRes.reason;
          }

          const byId = new Map<string, Sandbox>();
          const ingest = (listRes: PromiseSettledResult<Awaited<ReturnType<typeof getConsoleSandboxList>>>) => {
            if (listRes.status !== 'fulfilled') return;
            const rows =
              listRes.value.mode === 'sampled'
                ? listRes.value.sandboxes.filter((sbx) => matchesSandboxLocally(sbx, trimmed))
                : listRes.value.sandboxes;
            if (listRes.value.mode === 'sampled') sampled = true;
            for (const sbx of rows) {
              if (!byId.has(sbx.id)) byId.set(sbx.id, sbx);
            }
          };
          ingest(idRes);
          ingest(prefixRes);
          merged = Array.from(byId.values()).slice(0, 8);
        } else {
          const res = await getConsoleSandboxList(
            `cursor=&limit=8&prefix=${encodeURIComponent(trimmed)}`,
            controller.signal,
          );
          if (controller.signal.aborted || seq !== searchSeqRef.current) return;
          sampled = res.mode === 'sampled';
          const rows = sampled
            ? res.sandboxes.filter((sbx) => matchesSandboxLocally(sbx, trimmed))
            : res.sandboxes;
          merged = rows.slice(0, 8);
        }
        if (controller.signal.aborted || seq !== searchSeqRef.current) return;
        setSandboxResults(merged);
        setSandboxResultsSampled(sampled);
        setSandboxSearchError(null);
      } catch (err) {
        if (controller.signal.aborted || seq !== searchSeqRef.current) return;
        setSandboxResults([]);
        setSandboxResultsSampled(false);
        setSandboxSearchError(err instanceof Error ? err.message : 'Sandbox search failed');
      } finally {
        if (!controller.signal.aborted && seq === searchSeqRef.current) {
          setSearchingSandboxes(false);
        }
      }
    }, SANDBOX_SEARCH_DEBOUNCE_MS);

    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [open, query, searchRetryNonce]);

  const results = useMemo<PaletteItem[]>(() => {
    const trimmed = query.trim();
    const needle = trimmed.toLowerCase();
    const items: PaletteItem[] = [];

    const directSandbox = trimmed ? parseSandboxRef(trimmed) : null;
    if (directSandbox) {
      items.push({
        id: `direct-sbx-${directSandbox.publicId}`,
        group: 'Direct Jump',
        title: `Open sandbox ${trimmed}`,
        subtitle:
          directSandbox.publicId !== trimmed
            ? `Resolves to ${directSandbox.publicId}`
            : 'Jump directly to sandbox detail',
        badge: 'Direct',
        href: `/dashboard/sandboxes/${encodeURIComponent(directSandbox.publicId)}`,
        keywords: trimmed,
        icon: <IconArrowRight size={16} stroke={1.75} />,
      });
    }

    if (trimmed && OP_ID_PATTERN.test(trimmed)) {
      items.push({
        id: `direct-op-${trimmed}`,
        group: 'Direct Jump',
        title: `Open operation ${trimmed}`,
        subtitle: 'Inspect operation timeline and error details',
        badge: 'Operation',
        href: `/dashboard/operations?op=${encodeURIComponent(trimmed)}`,
        keywords: trimmed,
        icon: <IconActivity size={16} stroke={1.75} />,
      });
    }

    const matches = (haystack: string) => {
      if (!needle) return true;
      return haystack.toLowerCase().includes(needle);
    };

    const navMatches = NAV_ITEMS.filter((item) =>
      matches(`${item.title} ${item.subtitle ?? ''} ${item.keywords}`),
    );
    items.push(...navMatches);

    for (const sbx of sandboxResults) {
      const nodeName = sbx.active_node?.name || sbx.active_node_id || '';
      const stateLabel = sbx.lifecycle || sbx.status || 'unknown';
      const detailParts = [sbx.template, nodeName ? `node ${nodeName}` : null].filter(Boolean);
      items.push({
        id: `sbx-${sbx.id}`,
        group: 'Sandboxes',
        title: sbx.name ? `${sbx.name} (${sbx.id})` : sbx.id,
        subtitle: detailParts.length ? detailParts.join(' / ') : 'Sandbox instance',
        badge: stateLabel,
        href: `/dashboard/sandboxes/${encodeURIComponent(sbx.id)}`,
        keywords: `${sbx.id} ${sbx.name ?? ''}`,
        icon: <IconBox size={16} stroke={1.75} />,
      });
    }

    const nodeLimit = needle ? 6 : 3;
    let nodeCount = 0;
    for (const node of entities.nodes) {
      if (nodeCount >= nodeLimit) break;
      const haystack = `${node.id} ${node.name ?? ''} ${node.role} ${node.address ?? ''} ${node.instance_id ?? ''} ${node.node_group_id ?? ''}`;
      if (!matches(haystack)) continue;
      nodeCount += 1;
      const subtitleParts = [node.role, node.instance_id || node.address || null, node.node_group_id || null].filter(Boolean);
      items.push({
        id: `node-${node.id}`,
        group: 'Nodes',
        title: node.name || node.id,
        subtitle: subtitleParts.join(' / '),
        badge: node.drain_phase ? `drain: ${node.drain_phase}` : node.cordoned ? 'cordoned' : node.role,
        href: `/dashboard/nodes/${encodeURIComponent(node.id)}`,
        keywords: haystack,
        icon: <IconServer2 size={16} stroke={1.75} />,
      });
    }

    const tplLimit = needle ? 6 : 3;
    let tplCount = 0;
    for (const tpl of entities.templates) {
      if (tplCount >= tplLimit) break;
      const haystack = `${tpl.name} ${tpl.runtime ?? ''} ${tpl.description ?? ''}`;
      if (!matches(haystack)) continue;
      tplCount += 1;
      items.push({
        id: `tpl-${tpl.name}`,
        group: 'Templates',
        title: tpl.name,
        subtitle: tpl.description || tpl.runtime || 'Template',
        badge: tpl.runtime || undefined,
        href: `/dashboard/templates/${encodeURIComponent(tpl.name)}`,
        keywords: haystack,
        icon: <IconLayersSubtract size={16} stroke={1.75} />,
      });
    }

    const orgLimit = needle ? 6 : 3;
    let orgCount = 0;
    for (const org of entities.orgs) {
      if (orgCount >= orgLimit) break;
      const haystack = `${org.name} ${org.slug} ${org.id}`;
      if (!matches(haystack)) continue;
      orgCount += 1;
      items.push({
        id: `org-${org.id}`,
        group: 'Organizations',
        title: org.name,
        subtitle: org.slug,
        href: `/dashboard/orgs/${encodeURIComponent(org.id)}`,
        keywords: haystack,
        icon: <IconBuilding size={16} stroke={1.75} />,
      });
    }

    return items;
  }, [query, entities, sandboxResults]);

  useEffect(() => {
    setActiveIndex(0);
  }, [query]);

  useEffect(() => {
    if (activeIndex >= results.length && results.length > 0) {
      setActiveIndex(results.length - 1);
    }
  }, [results.length, activeIndex]);

  useEffect(() => {
    const container = listRef.current;
    if (!container) return;
    const activeEl = container.querySelector<HTMLElement>(`[data-palette-idx="${activeIndex}"]`);
    activeEl?.scrollIntoView({ block: 'nearest' });
  }, [activeIndex]);

  const selectItem = (item: PaletteItem) => {
    onClose();
    setLocation(item.href);
  };

  const handleKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (results.length > 0) {
        setActiveIndex((prev) => (prev + 1) % results.length);
      }
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      if (results.length > 0) {
        setActiveIndex((prev) => (prev - 1 + results.length) % results.length);
      }
    } else if (e.key === 'Enter') {
      e.preventDefault();
      const target = results[activeIndex];
      if (target) selectItem(target);
    } else if (e.key === 'Escape') {
      e.preventDefault();
      onClose();
    }
  };

  const grouped = useMemo(() => {
    const map: Array<{ group: PaletteItem['group']; items: Array<{ item: PaletteItem; index: number }> }> = [];
    const byGroup = new Map<PaletteItem['group'], Array<{ item: PaletteItem; index: number }>>();
    results.forEach((item, index) => {
      let bucket = byGroup.get(item.group);
      if (!bucket) {
        bucket = [];
        byGroup.set(item.group, bucket);
        map.push({ group: item.group, items: bucket });
      }
      bucket.push({ item, index });
    });
    return map;
  }, [results]);

  return (
    <Modal
      open={open}
      onCancel={onClose}
      footer={null}
      closable={false}
      width={600}
      centered={false}
      style={{ top: 72 }}
      styles={{ body: { padding: 0 } }}
      destroyOnHidden
    >
      <div
        style={{
          display: 'flex',
          flexDirection: 'column',
          backgroundColor: 'var(--bg-raised)',
          borderRadius: 'var(--radius-xl)',
          overflow: 'hidden',
        }}
      >
        <div
          style={{
            display: 'flex',
            alignItems: 'center',
            gap: 10,
            paddingTop: 12,
            paddingBottom: 12,
            paddingLeft: 16,
            paddingRight: 16,
            borderBottom: '1px solid var(--border-soft)',
          }}
        >
          <span style={{ display: 'inline-flex', color: 'var(--fg-tertiary)', flexShrink: 0 }} aria-hidden="true">
            <IconSearch size={18} stroke={1.75} />
          </span>
          <input
            ref={inputRef}
            type="text"
            role="combobox"
            aria-expanded={open}
            aria-controls={listboxId}
            aria-autocomplete="list"
            aria-activedescendant={
              results.length > 0 && activeIndex >= 0 && activeIndex < results.length
                ? optionId(activeIndex)
                : undefined
            }
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={handleKeyDown}
            placeholder="Jump to sandbox, node, template, organization, or page..."
            aria-label="Quick jump search"
            style={{
              flex: 1,
              minWidth: 0,
              height: 32,
              border: '1px solid transparent',
              borderRadius: 'var(--radius-md)',
              backgroundColor: 'transparent',
              color: 'var(--fg-primary)',
              fontFamily: 'var(--font-sans)',
              fontSize: 14,
              outline: 'none',
            }}
          />
          {(searchingSandboxes || loadingEntities) && (
            <span style={{ fontSize: 11.5, color: 'var(--fg-tertiary)', flexShrink: 0 }}>
              {searchingSandboxes ? 'Searching sandboxes...' : 'Syncing...'}
            </span>
          )}
          <kbd className="space-kbd">ESC</kbd>
        </div>

        <div
          ref={listRef}
          id={listboxId}
          role="listbox"
          aria-label="Quick jump results"
          style={{
            maxHeight: 420,
            overflowY: 'auto',
            paddingTop: 8,
            paddingBottom: 8,
            paddingLeft: 8,
            paddingRight: 8,
          }}
        >
          {query.trim().length < 2 && (
            <div
              style={{
                paddingTop: 6,
                paddingBottom: 8,
                paddingLeft: 10,
                paddingRight: 10,
                fontSize: 12,
                color: 'var(--fg-tertiary)',
              }}
            >
              Type 2+ chars to search sandboxes server-side, or paste sbx_ / op_ ID
            </div>
          )}
          {entityLoadErrors.length > 0 && !loadingEntities && (
            <div
              role="alert"
              style={{
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'space-between',
                gap: 10,
                marginBottom: 8,
                paddingTop: 8,
                paddingBottom: 8,
                paddingLeft: 10,
                paddingRight: 10,
                borderRadius: 'var(--radius-md)',
                border: '1px solid var(--status-warning-border)',
                backgroundColor: 'var(--status-warning-bg)',
                color: 'var(--status-warning-fg)',
                fontSize: 12.5,
              }}
            >
              <span style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis' }}>
                Could not load {entityLoadErrors.join(', ')} for quick search.
              </span>
              <button
                type="button"
                onClick={() => setEntityRetryNonce((n) => n + 1)}
                style={{
                  flexShrink: 0,
                  border: '1px solid var(--status-warning-border)',
                  borderRadius: 'var(--radius-sm)',
                  backgroundColor: 'var(--bg-surface)',
                  color: 'var(--fg-primary)',
                  fontSize: 12,
                  fontWeight: 'var(--fw-medium)',
                  paddingTop: 3,
                  paddingBottom: 3,
                  paddingLeft: 8,
                  paddingRight: 8,
                  cursor: 'pointer',
                  fontFamily: 'var(--font-sans)',
                }}
              >
                Retry
              </button>
            </div>
          )}
          {sandboxResultsSampled && !searchingSandboxes && query.trim().length >= 2 && (
            <div
              style={{
                paddingTop: 4,
                paddingBottom: 6,
                paddingLeft: 10,
                paddingRight: 10,
                fontSize: 12,
                color: 'var(--fg-tertiary)',
              }}
            >
              Sandbox search coverage is limited to the newest API sample on this cluster.
            </div>
          )}
          {sandboxSearchError && !searchingSandboxes && (
            <div
              role="alert"
              style={{
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'space-between',
                gap: 10,
                marginBottom: 8,
                paddingTop: 8,
                paddingBottom: 8,
                paddingLeft: 10,
                paddingRight: 10,
                borderRadius: 'var(--radius-md)',
                border: '1px solid var(--status-danger-border)',
                backgroundColor: 'var(--status-danger-bg)',
                color: 'var(--status-danger-fg)',
                fontSize: 12.5,
              }}
            >
              <span style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis' }}>
                Sandbox search failed: {sandboxSearchError}
              </span>
              <button
                type="button"
                onClick={() => setSearchRetryNonce((n) => n + 1)}
                style={{
                  flexShrink: 0,
                  border: '1px solid var(--status-danger-border)',
                  borderRadius: 'var(--radius-sm)',
                  backgroundColor: 'var(--bg-surface)',
                  color: 'var(--fg-primary)',
                  fontSize: 12,
                  fontWeight: 'var(--fw-medium)',
                  paddingTop: 3,
                  paddingBottom: 3,
                  paddingLeft: 8,
                  paddingRight: 8,
                  cursor: 'pointer',
                  fontFamily: 'var(--font-sans)',
                }}
              >
                Retry
              </button>
            </div>
          )}
          {grouped.length === 0 ? (
            <div
              style={{
                paddingTop: 32,
                paddingBottom: 32,
                textAlign: 'center',
                color: 'var(--fg-secondary)',
                fontSize: 13.5,
              }}
            >
              {searchingSandboxes
                ? `Searching sandboxes for "${query.trim()}"...`
                : sandboxSearchError
                  ? `Could not search sandboxes for "${query.trim()}". Use Retry above to try again.`
                  : `No matching pages or fleet resources for "${query.trim()}".`}
            </div>
          ) : (
            grouped.map(({ group, items }) => (
              <div key={group} style={{ marginBottom: 8 }}>
                <div
                  style={{
                    paddingTop: 6,
                    paddingBottom: 4,
                    paddingLeft: 10,
                    paddingRight: 10,
                    fontSize: 11,
                    fontWeight: 'var(--fw-medium)',
                    color: 'var(--fg-tertiary)',
                    letterSpacing: '0.01em',
                  }}
                >
                  {group}
                </div>
                {items.map(({ item, index }) => {
                  const active = index === activeIndex;
                  return (
                    <button
                      key={item.id}
                      id={optionId(index)}
                      type="button"
                      role="option"
                      aria-selected={active}
                      data-palette-idx={index}
                      onMouseEnter={() => setActiveIndex(index)}
                      onClick={() => selectItem(item)}
                      style={{
                        width: '100%',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between',
                        gap: 12,
                        paddingTop: 8,
                        paddingBottom: 8,
                        paddingLeft: 10,
                        paddingRight: 10,
                        border: 'none',
                        borderRadius: 'var(--radius-md)',
                        backgroundColor: active ? 'var(--accent-soft)' : 'transparent',
                        color: active ? 'var(--accent-strong)' : 'var(--fg-primary)',
                        cursor: 'pointer',
                        textAlign: 'left',
                        fontFamily: 'var(--font-sans)',
                        transition: 'background-color 120ms var(--respond), color 120ms var(--respond)',
                      }}
                    >
                      <span style={{ display: 'flex', alignItems: 'center', gap: 10, minWidth: 0, flex: 1 }}>
                        <span
                          style={{
                            display: 'inline-flex',
                            alignItems: 'center',
                            color: active ? 'var(--accent-strong)' : 'var(--fg-tertiary)',
                            flexShrink: 0,
                          }}
                          aria-hidden="true"
                        >
                          {item.icon}
                        </span>
                        <span style={{ display: 'flex', flexDirection: 'column', minWidth: 0 }}>
                          <span
                            style={{
                              fontSize: 13.5,
                              fontWeight: 'var(--fw-medium)',
                              whiteSpace: 'nowrap',
                              overflow: 'hidden',
                              textOverflow: 'ellipsis',
                            }}
                          >
                            {item.title}
                          </span>
                          {item.subtitle && (
                            <span
                              style={{
                                fontSize: 12,
                                color: active ? 'var(--fg-secondary)' : 'var(--fg-tertiary)',
                                whiteSpace: 'nowrap',
                                overflow: 'hidden',
                                textOverflow: 'ellipsis',
                              }}
                            >
                              {item.subtitle}
                            </span>
                          )}
                        </span>
                      </span>
                      <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8, flexShrink: 0 }}>
                        {item.badge && (
                          <span
                            className="space-mono"
                            style={{
                              fontSize: 11,
                              paddingTop: 2,
                              paddingBottom: 2,
                              paddingLeft: 7,
                              paddingRight: 7,
                              borderRadius: 'var(--radius-pill)',
                              border: '1px solid var(--border-base)',
                              backgroundColor: 'var(--bg-subtle)',
                              color: 'var(--fg-secondary)',
                            }}
                          >
                            {item.badge}
                          </span>
                        )}
                        {active && (
                          <span style={{ display: 'inline-flex', color: 'var(--accent-strong)' }} aria-hidden="true">
                            <IconCornerDownLeft size={14} stroke={1.75} />
                          </span>
                        )}
                      </span>
                    </button>
                  );
                })}
              </div>
            ))
          )}
        </div>

        <div
          style={{
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
            gap: 12,
            paddingTop: 8,
            paddingBottom: 8,
            paddingLeft: 16,
            paddingRight: 16,
            borderTop: '1px solid var(--border-soft)',
            backgroundColor: 'var(--bg-subtle)',
            fontSize: 11.5,
            color: 'var(--fg-tertiary)',
          }}
        >
          <span>Use Up and Down arrows to navigate, Enter to open.</span>
          <span className="space-mono">sbx_... or op_... for direct jump</span>
        </div>
      </div>
    </Modal>
  );
}
