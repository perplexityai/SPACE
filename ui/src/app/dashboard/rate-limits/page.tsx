import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import {
  Alert, App, Button, Flex, Input, Modal, Space, Table, Tooltip, Typography, theme,
} from 'antd';
import {
  IconArrowBackUp, IconCode, IconMinus, IconPlus, IconRefresh, IconSearch,
} from '@tabler/icons-react';

import { PageHeader, SectionPanel, StatusPill, stackColumns } from '@/components/ui-primitives';
import { useRecordPage } from '@/components/responsive-records';
import { ApiError, adminApi } from '@/lib/api';
import { useAuth } from '@/lib/auth';
import {
  type Limits, type StoredLimits, MIN_RPS, limitChanges, limitsDocument, limitsUpdate,
  loadLimits, publicRoutes, repairError, requestGenerations, validRate,
} from '@/lib/rate-limits';
import styles from './rates.module.css';

const { Text } = Typography;
const endpoint = '/v1/rate-limits';

function revealRoute(control: HTMLElement) {
  const row = control.closest<HTMLElement>('tr, .space-mobile-row');
  if (!row?.closest(`.${styles.routes}`)) return;
  // The visual viewport can be shorter than the layout viewport while typing.
  const padding = getComputedStyle(document.documentElement);
  const viewport = window.visualViewport;
  const top = Math.max(viewport?.offsetTop ?? 0, parseFloat(padding.scrollPaddingTop) || 0);
  const bottom = Math.min(
    (viewport?.offsetTop ?? 0) + (viewport?.height ?? window.innerHeight),
    window.innerHeight - (parseFloat(padding.scrollPaddingBottom) || 0),
  );
  const rect = (row.offsetHeight <= bottom - top ? row : control).getBoundingClientRect();
  if (rect.top < top) window.scrollBy(0, rect.top - top);
  else if (rect.bottom > bottom) window.scrollBy(0, rect.bottom - bottom);
}

function RouteName({ route }: { route: string }) {
  if (route === 'default') return <Text strong>Default per route</Text>;
  const at = route.indexOf(' ');
  if (at < 1) return <code>{route}</code>;
  return (
    <Flex align="center" gap={12} className="space-route-name">
      <Text code style={{ minWidth: 60 }}>{route.slice(0, at)}</Text>
      <code style={{ overflowWrap: 'anywhere' }}>
        {route.slice(at + 1).split(/(?=\/)/).map((segment, index) => (
          <span key={index}><wbr />{segment}</span>
        ))}
      </code>
    </Flex>
  );
}

function RateField({ route, value, onEdit, disabled }: {
  route: string; value: string; onEdit: (value: string) => void; disabled: boolean;
}) {
  const valid = validRate(value);
  const step = (delta: number) => onEdit(String(Math.max(MIN_RPS, Number(value) + delta)));
  return (
    <Flex vertical gap={4}>
      <Space.Compact className={styles.stepper} style={{ width: 158 }}>
        <Button aria-label={`Decrease ${route}`} icon={<IconMinus size={14} stroke={1.75} />}
          disabled={disabled || !valid || Number(value) <= MIN_RPS} onClick={() => step(-1)} />
        <Input aria-label={`RPS for ${route}`} inputMode="decimal" value={value}
          disabled={disabled} status={valid ? undefined : 'error'} aria-invalid={!valid}
          style={{ textAlign: 'center', fontVariantNumeric: 'tabular-nums' }}
          onFocus={event => event.target.select()} onChange={event => onEdit(event.target.value)} />
        <Button aria-label={`Increase ${route}`} icon={<IconPlus size={14} stroke={1.75} />}
          disabled={disabled || !valid} onClick={() => step(1)} />
      </Space.Compact>
      {!valid && <Text type="danger">Enter at least {MIN_RPS} RPS</Text>}
    </Flex>
  );
}

function Change({ route, saved, draft }: { route: string; saved: Limits; draft: Limits }) {
  if (!draft.has(route)) return <StatusPill tone="negative">{route === 'default' ? 'Reset' : 'Removed'}</StatusPill>;
  if (!saved.has(route)) return <StatusPill tone="positive">Added</StatusPill>;
  return <StatusPill tone="warning">Changed</StatusPill>;
}

export default function RateLimitsPage() {
  const { modal, message } = App.useApp();
  const { cluster } = useAuth();
  const { token } = theme.useToken();
  const [loaded, setLoaded] = useState<ReturnType<typeof loadLimits> | null>(null);
  const [replacement, setReplacement] = useState('');
  const [draft, setDraft] = useState<Limits>(new Map());
  const [catalog, setCatalog] = useState<string[] | null>(null);
  const [query, setQuery] = useState('');
  const [filter, setFilter] = useState('All routes');
  const [dialog, setDialog] = useState<'review' | 'json' | 'custom' | null>(null);
  const [custom, setCustom] = useState('');
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const generations = useRef(requestGenerations());
  const footer = useRef<HTMLDivElement>(null);

  function accept(body: StoredLimits) {
    const next = loadLimits(body);
    setLoaded(next);
    if (body.routes) setCatalog(body.routes);
    if (next.saved) setDraft(next.saved);
    else setReplacement(body.limits ?? '');
    setError(null);
  }

  function load() {
    const current = generations.current.start();
    setLoading(true);
    adminApi.get<StoredLimits>(endpoint)
      .then(body => {
        if (!current()) return;
        accept(body);
        if (body.routes) return;
        // An older API may serve this GET during a rolling upgrade. A newer
        // PUT response takes precedence over any fallback still in flight.
        setCatalog(null);
        fetch('/api/openapi.json', { cache: 'no-store', signal: AbortSignal.timeout(15000) })
          .then(response => {
            if (!response.ok) throw new Error();
            return response.json();
          })
          .then(publicRoutes)
          .catch(() => [])
          .then(routes => { if (current()) setCatalog(previous => previous ?? routes); });
      })
      .catch((err: unknown) => {
        if (!current()) return;
        // This reload superseded any in-flight legacy OpenAPI request.
        setCatalog(previous => previous ?? []);
        const reason = err instanceof Error ? err.message : 'Failed to load rate limits';
        setError(loaded ? `${reason}. Showing previously loaded limits and any unsaved edits.` : reason);
      })
      .finally(() => { if (current()) setLoading(false); });
  }

  useEffect(() => {
    load();
    const requests = generations.current;
    return () => requests.supersede();
  }, []);

  const busy = loading || saving;
  const stored = loaded?.stored;
  const repairing = loaded?.saved === null;
  const editing = !!stored && !repairing;
  const saved = loaded?.saved ?? new Map<string, string>();
  const changes = repairing ? [] : limitChanges(saved, draft);
  const dirty = repairing ? replacement !== stored?.limits : changes.length > 0;

  // The footer wraps with the draft status, actions and viewport. Reserve its
  // current height on the document scroller, not on the table's horizontal pane.
  useLayoutEffect(() => {
    const bar = footer.current;
    if (!bar) return;
    const root = document.documentElement;
    const previous = root.style.scrollPaddingBottom;
    const measure = () => {
      const height = getComputedStyle(bar).position === 'sticky' ? bar.offsetHeight : 0;
      root.style.scrollPaddingBottom = `${height + 8}px`;
      if (document.activeElement instanceof HTMLElement) revealRoute(document.activeElement);
    };
    const observer = new ResizeObserver(measure);
    observer.observe(bar);
    window.addEventListener('resize', measure);
    window.visualViewport?.addEventListener('resize', measure);
    measure();
    return () => {
      observer.disconnect();
      window.removeEventListener('resize', measure);
      window.visualViewport?.removeEventListener('resize', measure);
      root.style.scrollPaddingBottom = previous;
    };
  }, [editing, dirty]);
  const problem = repairing ? repairError(replacement) : null;
  const changed = new Set(changes);
  const valid = repairing ? !problem && dirty : Array.from(draft.values()).every(validRate);
  const fallback = String(stored?.default_rps ?? 1000);
  const defaultRate = draft.get('default') ?? fallback;
  const search = query.trim().toLowerCase();
  const allRoutes = Array.from(new Set([...saved.keys(), ...(catalog ?? []), ...draft.keys()]))
    .filter(key => key !== 'default');
  const routeCounts = {
    'All routes': allRoutes.length,
    Overrides: allRoutes.filter(key => draft.has(key) || saved.has(key)).length,
    'Using default': allRoutes.filter(key => !draft.has(key)).length,
    Pending: allRoutes.filter(key => changed.has(key)).length,
  } as const;
  const rows = allRoutes
    .filter(key => key.toLowerCase().includes(search))
    .filter(key => filter === 'All routes' || (filter === 'Pending'
      ? changed.has(key) : filter === 'Overrides' ? draft.has(key) || saved.has(key) : !draft.has(key)));

  const page = useRecordPage(rows, 'routes', { fixedSize: true });

  function showRoutes(view: string, search: string) {
    setQuery(search);
    setFilter(view);
    page.resetPage();
  }

  function edit(key: string, value?: string) {
    setDraft(previous => {
      const next = new Map(previous);
      if (value === undefined || (key === 'default' && !saved.has(key) && value === fallback)) next.delete(key);
      else next.set(key, value);
      return next;
    });
  }

  function discard() {
    setDraft(saved);
    if (filter === 'Pending') showRoutes('All routes', '');
  }

  function reload() {
    if (!dirty) return load();
    modal.confirm({
      title: 'Discard unsaved changes and reload?', okText: 'Discard and reload',
      onOk: () => { showRoutes('All routes', ''); load(); },
    });
  }

  async function save() {
    if (!loaded || !valid || busy) return;
    setSaving(true);
    try {
      const body = await adminApi.put<StoredLimits>(endpoint, limitsUpdate(loaded, repairing ? replacement : draft));
      accept(body);
      if (filter === 'Pending') showRoutes('All routes', '');
      message.success('Saved. API pod rotation requested.');
    } catch (err) {
      setError(err instanceof ApiError && err.status === 409
        ? `Another operator saved changes. Copy your draft${repairing ? '' : ' from View JSON'}, reload, then reapply your edits.`
        : err instanceof Error ? err.message : 'Failed to save rate limits');
    } finally {
      setDialog(null);
      setSaving(false);
    }
  }

  function rate(limits: Limits, key: string) {
    const value = limits.get(key) ?? limits.get('default') ?? fallback;
    return <Space>
      <Text style={{ fontVariantNumeric: 'tabular-nums' }}>{validRate(value) ? value : 'Invalid'}</Text>
      {!limits.has(key) && <Text type="secondary">{key === 'default' ? 'Built-in' : 'Default'}</Text>}
    </Space>;
  }

  const customKey = custom.trim();
  const customValid = /^(GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS|CONNECT|TRACE|_OTHER) \/[^\s?#]*$/.test(customKey);
  const routeColumn = {
    title: 'Method & route', key: 'route', render: (key: string) => <RouteName route={key} />,
  };
  const savedColumn = { title: 'Saved RPS', key: 'saved', width: 132, render: (key: string) => rate(saved, key) };
  const changeColumn = {
    title: 'Override', key: 'change', width: 108,
    render: (key: string) => changed.has(key) ? <Change route={key} saved={saved} draft={draft} /> : <Text type="secondary">-</Text>,
  };
  const undo = (key: string) => (
    <Button type="text" size="small" icon={<IconArrowBackUp size={14} stroke={1.75} aria-hidden />} disabled={busy} onClick={() => edit(key, saved.get(key))}>Undo</Button>
  );
  const removeOverride = (key: string) => (
    <Button size="small" type="text" disabled={busy} onClick={() => edit(key)}>
      Remove override
    </Button>
  );
  const viewTabs: Array<'All routes' | 'Overrides' | 'Using default' | 'Pending'> = [
    'All routes',
    'Overrides',
    'Using default',
    'Pending',
  ];
  return (
    <div className={styles.editor}>
      <PageHeader
        title="Rate Limits"
        subtitle="Each public route has a requests-per-second limit shared across the cluster."
        actions={
          <>
            {stored && !repairing && (
              <Button
                type="primary"
                icon={<IconPlus size={15} stroke={1.75} aria-hidden />}
                disabled={busy || !validRate(defaultRate)}
                onClick={() => { setCustom(''); setDialog('custom'); }}
              >
                Custom route
              </Button>
            )}
            {!repairing && (
              <Button
                icon={<IconCode size={15} stroke={1.75} aria-hidden />}
                disabled={!stored || !valid || busy}
                onClick={() => setDialog('json')}
              >
                View JSON
              </Button>
            )}
            <Tooltip title="Reload rate limits">
              <Button
                shape="circle"
                icon={<IconRefresh size={16} stroke={1.75} aria-hidden />}
                onClick={reload}
                loading={loading}
                disabled={saving}
                aria-label="Reload rate limits"
              />
            </Tooltip>
          </>
        }
      />

      <Flex vertical gap={16}>
        {error && <Alert type="error" showIcon title={error}
          action={!stored && <Button size="small" loading={loading} onClick={load}>Retry</Button>} />}

        {repairing && (
          <SectionPanel title="Repair rate limits">
            <Flex vertical gap={16}>
              <Alert type="warning" showIcon title="The saved rate limits are invalid."
                description="Correct the JSON below to reopen the route editor. Saving replaces the entire document." />
              <Flex vertical gap={6}>
                <Text strong><label htmlFor="limits-repair">Rate limits JSON</label></Text>
                <Input.TextArea id="limits-repair" aria-label="Repair rate limits" spellCheck={false}
                  aria-invalid={!!problem} aria-describedby="repair-status" status={problem ? 'error' : undefined}
                  style={{ fontFamily: token.fontFamilyCode }} autoSize={{ minRows: 6, maxRows: 18 }}
                  disabled={busy} value={replacement} onChange={event => setReplacement(event.target.value)} />
                <Text id="repair-status" type={problem ? 'danger' : 'secondary'}>{problem ?? 'Saving rotates the API pods.'}</Text>
              </Flex>
              <Flex justify="end" gap={12} wrap>
                {dirty && <Button disabled={busy} onClick={() => setReplacement(stored?.limits ?? '')}>Discard changes</Button>}
                <Button type="primary" disabled={!valid || busy} onClick={() => setDialog('review')}>Review repair</Button>
              </Flex>
            </Flex>
          </SectionPanel>
        )}

        {stored && !repairing && (
          <>
            <SectionPanel>
              <Flex justify="space-between" align="center" gap={12} wrap>
                <Flex vertical gap={2}>
                  <Text strong style={{ fontSize: 'var(--type-section)' }}>Default per route</Text>
                  <Text type="secondary" style={{ fontSize: 'var(--type-compact)' }}>Applies to every route without an override.</Text>
                </Flex>
                <Flex className={styles.defaults} align="center" gap={10} wrap>
                  {changes.includes('default') && undo('default')}
                  {draft.has('default') && (
                    <Button type="text" size="small" disabled={busy} onClick={() => edit('default')}>
                      Reset to {fallback}
                    </Button>
                  )}
                  <RateField route="default" value={defaultRate} disabled={busy} onEdit={v => edit('default', v)} />
                  <Text type="secondary" style={{ fontSize: 'var(--type-compact)' }}>RPS</Text>
                </Flex>
              </Flex>
            </SectionPanel>

            {catalog?.length === 0 && (
              <Alert type="warning" showIcon
                title="Route list unavailable. Saved limits are still editable. Add other routes by method and path." />
            )}

            <div>
              <div className="space-triage-tabs" role="group" aria-label="Filter rate limit routes">
                {viewTabs.map((tab) => (
                  <button
                    key={tab}
                    type="button"
                    aria-pressed={filter === tab}
                    className="space-triage-pill"
                    data-active={filter === tab ? 'true' : 'false'}
                    onClick={() => showRoutes(tab, query)}
                  >
                    <span>{tab}</span>
                    <span className="space-triage-count">{routeCounts[tab]}</span>
                  </button>
                ))}
              </div>

              <div className="space-filter-bar">
                <Input
                  prefix={<IconSearch size={14} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
                  allowClear
                  placeholder="Search by method or path"
                  aria-label="Search routes"
                  value={query}
                  onChange={e => showRoutes(filter, e.target.value)}
                  style={{ width: 320, maxWidth: '100%' }}
                />
                {search && (
                  <Button type="link" size="small" onClick={() => showRoutes(filter, '')}>
                    Clear search
                  </Button>
                )}
              </div>

              <section
                ref={page.results}
                tabIndex={-1}
                className={`space-panel ${styles.routes}`}
                aria-label="Route limits"
                onFocus={event => revealRoute(event.target)}
              >
                <div className={styles.table}>
                  <Table<string>
                    className="compact-table"
                    rowKey={key => key}
                    dataSource={page.rows}
                    loading={loading || catalog === null}
                    size="small"
                    scroll={{ x: 820 }}
                    pagination={false}
                    locale={{ emptyText: loading || catalog === null ? null : search ? 'No matching routes' : 'No routes in this view' }}
                    columns={[
                      routeColumn,
                      savedColumn,
                      {
                        title: 'Draft RPS',
                        key: 'draft',
                        width: 184,
                        render: key => draft.has(key)
                          ? <RateField route={key} value={draft.get(key)!} disabled={busy} onEdit={v => edit(key, v)} />
                          : rate(draft, key),
                      },
                      changeColumn,
                      {
                        title: '',
                        key: 'action',
                        align: 'right',
                        width: 150,
                        render: key => changed.has(key)
                          ? undo(key)
                          : draft.has(key)
                            ? removeOverride(key)
                            : (
                              <Button
                                size="small"
                                icon={<IconPlus size={13} stroke={1.75} aria-hidden />}
                                disabled={busy || !validRate(defaultRate)}
                                onClick={() => { edit(key, defaultRate); if (filter === 'Using default') showRoutes('Overrides', key); }}
                              >
                                Set limit
                              </Button>
                            ),
                      },
                    ]}
                  />
                </div>

                <div className={styles.cards}>
                  {rows.length === 0 ? (
                    <div className="space-table-empty">
                      {loading || catalog === null ? 'Loading routes…' : search ? 'No matching routes' : 'No routes in this view'}
                    </div>
                  ) : (
                    <div className="space-mobile-list">
                      {page.rows.map(key => (
                        <div key={key} className="space-mobile-row">
                          <div style={{ display: 'flex', alignItems: 'flex-start', justifyContent: 'space-between', gap: 8 }}>
                            <div style={{ minWidth: 0, flex: 1 }}>
                              <RouteName route={key} />
                            </div>
                            {changed.has(key) && <Change route={key} saved={saved} draft={draft} />}
                          </div>
                          <div className="space-mobile-row-meta" style={{ justifyContent: 'space-between' }}>
                            <span>Saved: {rate(saved, key)}</span>
                            {changed.has(key) && !draft.has(key) && (
                              <span role="status">After save: {rate(draft, key)} RPS</span>
                            )}
                            <div className={styles.actions}>
                              {draft.has(key) ? (
                                <RateField route={key} value={draft.get(key)!} disabled={busy} onEdit={v => edit(key, v)} />
                              ) : (
                                <Button
                                  size="small"
                                  icon={<IconPlus size={13} stroke={1.75} aria-hidden />}
                                  disabled={busy || !validRate(defaultRate)}
                                  onClick={() => { edit(key, defaultRate); if (filter === 'Using default') showRoutes('Overrides', key); }}
                                >
                                  Set limit
                                </Button>
                              )}
                              {changed.has(key)
                                ? undo(key)
                                : draft.has(key)
                                  ? removeOverride(key)
                                  : null}
                            </div>
                          </div>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
                {page.pager}
              </section>
            </div>

            <Text type="secondary" style={{ fontSize: 'var(--type-compact)', overflowWrap: 'anywhere' }}>
              {stored.updated_by
                ? `Last saved by ${stored.updated_by}${stored.updated_at ? ' · ' + new Date(stored.updated_at).toLocaleString() : ''}`
                : 'No limits saved yet'}
            </Text>

            <div ref={footer} className={`space-panel space-rate-footer ${styles.footer}`} data-dirty={dirty}>
              <Flex align="center" gap={12} wrap>
                <StatusPill tone={dirty ? 'warning' : 'neutral'}>
                  {dirty ? `${changes.length} unsaved change${changes.length === 1 ? '' : 's'}` : 'No unsaved changes'}
                </StatusPill>
                <Text type={valid ? 'secondary' : 'danger'} style={{ fontSize: 'var(--type-compact)' }}>
                  {valid ? 'Saving rotates the API pods.' : 'Fix invalid rates before saving.'}
                </Text>
              </Flex>
              <Space wrap>
                {dirty && <Button type="text" disabled={busy} onClick={discard}>Discard</Button>}
                {(dirty || stored.version) && (
                  <Button type={dirty ? 'primary' : 'default'} disabled={!valid || busy} onClick={() => setDialog('review')}>
                    {dirty ? 'Review changes' : 'Rotate API pods again'}
                  </Button>
                )}
              </Space>
            </div>
          </>
        )}
      </Flex>

      <Modal open={dialog === 'review'} width={840} title={repairing ? 'Replace the saved rate limits?' : dirty
        ? `Review ${changes.length} change${changes.length === 1 ? '' : 's'}` : 'Save again and retry rotation?'}
        onCancel={() => !saving && setDialog(null)} cancelText="Back to editing"
        okText="Save and rotate pods" onOk={save} confirmLoading={saving}
        cancelButtonProps={{ disabled: saving }} closable={!saving}>
        <Flex vertical gap={16}>
          <Text type="secondary">{cluster?.name} · Requests per second per route</Text>
          {repairing && <Typography.Paragraph>
            This replaces all saved limits. Routes without an override will use the default.
            <pre style={{ maxHeight: '40vh', overflow: 'auto' }}>{replacement}</pre>
          </Typography.Paragraph>}
          {!repairing && dirty && (
            <div style={{ maxHeight: 360, overflowY: 'auto' }}>
              <Table<string>
                className="compact-table space-stacked-table"
                size="small"
                dataSource={changes}
                rowKey={key => key}
                pagination={false}
                scroll={{ x: 560 }}
                columns={stackColumns<string>([routeColumn, changeColumn, savedColumn,
                  { title: 'After save', key: 'after', width: 116, render: key => rate(draft, key) }])}
              />
            </div>
          )}
          {changes.includes('default') && <Text>Every route without an override will use {defaultRate} RPS.</Text>}
          <Alert showIcon type="warning" title="Saving rotates the API pods."
            description="Each pod picks up the saved limits when it starts." />
        </Flex>
      </Modal>
      <Modal open={dialog === 'json'} title="Draft JSON" footer={null} onCancel={() => setDialog(null)}>
        {!repairing && valid && <Typography.Paragraph copyable={{ text: limitsDocument(draft) }}><pre style={{ maxHeight: '55vh', overflow: 'auto' }}>
          {JSON.stringify(JSON.parse(limitsDocument(draft)), null, 2)}
        </pre></Typography.Paragraph>}
      </Modal>
      <Modal open={dialog === 'custom'} title="Set a limit by route key" okText="Set limit"
        okButtonProps={{ disabled: !customValid || draft.has(customKey) }}
        onCancel={() => setDialog(null)} onOk={() => {
          edit(customKey, defaultRate);
          showRoutes('All routes', customKey);
          setDialog(null);
        }}>
        <Flex vertical gap={12}>
          <Text>Use the exact method and route template for a route not in the list.</Text>
          <Input aria-label="Route key" placeholder="POST /v2/sandboxes/{sandboxID}/connect"
            value={custom} onChange={e => setCustom(e.target.value)} />
          {customKey && (!customValid || draft.has(customKey)) && <Text type="danger">
            {draft.has(customKey) ? 'This route already has an override.' : 'Use METHOD /path without query parameters.'}
          </Text>}
        </Flex>
      </Modal>
    </div>
  );
}
