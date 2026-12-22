import { useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'wouter';
import {
  Alert,
  App,
  Button,
  Input,
  Select,
  Space,
  Spin,
  Table,
  Tooltip,
  Typography,
} from 'antd';
import {
  IconInfoCircle,
  IconRefresh,
  IconSearch,
  IconShieldCheck,
} from '@tabler/icons-react';
import type { ColumnsType } from 'antd/es/table';

import { PageHeader, SectionPanel, StatusPill } from '@/components/ui-primitives';
import { adminApi } from '@/lib/api';
import { tablePagination } from '@/lib/table-pagination';
import {
  credentialHostDecision,
  formatPolicyDestination,
  type CredentialHostDecision,
} from '@/lib/credential-rules';
import { parseSandboxRef, publicSandboxIdFromAny, sandboxLabelOrId } from '@/lib/sandbox-id';
import { parseSandboxListResponse } from '@/lib/sandbox-list';
import type {
  CredentialHeaderBindingV1,
  NetworkCredentialRuleV1,
  NetworkPolicyV1,
  Organization,
  Sandbox,
  Template,
} from '@/lib/types';

const { Text } = Typography;

const SANDBOX_PAGE_LIMIT = 100;
const ACTIVE_LIFECYCLES = 'started,paused,suspended';

type PolicySource = 'sandbox override' | 'template';
type CredentialRulesScope = 'templates' | 'sandboxes';

interface TemplateCredentialRuleRow {
  key: string;
  template: Template;
  policy: NetworkPolicyV1;
  rule: NetworkCredentialRuleV1;
  order: number;
  hostDecision: CredentialHostDecision;
}

interface SandboxCredentialRuleRow {
  key: string;
  sandbox: Sandbox;
  policy: NetworkPolicyV1;
  policySource: PolicySource;
  rule: NetworkCredentialRuleV1;
  order: number;
  hostDecision: CredentialHostDecision;
}

function effectivePolicy(sandbox: Sandbox): NetworkPolicyV1 | null {
  return (
    sandbox.effective_desired_network_policy ??
    sandbox.network_policy_override ??
    sandbox.template_network_policy ??
    sandbox.network_policy
  );
}

function policySource(sandbox: Sandbox): PolicySource {
  return sandbox.network_policy_override ? 'sandbox override' : 'template';
}

function referenceLabel(binding: CredentialHeaderBindingV1) {
  return (
    <Space key={`${binding.header_name}:${binding.credential_reference_id}`} size={4} wrap>
      <Text code className="space-mono">
        {binding.header_name}
      </Text>
      <Text type="secondary">from</Text>
      <Tooltip title={binding.credential_reference_id}>
        <Text className="space-mono" copyable={{ text: binding.credential_reference_id }}>
          {binding.credential_reference_id.slice(0, 8)}...
        </Text>
      </Tooltip>
    </Space>
  );
}

function decisionDescription(decision: CredentialHostDecision): string {
  switch (decision.reason) {
    case 'explicit_deny':
      return `deny rule ${formatPolicyDestination(decision.matched_destination!)}`;
    case 'explicit_allow':
      return `allow rule ${formatPolicyDestination(decision.matched_destination!)}`;
    case 'default_allow':
      return 'default allow';
    case 'default_deny':
      return 'default deny';
  }
}

function flattenTemplateRules(templates: Template[]): TemplateCredentialRuleRow[] {
  return templates.flatMap((template) => {
    const policy = template.network_policy;
    if (!policy) return [];
    return (policy.network_credential_rules ?? []).map((rule, index) => ({
      key: `tpl:${template.name}:${rule.rule_id}`,
      template,
      policy,
      rule,
      order: index + 1,
      hostDecision: credentialHostDecision(policy, rule.destination.exact_host),
    }));
  });
}

function flattenSandboxRules(sandboxes: Sandbox[]): SandboxCredentialRuleRow[] {
  return sandboxes.flatMap((sandbox) => {
    const policy = effectivePolicy(sandbox);
    if (!policy) return [];
    return (policy.network_credential_rules ?? []).map((rule, index) => ({
      key: `sbx:${sandbox.id}:${rule.rule_id}`,
      sandbox,
      policy,
      policySource: policySource(sandbox),
      rule,
      order: index + 1,
      hostDecision: credentialHostDecision(policy, rule.destination.exact_host),
    }));
  });
}

function mergeSandboxesById(existing: Sandbox[], incoming: Sandbox[]): Sandbox[] {
  const byId = new Map(existing.map((sbx) => [sbx.id, sbx]));
  for (const sbx of incoming) {
    byId.set(sbx.id, sbx);
  }
  return Array.from(byId.values());
}

export default function CredentialRulesPage({ embedded = false }: { embedded?: boolean }) {
  const { message } = App.useApp();
  const [scope, setScope] = useState<CredentialRulesScope>('templates');
  const [templates, setTemplates] = useState<Template[]>([]);
  const [templatesLoaded, setTemplatesLoaded] = useState(false);
  const [templatesError, setTemplatesError] = useState<string | null>(null);
  const [sandboxes, setSandboxes] = useState<Sandbox[]>([]);
  const [sandboxesLoaded, setSandboxesLoaded] = useState(false);
  const [sandboxesError, setSandboxesError] = useState<string | null>(null);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [sandboxListSampled, setSandboxListSampled] = useState(false);
  const [organizations, setOrganizations] = useState<Organization[]>([]);
  const [loadingInitial, setLoadingInitial] = useState(true);
  const [loadingMoreSandboxes, setLoadingMoreSandboxes] = useState(false);

  const [sandboxLookupInput, setSandboxLookupInput] = useState('');
  const [lookingUpSandbox, setLookingUpSandbox] = useState(false);
  const [lookedUpSandbox, setLookedUpSandbox] = useState<Sandbox | null>(null);
  const [lookupError, setLookupError] = useState<string | null>(null);

  const [query, setQuery] = useState('');
  const [decisionFilter, setDecisionFilter] = useState<'all' | 'allow' | 'deny'>('all');
  const [showEvaluationOrder, setShowEvaluationOrder] = useState(false);

  const loadRequest = useRef(0);
  const lookupRequest = useRef(0);
  const loadAbortRef = useRef<AbortController | null>(null);
  const loadMoreAbortRef = useRef<AbortController | null>(null);
  const lookupAbortRef = useRef<AbortController | null>(null);

  const loadInitial = () => {
    const requestId = ++loadRequest.current;
    loadAbortRef.current?.abort();
    loadMoreAbortRef.current?.abort();
    loadMoreAbortRef.current = null;
    const controller = new AbortController();
    loadAbortRef.current = controller;
    setLoadingInitial(true);
    setLoadingMoreSandboxes(false);
    const params = new URLSearchParams({
      cursor: '',
      limit: String(SANDBOX_PAGE_LIMIT),
      lifecycle: ACTIVE_LIFECYCLES,
    });
    Promise.allSettled([
      adminApi.get<Template[]>('/v1/templates', { signal: controller.signal }),
      adminApi.get<unknown>(`/v1/sandboxes?${params.toString()}`, { signal: controller.signal }),
      adminApi.get<Organization[]>('/v1/orgs', { signal: controller.signal }),
    ])
      .then(([templatesRes, sandboxesRes, orgsRes]) => {
        if (controller.signal.aborted || requestId !== loadRequest.current) return;

        if (templatesRes.status === 'fulfilled') {
          setTemplates(templatesRes.value);
          setTemplatesLoaded(true);
          setTemplatesError(null);
        } else {
          setTemplatesError(
            templatesRes.reason instanceof Error
              ? templatesRes.reason.message
              : 'Failed to load template credential rules',
          );
        }

        if (sandboxesRes.status === 'fulfilled') {
          try {
            const parsed = parseSandboxListResponse(sandboxesRes.value);
            setSandboxes(parsed.sandboxes);
            setNextCursor(parsed.mode === 'paged' ? parsed.nextCursor : null);
            setSandboxListSampled(parsed.mode === 'sampled');
            setSandboxesLoaded(true);
            setSandboxesError(null);
          } catch (parseError: unknown) {
            setSandboxesError(
              parseError instanceof Error ? parseError.message : 'Failed to parse sandbox list response',
            );
          }
        } else {
          setSandboxesError(
            sandboxesRes.reason instanceof Error
              ? sandboxesRes.reason.message
              : 'Failed to load active sandboxes',
          );
        }

        if (orgsRes.status === 'fulfilled') {
          setOrganizations(orgsRes.value);
        }
      })
      .finally(() => {
        if (loadAbortRef.current === controller) loadAbortRef.current = null;
        if (!controller.signal.aborted && requestId === loadRequest.current) setLoadingInitial(false);
      });
  };

  useEffect(() => {
    loadInitial();
    return () => {
      loadRequest.current += 1;
      lookupRequest.current += 1;
      loadAbortRef.current?.abort();
      loadAbortRef.current = null;
      loadMoreAbortRef.current?.abort();
      loadMoreAbortRef.current = null;
      lookupAbortRef.current?.abort();
      lookupAbortRef.current = null;
    };
  }, []);

  const handleLoadNextSandboxes = async () => {
    if (!nextCursor || loadingMoreSandboxes || loadingInitial) return;
    const requestId = loadRequest.current;
    loadMoreAbortRef.current?.abort();
    const controller = new AbortController();
    loadMoreAbortRef.current = controller;
    setLoadingMoreSandboxes(true);
    try {
      const params = new URLSearchParams({
        cursor: nextCursor,
        limit: String(SANDBOX_PAGE_LIMIT),
        lifecycle: ACTIVE_LIFECYCLES,
      });
      const raw = await adminApi.get<unknown>(`/v1/sandboxes?${params.toString()}`, {
        signal: controller.signal,
      });
      if (controller.signal.aborted || requestId !== loadRequest.current) return;
      const parsed = parseSandboxListResponse(raw);
      if (parsed.mode === 'sampled') {
        throw new Error('API answered in an older format without cursor support; retry to load the next page');
      }
      setSandboxes((prev) => mergeSandboxesById(prev, parsed.sandboxes));
      setNextCursor(parsed.nextCursor);
    } catch (error: unknown) {
      if (controller.signal.aborted || requestId !== loadRequest.current) return;
      message.error(error instanceof Error ? error.message : 'Failed to load next sandboxes');
    } finally {
      if (loadMoreAbortRef.current === controller) loadMoreAbortRef.current = null;
      if (!controller.signal.aborted && requestId === loadRequest.current) {
        setLoadingMoreSandboxes(false);
      }
    }
  };

  const handleInspectSandbox = async () => {
    const raw = sandboxLookupInput.trim();
    const requestId = ++lookupRequest.current;
    lookupAbortRef.current?.abort();
    lookupAbortRef.current = null;
    if (!raw) {
      setLookingUpSandbox(false);
      setLookedUpSandbox(null);
      setLookupError(null);
      return;
    }
    const ref = parseSandboxRef(raw);
    const idForApi = ref ? ref.publicId : raw;
    const controller = new AbortController();
    lookupAbortRef.current = controller;
    setLookingUpSandbox(true);
    setLookupError(null);
    try {
      const found = await adminApi.get<Sandbox>(`/v1/sandboxes/${encodeURIComponent(idForApi)}`, {
        signal: controller.signal,
      });
      if (controller.signal.aborted || requestId !== lookupRequest.current) return;
      setLookedUpSandbox(found);
      setSandboxes((prev) => mergeSandboxesById(prev, [found]));
      setScope('sandboxes');
      setQuery(publicSandboxIdFromAny(found.id));
    } catch (error: unknown) {
      if (controller.signal.aborted || requestId !== lookupRequest.current) return;
      setLookedUpSandbox(null);
      setLookupError(error instanceof Error ? error.message : `Could not inspect sandbox ${raw}`);
    } finally {
      if (lookupAbortRef.current === controller) lookupAbortRef.current = null;
      if (!controller.signal.aborted && requestId === lookupRequest.current) {
        setLookingUpSandbox(false);
      }
    }
  };

  const organizationNames = useMemo(
    () => new Map(organizations.map((organization) => [organization.id, organization.name])),
    [organizations],
  );
  const ruleOwner = (row: TemplateCredentialRuleRow | SandboxCredentialRuleRow) => {
    const id = 'template' in row ? row.template.org_id : row.sandbox.org_id;
    if (!id) return 'template' in row ? 'Global template' : 'No organization';
    return organizationNames.get(id) ?? id;
  };

  const templateRows = useMemo(() => flattenTemplateRules(templates), [templates]);
  const sandboxRows = useMemo(() => flattenSandboxRules(sandboxes), [sandboxes]);

  const filteredTemplateRows = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return templateRows.filter((row) => {
      if (decisionFilter !== 'all' && row.hostDecision.action !== decisionFilter) return false;
      if (!needle) return true;
      return [
        row.template.name,
        row.template.org_id ? organizationNames.get(row.template.org_id) : null,
        row.template.org_id,
        row.rule.rule_id,
        row.rule.destination.exact_host,
        ...row.rule.credential_header_bindings.flatMap((binding) => [
          binding.header_name,
          binding.credential_reference_id,
        ]),
      ].some((value) => value?.toLowerCase().includes(needle));
    });
  }, [decisionFilter, organizationNames, query, templateRows]);

  const filteredSandboxRows = useMemo(() => {
    const needle = query.trim().toLowerCase();
    const sandboxRef = parseSandboxRef(query);
    return sandboxRows.filter((row) => {
      if (decisionFilter !== 'all' && row.hostDecision.action !== decisionFilter) return false;
      if (!needle) return true;
      if (sandboxRef && publicSandboxIdFromAny(row.sandbox.id) === sandboxRef.publicId) return true;
      return [
        row.sandbox.name,
        row.sandbox.id,
        row.sandbox.org_id ? organizationNames.get(row.sandbox.org_id) : null,
        row.sandbox.org_id,
        row.rule.rule_id,
        row.rule.destination.exact_host,
        ...row.rule.credential_header_bindings.flatMap((binding) => [
          binding.header_name,
          binding.credential_reference_id,
        ]),
      ].some((value) => value?.toLowerCase().includes(needle));
    });
  }, [decisionFilter, organizationNames, query, sandboxRows]);

  const templatesWithRulesCount = useMemo(
    () => new Set(templateRows.map((row) => row.template.name)).size,
    [templateRows],
  );
  const sandboxesWithRulesCount = useMemo(
    () => new Set(sandboxRows.map((row) => row.sandbox.id)).size,
    [sandboxRows],
  );
  const blockedCount = useMemo(() => {
    const rows = scope === 'templates' ? templateRows : sandboxRows;
    return rows.filter((row) => row.hostDecision.action === 'deny').length;
  }, [scope, templateRows, sandboxRows]);

  const sharedRuleColumns = <T extends {
    rule: NetworkCredentialRuleV1;
    order: number;
    policy: NetworkPolicyV1;
    hostDecision: CredentialHostDecision;
  }>(): ColumnsType<T> => [
    {
      title: 'Order',
      dataIndex: 'order',
      width: 94,
      render: (order: number, row) => (
        <Space orientation="vertical" size={2}>
          <Tooltip title="For overlapping rules, the first matching rule wins for each header name">
            <StatusPill tone="neutral">
              <span className="space-tabular">#{order}</span>
            </StatusPill>
          </Tooltip>
          <Text type="secondary" className="space-mono" ellipsis={{ tooltip: row.rule.rule_id }} style={{ maxWidth: 80, fontSize: 'var(--type-caption)' }}>
            {row.rule.rule_id}
          </Text>
        </Space>
      ),
    },
    {
      title: 'Credential match',
      key: 'destination',
      width: 210,
      render: (_, row) => (
        <Space orientation="vertical" size={4}>
          <Text strong code className="space-mono">
            {row.rule.destination.exact_host}:{row.rule.destination.port ?? 443}
          </Text>
          <Text type="secondary" style={{ fontSize: 'var(--type-compact)' }}>
            {row.rule.destination.path_prefix ?? 'all safe paths'}
          </Text>
          <Space size={4} wrap>
            {row.rule.supported_http_methods.map((method) => (
              <StatusPill key={method} tone="info">
                <span className="space-mono">{method}</span>
              </StatusPill>
            ))}
          </Space>
        </Space>
      ),
    },
    {
      title: 'Injected headers',
      key: 'credentials',
      width: 188,
      render: (_, row) => (
        <Space orientation="vertical" size={4}>
          {row.rule.credential_header_bindings.map(referenceLabel)}
        </Space>
      ),
    },
    {
      title: 'Network policy',
      key: 'decision',
      width: 175,
      render: (_, row) => (
        <Space orientation="vertical" size={2}>
          <StatusPill tone={row.hostDecision.action === 'allow' ? 'positive' : 'negative'}>
            {row.hostDecision.action.toUpperCase()}
          </StatusPill>
          <Text style={{ fontSize: 'var(--type-compact)' }}>{decisionDescription(row.hostDecision)}</Text>
          <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>
            TLS interception {row.policy.tls_interception === 'on' ? 'on' : 'off'}
          </Text>
        </Space>
      ),
    },
  ];

  const templateColumns: ColumnsType<TemplateCredentialRuleRow> = [
    {
      title: 'Template',
      key: 'template',
      fixed: 'left',
      width: 175,
      render: (_, row) => (
        <Space orientation="vertical" size={2}>
          <Link href={`/dashboard/templates/${encodeURIComponent(row.template.name)}`} style={{ fontWeight: 500 }}>
            {row.template.name}
          </Link>
          <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>
            {ruleOwner(row)}
          </Text>
        </Space>
      ),
    },
    ...sharedRuleColumns<TemplateCredentialRuleRow>(),
    {
      title: 'Policy state',
      key: 'state',
      width: 146,
      render: (_, row) => (
        <Space orientation="vertical" size={2}>
          <StatusPill tone="neutral">{row.template.desired_state}</StatusPill>
          <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>
            desired {row.template.network_policy_generation ?? '-'} / observed{' '}
            {row.template.network_policy_status?.observed_generation ?? '-'}
          </Text>
        </Space>
      ),
    },
  ];

  const sandboxColumns: ColumnsType<SandboxCredentialRuleRow> = [
    {
      title: 'Sandbox',
      key: 'sandbox',
      fixed: 'left',
      width: 175,
      render: (_, row) => (
        <Space orientation="vertical" size={0}>
          <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(row.sandbox.id)}`}>
            {row.sandbox.name || sandboxLabelOrId(row.sandbox.id)}
          </Link>
          <Text
            type="secondary"
            className="space-mono"
            style={{ fontSize: 'var(--type-caption)' }}
            copyable={{ text: publicSandboxIdFromAny(row.sandbox.id) }}
          >
            {sandboxLabelOrId(row.sandbox.id)}
          </Text>
          <Text type="secondary" style={{ fontSize: 'var(--type-caption)' }}>
            {ruleOwner(row)}
          </Text>
        </Space>
      ),
    },
    ...sharedRuleColumns<SandboxCredentialRuleRow>(),
    {
      title: 'Policy state',
      key: 'state',
      width: 146,
      render: (_, row) => (
        <Space orientation="vertical" size={2}>
          <StatusPill tone={row.policySource === 'sandbox override' ? 'info' : 'neutral'}>
            {row.policySource}
          </StatusPill>
          <Text type="secondary" className="space-tabular" style={{ fontSize: 'var(--type-caption)' }}>
            desired {row.sandbox.network_policy_generation ?? '-'} / observed{' '}
            {row.sandbox.network_policy_status?.observed_generation ?? '-'}
          </Text>
        </Space>
      ),
    },
  ];

  const refresh = (
    <Tooltip title="Refresh credential rules">
      <Button
        shape="circle"
        icon={<IconRefresh size={16} stroke={1.75} />}
        onClick={loadInitial}
        loading={loadingInitial}
        aria-label="Refresh credential rules"
      />
    </Tooltip>
  );

  const mobileRows = scope === 'templates' ? filteredTemplateRows : filteredSandboxRows;
  const scopeLoaded = scope === 'templates' ? templatesLoaded : sandboxesLoaded;
  const evaluationOrderToggle = (
    <Button
      size="small"
      type={showEvaluationOrder ? 'default' : 'text'}
      icon={<IconInfoCircle size={15} stroke={1.75} />}
      onClick={() => setShowEvaluationOrder((v) => !v)}
      aria-expanded={showEvaluationOrder}
    >
      Evaluation order
    </Button>
  );

  const lookedUpRuleCount = lookedUpSandbox
    ? (effectivePolicy(lookedUpSandbox)?.network_credential_rules?.length ?? 0)
    : 0;

  return (
    <div className="space-credential-rules">
      {!embedded ? (
        <PageHeader
          title="Credential Rules"
          subtitle="Read-only credential references across templates and scanned active sandboxes."
          actions={
            <>
              {evaluationOrderToggle}
              {refresh}
            </>
          }
        />
      ) : null}

      {embedded && (
        <div className="space-rule-context">
          <span>Read-only credential references across templates and scanned active sandboxes.</span>
          {evaluationOrderToggle}
        </div>
      )}

      {showEvaluationOrder ? (
        <Alert
          type="info"
          showIcon
          icon={<IconShieldCheck size={18} stroke={1.75} />}
          closable={{ onClose: () => setShowEvaluationOrder(false) }}
          style={{ marginBottom: 14 }}
          title="Evaluation order"
          description={
            <Space orientation="vertical" size={2}>
              <Text>1. Platform and explicit network denies are evaluated before allows.</Text>
              <Text>2. Exact and wildcard domain rules are matched; wildcards cover subdomains, not the apex.</Text>
              <Text>3. The policy default applies when neither list matches.</Text>
              <Text>4. For an allowed HTTPS request, credential rules match exact host, port, path, and method. Earlier rules win per header name.</Text>
              <Text type="secondary">
                Resolved IP/CIDR rules and platform guardrails can still deny a host shown as allowed here.
              </Text>
            </Space>
          }
        />
      ) : null}

      <div className="space-triage-tabs" role="group" aria-label="Credential rule scope">
        <button
          type="button"
          aria-pressed={scope === 'templates'}
          className="space-triage-pill"
          data-active={scope === 'templates' ? 'true' : 'false'}
          onClick={() => setScope('templates')}
        >
          <span>Templates</span>
          <span className="space-triage-count">{templatesLoaded ? templateRows.length : '—'}</span>
        </button>
        <button
          type="button"
          aria-pressed={scope === 'sandboxes'}
          className="space-triage-pill"
          data-active={scope === 'sandboxes' ? 'true' : 'false'}
          onClick={() => setScope('sandboxes')}
        >
          <span>Active sandboxes</span>
          <span className="space-triage-count">{sandboxesLoaded ? sandboxRows.length : '—'}</span>
        </button>
      </div>

      <div className="space-rule-coverage">
        {scope === 'templates'
          ? templatesLoaded && `Rules on ${templatesWithRulesCount} of ${templates.length} templates`
          : sandboxesLoaded && `Rules on ${sandboxesWithRulesCount} of ${sandboxes.length} scanned sandboxes`}
        {scopeLoaded && (
          <button
            type="button"
            className="space-count-link"
            aria-pressed={decisionFilter === 'deny'}
            onClick={() => setDecisionFilter((prev) => (prev === 'deny' ? 'all' : 'deny'))}
          >
            {blockedCount} denied
          </button>
        )}
      </div>
      <div className="space-filter-bar space-rule-filters">
        <Input
          allowClear
          aria-label="Search credential rules"
          prefix={<IconSearch size={15} stroke={1.75} style={{ color: 'var(--fg-tertiary)' }} />}
          placeholder={
            scope === 'templates'
              ? 'Search templates, hosts or rules'
              : 'Search sandboxes, hosts or rules'
          }
          value={query}
          onChange={(event) => setQuery(event.target.value)}
          style={{ width: 350, maxWidth: '100%' }}
        />
        <Select
          value={decisionFilter}
          onChange={setDecisionFilter}
          style={{ width: 150 }}
          aria-label="Decision filter"
          options={[
            { value: 'all', label: 'All decisions' },
            { value: 'allow', label: 'Allowed hosts' },
            { value: 'deny', label: 'Denied hosts' },
          ]}
        />
        <details className="space-rule-lookup">
          <summary>Inspect a sandbox by ID</summary>
          <Space.Compact block>
            <Input
              allowClear
              placeholder="Sandbox ID (sbx_…)"
              value={sandboxLookupInput}
              onChange={(event) => {
                setSandboxLookupInput(event.target.value);
                if (!event.target.value) {
                  lookupRequest.current += 1;
                  setLookingUpSandbox(false);
                  setLookedUpSandbox(null);
                  setLookupError(null);
                }
              }}
              onPressEnter={() => void handleInspectSandbox()}
              aria-label="Inspect sandbox ID"
            />
            <Button
              loading={lookingUpSandbox}
              onClick={() => void handleInspectSandbox()}
            >
              Inspect
            </Button>
          </Space.Compact>
        </details>
      </div>

      {scope === 'templates' && templatesError ? (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 12 }}
          title={
            templatesLoaded
              ? `Could not refresh templates: ${templatesError}. Showing previously loaded template rules.`
              : `Could not load templates: ${templatesError}`
          }
          action={
            <Button size="small" onClick={loadInitial} loading={loadingInitial}>
              Retry
            </Button>
          }
        />
      ) : null}

      {scope === 'sandboxes' && sandboxesError ? (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 12 }}
          title={
            sandboxesLoaded
              ? `Could not refresh active sandboxes: ${sandboxesError}. Showing previously scanned sandboxes.`
              : `Could not load active sandboxes: ${sandboxesError}`
          }
          action={
            <Button size="small" onClick={loadInitial} loading={loadingInitial}>
              Retry
            </Button>
          }
        />
      ) : null}

      {lookupError ? (
        <Alert
          type="error"
          showIcon
          closable={{ onClose: () => setLookupError(null) }}
          style={{ marginBottom: 12 }}
          title={lookupError}
        />
      ) : null}

      {lookedUpSandbox ? (
        <Alert
          type={lookedUpRuleCount > 0 ? 'info' : 'warning'}
          showIcon
          closable={{
            onClose: () => {
              lookupRequest.current += 1;
              setLookingUpSandbox(false);
              setLookedUpSandbox(null);
              setQuery('');
            },
          }}
          style={{ marginBottom: 12 }}
          title={
            <span>
              Inspected{' '}
              <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(lookedUpSandbox.id)}`}>
                <code className="space-mono">{publicSandboxIdFromAny(lookedUpSandbox.id)}</code>
              </Link>
              : {lookedUpRuleCount} effective credential {lookedUpRuleCount === 1 ? 'rule' : 'rules'}
            </span>
          }
        />
      ) : null}

      {scope === 'sandboxes' ? (
        <div
          style={{
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
            gap: 12,
            flexWrap: 'wrap',
            marginBottom: 10,
            padding: '8px 12px',
            borderRadius: 'var(--radius-md)',
            backgroundColor: 'var(--bg-subtle)',
            fontSize: 'var(--type-compact)',
          }}
        >
          <Text type="secondary" className="space-tabular">
            {sandboxesLoaded ? (
              <>
                Scanned <strong>{sandboxes.length}</strong> active sandboxes (started, paused, suspended)
                {nextCursor ? ' — more pages available.' : sandboxListSampled ? ' (newest sample).' : ' (end of active list).'}
              </>
            ) : sandboxesError ? (
              'Active sandbox scan unavailable.'
            ) : (
              'Loading active sandboxes...'
            )}
          </Text>
          {nextCursor ? (
            <Button
              size="small"
              loading={loadingMoreSandboxes}
              disabled={loadingInitial}
              onClick={() => void handleLoadNextSandboxes()}
            >
              Load next {SANDBOX_PAGE_LIMIT}
            </Button>
          ) : null}
        </div>
      ) : null}

      <SectionPanel noPadding>
        {(() => {
          const templateEmpty = templatesError && !templatesLoaded
            ? 'Template credential rules could not be loaded'
            : templateRows.length
              ? 'No template rules match these filters'
              : 'No template credential rules configured';
          const sandboxEmpty = sandboxesError && !sandboxesLoaded && sandboxes.length === 0
            ? 'Active sandboxes could not be loaded'
            : sandboxRows.length
              ? 'No scanned sandbox rules match these filters'
              : `No credential rules found in the ${sandboxes.length} scanned active sandboxes`;
          return (
            <div className="space-admin-collection">
              <div className="space-desktop-only">
                {scope === 'templates' ? (
                  <Table
                    className="compact-table"
                    columns={templateColumns}
                    dataSource={filteredTemplateRows}
                    loading={loadingInitial}
                    pagination={tablePagination('rules')}
                    scroll={{ x: 988 }}
                    size="small"
                    locale={{ emptyText: loadingInitial ? null : templateEmpty }}
                  />
                ) : (
                  <Table
                    className="compact-table"
                    columns={sandboxColumns}
                    dataSource={filteredSandboxRows}
                    loading={loadingInitial}
                    pagination={tablePagination('rules')}
                    scroll={{ x: 988 }}
                    size="small"
                    locale={{ emptyText: loadingInitial ? null : sandboxEmpty }}
                  />
                )}
              </div>
              <div className="space-mobile-only">
                {loadingInitial ? (
                  <div style={{ padding: 28, textAlign: 'center' }}><Spin /></div>
                ) : mobileRows.length === 0 ? (
                  <div className="space-table-empty">{scope === 'templates' ? templateEmpty : sandboxEmpty}</div>
                ) : (
                  <div className="space-mobile-list">
                    {mobileRows.map(row => (
                      <div key={row.key} className="space-mobile-row">
                        <div className="space-mobile-row-head">
                          <span style={{ flex: 1, fontWeight: 600 }}>
                            {'template' in row ? (
                              <Link href={`/dashboard/templates/${encodeURIComponent(row.template.name)}`}>{row.template.name}</Link>
                            ) : (
                              <Link href={`/dashboard/sandboxes/${publicSandboxIdFromAny(row.sandbox.id)}`}>
                                {row.sandbox.name || sandboxLabelOrId(row.sandbox.id)}
                              </Link>
                            )}
                          </span>
                          <StatusPill tone={row.hostDecision.action === 'allow' ? 'positive' : 'negative'}>
                            {row.hostDecision.action.toUpperCase()}
                          </StatusPill>
                        </div>
                        <Text type="secondary" style={{ overflowWrap: 'anywhere' }}>{ruleOwner(row)}</Text>
                        <div className="space-mono space-rule-destination">
                          {row.rule.destination.exact_host}:{row.rule.destination.port ?? 443}
                        </div>
                        <div className="space-mobile-row-meta">
                          <span className="space-tabular">#{row.order}</span>
                          {'policySource' in row && <StatusPill>{row.policySource}</StatusPill>}
                          <span className="space-mono">{row.rule.supported_http_methods.join(', ')}</span>
                          <span>{row.rule.destination.path_prefix ?? 'all safe paths'}</span>
                        </div>
                        {row.rule.credential_header_bindings.map(referenceLabel)}
                        <div className="space-mobile-row-meta">
                          <span>{decisionDescription(row.hostDecision)}</span>
                          <span>· TLS interception {row.policy.tls_interception === 'on' ? 'on' : 'off'}</span>
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            </div>
          );
        })()}
      </SectionPanel>
    </div>
  );
}
