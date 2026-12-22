import { useMemo, useState, type ReactNode } from 'react';
import { IconChevronDown, IconChevronUp } from '@tabler/icons-react';
import { Alert, Button, Grid, Tooltip, Typography } from 'antd';
import { Link } from 'wouter';
import { StatusPill, type SemanticTone } from '@/components/ui-primitives';
import { shortHash } from '@/lib/template-format';
import type { TemplatesData } from './use-templates-data';
import { templateHref } from './links';
import styles from './comparison.module.css';

const { Text } = Typography;

function coverageTone(holding: number, denominator: number): SemanticTone {
  if (holding <= 0) return 'neutral';
  if (denominator <= 0) return 'info';
  if (holding === denominator) return 'positive';
  if (holding / denominator >= 0.5) return 'info';
  return 'warning';
}

function coveragePercent(holding: number, total: number) {
  // Reserve the endpoints for genuinely empty or complete inventories.
  const percent = Math.round(holding * 1000 / total) / 10;
  if (holding > 0 && percent === 0) return '<0.1%';
  if (holding < total && percent === 100) return '>99.9%';
  return `${percent}%`;
}

export function useComparison(data: TemplatesData) {
  const { md } = Grid.useBreakpoint();
  const [full, setFull] = useState(false);
  const summary = !md && !full;
  const [expanded, setExpanded] = useState<string | null>(null);
  const { inventory, availabilityRows, inventoryError, inventoryLoaded, loadingInventory, refreshInventory } = data;

  const fleetReachable = useMemo(() => {
    let workers = 0;
    let total = 0;
    for (const entry of inventory) {
      if (!entry.reachable || entry.error) continue;
      total += 1;
      if (entry.node.role === 'worker') workers += 1;
    }
    return { workers, total, excluded: inventory.length - total };
  }, [inventory]);

  const { excluded } = fleetReachable;
  const warning = (inventoryError || excluded > 0) ? (
    <Alert
      type={inventoryLoaded ? 'warning' : 'error'}
      showIcon
      style={{ marginBottom: 12 }}
      title={inventoryError ? `Could not load node inventory: ${inventoryError}` : 'Partial node inventory'}
      description={[
        inventoryError && inventoryLoaded && 'Showing the last loaded node inventory.',
        excluded > 0 && `${excluded} ${excluded === 1 ? 'node' : 'nodes'} excluded because inventory was unavailable. Coverage and missing counts apply only to observed nodes.`,
      ].filter(Boolean).join(' ') || undefined}
      action={(
        <Button
          size="small"
          loading={loadingInventory}
          onClick={() => void refreshInventory().catch(() => undefined)}
        >
          Retry
        </Button>
      )}
    />
  ) : null;

  const coverage = useMemo(() => {
    const byKey = new Map(availabilityRows.map(({ key, nodes }) => {
      const workers = nodes.filter(({ node }) => node.role === 'worker').length;
      const snapshots = nodes.filter((entry) => entry.snapshots.length > 0).length;
      // A build held only on non-workers is measured against all reachable nodes.
      const useWorkers = fleetReachable.workers > 0 && workers > 0;
      return [key, {
        workers, snapshots, useWorkers, holding: nodes.length,
        numerator: useWorkers ? workers : nodes.length,
        denominator: useWorkers ? fleetReachable.workers : fleetReachable.total,
      }];
    }));
    return (key: string) => byKey.get(key) ?? {
      workers: 0, snapshots: 0, useWorkers: false, holding: 0,
      numerator: 0, denominator: fleetReachable.total,
    };
  }, [availabilityRows, fleetReachable]);

  function ratio(key: string) {
    const { numerator, denominator } = coverage(key);
    return denominator ? numerator / denominator : 0;
  }

  function renderCoverage(key: string) {
    if (inventoryLoaded && loadingInventory) return <Text type="secondary">Refreshing coverage…</Text>;
    if (!inventoryLoaded) return <Text type="secondary">{inventoryError ? 'Unavailable' : 'Loading…'}</Text>;
    const { numerator, denominator, useWorkers, workers, holding, snapshots } = coverage(key);
    if (!denominator) return <Text type="secondary">No reachable nodes</Text>;
    const tooltip = [
      `${holding} reachable ${holding === 1 ? 'node' : 'nodes'} holding this build`,
      fleetReachable.workers ? `${workers} of ${fleetReachable.workers} reachable workers` : null,
      `${snapshots} with observed base snapshot`,
    ].filter(Boolean).join('\n');
    const pill = (
      <StatusPill tone={excluded && numerator === denominator ? 'info' : coverageTone(numerator, denominator)}>
        {numerator} / {denominator} {excluded > 0 && 'observed '}{useWorkers ? 'workers' : 'nodes'} ({coveragePercent(numerator, denominator)})
      </StatusPill>
    );
    return (
      <div className={`space-tabular ${styles.coverage}`}>
        <Tooltip title={<span style={{ whiteSpace: 'pre-line' }}>{tooltip}</span>}>
          <span>{pill}</span>
        </Tooltip>
        <Text type="secondary" style={{ fontSize: 'inherit' }}>{denominator - numerator} missing</Text>
        {!summary && snapshots > 0 && <Text type="secondary">{snapshots} with base snapshot</Text>}
      </div>
    );
  }

  function renderDetails(key: string, inventoryKey: string, tags: () => ReactNode, inspect?: ReactNode) {
    if (!summary) return tags();
    const open = expanded === key;
    const { snapshots } = coverage(inventoryKey);
    return (
      <>
        <div className={styles.disclosure}>
          <Button
            type="text"
            size="small"
            aria-expanded={open}
            onClick={() => setExpanded(open ? null : key)}
            icon={open ? <IconChevronUp size={15} /> : <IconChevronDown size={15} />}
          >
            Tags and details
          </Button>
          {inspect}
        </div>
        {open && (
          <>
            {tags()}
            {!loadingInventory && snapshots > 0 && <Text type="secondary">{snapshots} with base snapshot</Text>}
          </>
        )}
      </>
    );
  }

  return {
    fleetReachable, ratio, renderCoverage, warning, summary, renderDetails,
    rowClass: (key: string) => summary && expanded !== key ? styles.collapsed : '',
    tableClass: `compact-table ${styles.comparison} ${summary ? styles.summary : 'space-pinned-inventory'}`,
    identityWidth: md ? 166 : 134,
    toggle: !md && (
      <Button onClick={() => setFull(!full)} style={{ minHeight: 'var(--touch-size)' }}>
        {full ? 'Summary' : 'Full table'}
      </Button>
    ),
  };
}

export function BuildIdentity({ name, hash, section }: {
  name?: string;
  hash: string | null;
  section: 'nodes' | 'releases';
}) {
  return (
    <div className={styles.identity}>
      {name && <Link href={templateHref(name, section)}>{name}</Link>}
      <Tooltip title={hash}><code>{shortHash(hash)}</code></Tooltip>
    </div>
  );
}
