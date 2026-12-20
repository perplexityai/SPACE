import type { ReactNode } from 'react';
import { Link } from 'wouter';
import { Tooltip, type TableColumnsType } from 'antd';
import { IconArrowLeft, IconDeviceDesktop, IconMoon, IconSun } from '@tabler/icons-react';
import { CONSOLE_BRAND } from '../lib/brand-config';
import type { ThemeMode } from '../lib/theme';

export type SemanticTone = 'neutral' | 'positive' | 'warning' | 'negative' | 'info' | 'accent';

/** For flat, read-only headers only. Keep sortable/filterable headers visible. */
export function stackColumns<T>(columns: TableColumnsType<T>): TableColumnsType<T> {
  return columns.map((column) => {
    const label = column.title;
    if (typeof label !== 'string') return column;
    return {
      ...column,
      onCell: (record: T, index?: number) => ({
        'data-label': label,
        ...column.onCell?.(record, index),
      }),
    };
  });
}

/** Neutral geometric SPACE mark used when no organization or distribution brand logo is configured. */
export function DefaultSpaceSymbol({ size = 20 }: { size?: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 20 20"
      fill="none"
      aria-hidden="true"
      style={{ display: 'block', flexShrink: 0 }}
    >
      <rect
        x="2"
        y="2"
        width="16"
        height="16"
        rx="4"
        stroke="currentColor"
        strokeWidth="1.6"
      />
      <rect
        x="6"
        y="6"
        width="8"
        height="8"
        rx="1.5"
        fill="currentColor"
      />
    </svg>
  );
}

export function BrandMark({
  isDark,
  compact = false,
  orgLogoUrl,
  orgName,
  onNavigate,
}: {
  isDark: boolean;
  compact?: boolean;
  orgLogoUrl?: string | null;
  orgName?: string | null;
  onNavigate?: () => void;
}) {
  if (orgLogoUrl && !compact) {
    return (
      <Link href="/dashboard" onClick={onNavigate} className="space-brand-lockup" aria-label={`${orgName || 'SPACE Console'} home`}>
        <img
          src={orgLogoUrl}
          alt={orgName || 'Organization logo'}
          style={{ display: 'block', maxHeight: 24, maxWidth: 148, objectFit: 'contain' }}
        />
      </Link>
    );
  }

  const logoSrc = isDark ? CONSOLE_BRAND.logoDarkUrl : CONSOLE_BRAND.logoLightUrl;

  return (
    <Link href="/dashboard" onClick={onNavigate} className="space-brand-lockup" aria-label={compact ? 'SPACE Console home' : undefined}>
      {logoSrc ? (
        <img
          src={logoSrc}
          alt={compact ? CONSOLE_BRAND.logoAlt : ''}
          width={20}
          height={21}
          style={{ display: 'block', flexShrink: 0 }}
        />
      ) : (
        <DefaultSpaceSymbol size={20} />
      )}
      {!compact && (
        <>
          <span className="space-brand-divider" aria-hidden="true" />
          <span style={{ display: 'inline-flex', alignItems: 'baseline', gap: 6 }}>
            <span className="space-brand-title">SPACE</span>{' '}
            <span className="space-brand-sub">Console</span>
          </span>
        </>
      )}
    </Link>
  );
}

export function EmailText({ value }: { value: string }) {
  return (
    <span style={{ overflowWrap: 'anywhere' }}>
      {value.split(/(?=[+@])/).map((part, index) => (
        <span key={index}><wbr />{part}</span>
      ))}
    </span>
  );
}

export function PageHeader({
  title,
  subtitle,
  actions,
  meta,
  backHref,
  backLabel,
  backAction,
}: {
  title: ReactNode;
  subtitle?: ReactNode;
  actions?: ReactNode;
  meta?: ReactNode;
  backHref?: string;
  backLabel?: string;
  backAction?: ReactNode;
}) {
  return (
    <header className="space-page-header">
      <div style={{ minWidth: 0, flex: '1 1 320px' }}>
        {backHref && backLabel && (
          <div className="space-page-back-row">
            <Link href={backHref} className="space-page-back">
              <IconArrowLeft size={14} stroke={1.75} aria-hidden="true" />
              <span>{backLabel}</span>
            </Link>
            {backAction}
          </div>
        )}
        <h1 className="space-page-title">{title}</h1>
        {subtitle && <p className="space-page-subtitle">{subtitle}</p>}
        {meta && <div style={{ marginTop: 10 }}>{meta}</div>}
      </div>
      {actions && <div className="space-page-actions">{actions}</div>}
    </header>
  );
}

export function MetricCard({
  label,
  value,
  meta,
  tone = 'neutral',
  icon,
  href,
  onClick,
}: {
  label: string;
  value: ReactNode;
  meta?: ReactNode;
  tone?: 'neutral' | 'positive' | 'warning' | 'negative';
  icon?: ReactNode;
  href?: string;
  onClick?: () => void;
}) {
  const inner = (
    <>
      <div className="space-metric-label">
        <span>{label}</span>
        {icon && <span style={{ display: 'inline-flex', color: 'var(--fg-tertiary)' }} aria-hidden="true">{icon}</span>}
      </div>
      <div className="space-metric-value" data-tone={tone}>
        {value}
      </div>
      {meta && <div className="space-metric-meta">{meta}</div>}
    </>
  );

  if (href) {
    return (
      <Link href={href} className="space-metric-card" data-clickable="true">
        {inner}
      </Link>
    );
  }
  if (onClick) {
    return (
      <button
        type="button"
        onClick={onClick}
        className="space-metric-card"
        data-clickable="true"
        style={{ textAlign: 'left', fontFamily: 'inherit' }}
      >
        {inner}
      </button>
    );
  }
  return <div className="space-metric-card">{inner}</div>;
}

export function SectionPanel({
  title,
  subtitle,
  extra,
  children,
  noPadding = false,
  style,
  dataSection,
}: {
  title?: ReactNode;
  subtitle?: ReactNode;
  extra?: ReactNode;
  children: ReactNode;
  noPadding?: boolean;
  style?: React.CSSProperties;
  dataSection?: string;
}) {
  return (
    <section className="space-panel" data-console-section={dataSection} style={style}>
      {(title || extra) && (
        <div className="space-panel-header">
          <div style={{ flex: '1 1 200px', minWidth: 0 }}>
            {title && <h2 className="space-panel-title">{title}</h2>}
            {subtitle && <p className="space-panel-subtitle">{subtitle}</p>}
          </div>
          {extra && <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap', flexShrink: 0, maxWidth: '100%', minWidth: 0 }}>{extra}</div>}
        </div>
      )}
      {noPadding ? children : <div className="space-panel-body">{children}</div>}
    </section>
  );
}

export function StatusPill({
  tone = 'neutral',
  icon,
  children,
  dataTestId,
}: {
  tone?: SemanticTone;
  icon?: ReactNode;
  children: ReactNode;
  dataTestId?: string;
}) {
  return (
    <span className="space-status-pill" data-tone={tone} data-testid={dataTestId}>
      {icon && <span style={{ display: 'inline-flex', alignItems: 'center', flexShrink: 0 }} aria-hidden="true">{icon}</span>}
      <span style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', lineHeight: 1.35 }}>{children}</span>
    </span>
  );
}

const THEME_OPTIONS: ReadonlyArray<{ mode: ThemeMode; label: string; icon: ReactNode }> = [
  { mode: 'auto', label: 'System theme', icon: <IconDeviceDesktop size={14} stroke={1.75} /> },
  { mode: 'light', label: 'Light theme', icon: <IconSun size={14} stroke={1.75} /> },
  { mode: 'dark', label: 'Dark theme', icon: <IconMoon size={14} stroke={1.75} /> },
];

function nextThemeMode(current: ThemeMode): ThemeMode {
  if (current === 'auto') return 'light';
  if (current === 'light') return 'dark';
  return 'auto';
}

function themeCycleLabel(mode: ThemeMode): string {
  if (mode === 'auto') return 'Theme: System (switch to Light)';
  if (mode === 'light') return 'Theme: Light (switch to Dark)';
  return 'Theme: Dark (switch to System)';
}

export function ThemeSwitcher({
  mode,
  onChange,
  responsive = false,
}: {
  mode: ThemeMode;
  onChange: (mode: ThemeMode) => void;
  responsive?: boolean;
}) {
  return (
    <>
      <div
        role="radiogroup"
        aria-label="Color theme"
        className={responsive ? 'space-theme-switcher space-theme-switcher-responsive' : 'space-theme-switcher'}
      >
        {THEME_OPTIONS.map((opt, index) => {
          const active = mode === opt.mode;
          return (
            <Tooltip key={opt.mode} title={opt.label}>
              <button
                type="button"
                role="radio"
                aria-checked={active}
                tabIndex={active ? 0 : -1}
                aria-label={opt.label}
                className="space-theme-option"
                onClick={() => onChange(opt.mode)}
                onKeyDown={(event) => {
                  const count = THEME_OPTIONS.length;
                  const delta = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }[event.key];
                  if (!delta) return;
                  event.preventDefault();
                  const next = (index + delta + count) % count;
                  onChange(THEME_OPTIONS[next].mode);
                  event.currentTarget.parentElement?.querySelectorAll<HTMLButtonElement>('[role=radio]')[next]?.focus();
                }}
              >
                {opt.icon}
              </button>
            </Tooltip>
          );
        })}
      </div>
      {responsive && (
        <Tooltip title={themeCycleLabel(mode)}>
          <button
            type="button"
            className="space-icon-circle-btn space-theme-mobile-btn"
            aria-label={themeCycleLabel(mode)}
            onClick={() => onChange(nextThemeMode(mode))}
          >
            {mode === 'dark' ? (
              <IconMoon size={16} stroke={1.75} />
            ) : mode === 'light' ? (
              <IconSun size={16} stroke={1.75} />
            ) : (
              <IconDeviceDesktop size={16} stroke={1.75} />
            )}
          </button>
        </Tooltip>
      )}
    </>
  );
}
