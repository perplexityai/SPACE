import { useLayoutEffect, useRef, useState } from 'react';
import { Button, Dropdown, Tabs, type TabsProps } from 'antd';
import { IconDots } from '@tabler/icons-react';

type TabBarArgs = Parameters<NonNullable<TabsProps['renderTabBar']>>;

// Keep a contiguous run around the current tab, preferring earlier neighbors.
function visibleRange(widths: number[], available: number, gap: number, current: number) {
  let first = current;
  let last = current;
  let remaining = available - widths[current];
  while (first > 0 && widths[first - 1] + gap <= remaining) {
    remaining -= widths[--first] + gap;
  }
  while (last + 1 < widths.length && widths[last + 1] + gap <= remaining) {
    remaining -= widths[++last] + gap;
  }
  return { first, last };
}

function SectionBar({ bar, items }: {
  bar: TabBarArgs[0];
  items: NonNullable<TabsProps['items']>;
}) {
  const host = useRef<HTMLDivElement>(null);
  const list = useRef<HTMLDivElement>(null);
  const measure = useRef<HTMLDivElement>(null);
  const menu = useRef<HTMLDivElement>(null);
  const [focusKey, setFocusKey] = useState<string>();
  const [range, setRange] = useState({ first: 0, last: items.length - 1 });
  const current = Math.max(0, items.findIndex(({ key }) => key === (focusKey ?? bar.activeKey)));
  const gap = bar.tabBarGutter ?? 24;
  const overflow = range.first > 0 || range.last < items.length - 1;
  // Observe label resizing directly. Polling pages often recreate their items
  // array even when the same keyed label elements remain mounted.
  const labelKeys = JSON.stringify(items.map(item => item.key));

  useLayoutEffect(() => {
    const row = host.current!;
    const labels = Array.from(measure.current!.children);
    const more = menu.current!;
    function fit() {
      const width = row.getBoundingClientRect().width;
      const widths = labels.map(label => label.getBoundingClientRect().width);
      const total = widths.reduce((sum, value) => sum + value, 0) + gap * (widths.length - 1);
      const next = total <= width
        ? { first: 0, last: widths.length - 1 }
        : visibleRange(widths, width - more.getBoundingClientRect().width, gap, current);
      setRange(prev => prev.first === next.first && prev.last === next.last ? prev : next);
    }
    fit();
    const observer = new ResizeObserver(fit);
    observer.observe(row);
    observer.observe(more);
    labels.forEach(label => observer.observe(label));
    return () => observer.disconnect();
  }, [current, gap, labelKeys]);

  useLayoutEffect(() => {
    if (focusKey && current >= range.first && current <= range.last) {
      list.current?.querySelectorAll<HTMLButtonElement>('[role="tab"]')[current]?.focus();
    }
  }, [current, focusKey, range]);

  return (
    <div ref={host} className="space-section-bar">
      <div ref={measure} aria-hidden="true" className="space-section-measure">
        {items.map(({ key, icon, label }) => <span key={key}>{icon}{label}</span>)}
      </div>
      <div
        ref={list}
        role="tablist"
        aria-label="Sections"
        style={{ columnGap: gap }}
        onBlur={event => {
          if (!event.currentTarget.contains(event.relatedTarget)) setFocusKey(undefined);
        }}
        onKeyDown={event => {
          const enabled = items.filter(item => !item.disabled);
          if (!enabled.length) return;
          const index = enabled.findIndex(item => item.key === items[current]?.key);
          const direction = bar.rtl ? -1 : 1;
          let next: number;
          switch (event.key) {
            case 'Home': next = 0; break;
            case 'End': next = enabled.length - 1; break;
            case 'ArrowRight': next = index + direction; break;
            case 'ArrowLeft': next = index - direction; break;
            default: return;
          }
          event.preventDefault();
          setFocusKey(enabled[(next + enabled.length) % enabled.length].key);
        }}
      >
        {items.map(({ key, icon, label, disabled }, index) => (
          <button
            key={key}
            type="button"
            role="tab"
            id={bar.id && `${bar.id}-tab-${key}`}
            aria-controls={bar.id && `${bar.id}-panel-${key}`}
            aria-selected={key === bar.activeKey}
            tabIndex={index === current ? 0 : -1}
            disabled={disabled}
            hidden={index < range.first || index > range.last}
            onClick={event => {
              setFocusKey(undefined);
              bar.onTabClick(key, event);
            }}
          >
            {icon}{label}
          </button>
        ))}
      </div>
      <div ref={menu} className="space-section-more" aria-hidden={!overflow}>
        <Dropdown
          trigger={['click']}
          autoFocus
          menu={{
            items: items.map(({ key, label, disabled }) => ({ key, label, disabled })),
            selectedKeys: [bar.activeKey],
            onClick: ({ key, domEvent }) => bar.onTabClick(key, domEvent),
          }}
        >
          <Button type="text" icon={<IconDots size={18} />} aria-label="All sections" aria-haspopup="menu" />
        </Dropdown>
      </div>
    </div>
  );
}

export function SectionTabs({ items = [], ...props }: TabsProps) {
  return (
    <Tabs
      {...props}
      items={items}
      renderTabBar={bar => <SectionBar bar={bar} items={items} />}
    />
  );
}
