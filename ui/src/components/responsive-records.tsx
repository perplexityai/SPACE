import { useCallback, useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { Button, Grid, Pagination, Spin } from 'antd';
import { IconChevronLeft, IconChevronRight } from '@tabler/icons-react';
import { tablePagination } from '@/lib/table-pagination';

// Page the filtered records once, before choosing the table or card layout.
export function useRecordPage<T>(records: T[], label: string, { fixedSize = false } = {}) {
  const { md } = Grid.useBreakpoint();
  const results = useRef<HTMLElement>(null);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(25);
  const current = Math.min(page, Math.max(1, Math.ceil(records.length / pageSize)));
  const start = (current - 1) * pageSize;
  // A filter or edit can remove the last page. Don't revive it on refresh.
  if (current !== page) setPage(current);

  function changePage(next: number, size: number) {
    setPage(next);
    setPageSize(size);
    results.current?.focus({ preventScroll: true });
    results.current?.scrollIntoView({ block: 'start' });
  }

  const rows = records.slice(start, start + pageSize);
  const end = start + rows.length;
  return {
    results,
    rows,
    resetPage: () => setPage(1),
    pager: records.length === 0 ? null : md ? (
      <Pagination
        {...tablePagination(label)}
        className="space-record-pager"
        aria-label={`${label} pages`}
        size="small"
        current={current}
        pageSize={pageSize}
        total={records.length}
        showSizeChanger={!fixedSize}
        hideOnSinglePage={fixedSize}
        onChange={changePage}
      />
    ) : records.length > pageSize ? (
      <nav className="space-record-pager" aria-label={`${label} pages`}>
        <Button
          aria-label="Previous page"
          disabled={current === 1}
          onClick={() => changePage(current - 1, pageSize)}
          icon={<IconChevronLeft size={16} aria-hidden />}
        />
        <span aria-live="polite">{start + 1}–{end} of {records.length} {label}</span>
        <Button
          aria-label="Next page"
          disabled={end === records.length}
          onClick={() => changePage(current + 1, pageSize)}
          icon={<IconChevronRight size={16} aria-hidden />}
        />
      </nav>
    ) : null,
  };
}

// Let the container query choose the layout without mounting two sets of
// interactive controls. Keep the focused control mounted during a resize.
export function ResponsiveRecords({
  narrow = false, loading = false, children, cards,
}: {
  narrow?: boolean;
  loading?: boolean;
  children: ReactNode;
  cards: () => ReactNode;
}) {
  const probe = useRef<HTMLDivElement>(null);
  const focused = useRef<EventTarget | null>(null);
  const [compact, setCompact] = useState<boolean | null>(null);
  const measure = useCallback(() => {
    if (!probe.current || focused.current === document.activeElement) return;
    setCompact(getComputedStyle(probe.current).display === 'none');
  }, []);

  useLayoutEffect(() => {
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(probe.current!);
    return () => observer.disconnect();
  }, [measure]);

  return (
    <div
      className="space-admin-collection"
      data-compact-at={narrow ? 'narrow' : undefined}
      aria-busy={loading}
      onFocusCapture={(event) => { focused.current = event.target; }}
      onBlurCapture={() => requestAnimationFrame(measure)}
    >
      <div ref={probe} aria-hidden className="space-desktop-only" />
      {compact === null ? null : compact ? (
        <div className="space-mobile-only" style={{ display: 'block' }}>
          {loading ? <div role="status" style={{ padding: 28, textAlign: 'center' }}><Spin /></div>
            : <div className="space-mobile-list">{cards()}</div>}
        </div>
      ) : (
        <div className="space-desktop-only" style={{ display: 'block' }}>{children}</div>
      )}
    </div>
  );
}
