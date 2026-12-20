import { useCallback, useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { Spin } from 'antd';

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
