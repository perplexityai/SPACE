// An absent key inherits the default. A blank field is an unfinished edit,
// never an instruction to drop an override.
export type Limits = Map<string, string>;
export const MIN_RPS = 0.001;

export interface StoredLimits {
  limits: string | null;
  version: string | null;
  updated_by: string | null;
  updated_at: string | null;
  default_rps: number;
}

export function validRate(value: string): boolean {
  return /^(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(value)
    && Number.isFinite(Number(value)) && Number(value) >= MIN_RPS;
}

export function readLimits(document: string | null): Limits {
  if (document && new TextEncoder().encode(document).length > 64 * 1024) {
    throw new Error('The limits document exceeds 64 KiB.');
  }
  const raw = JSON.parse(document?.trim() ? document : '{}');
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)
    || Object.values(raw).some(value => typeof value !== 'number' || !validRate(String(value)))) {
    throw new Error(`Use a JSON object with numeric rates of at least ${MIN_RPS} RPS.`);
  }
  return new Map(Object.entries(raw).map(([key, value]) => [key, String(value)]));
}

// Never use an empty policy as the baseline for an unreadable document.
export function loadLimits(stored: StoredLimits) {
  try {
    return { stored, saved: readLimits(stored.limits) };
  } catch {
    return { stored, saved: null };
  }
}

export function repairError(text: string): string | null {
  if (!text.trim()) return 'Enter a JSON object. Use {} to reset all limits.';
  try {
    readLimits(text);
    return null;
  } catch (error) {
    if (error instanceof Error && !(error instanceof SyntaxError)) return error.message;
    return 'Enter valid JSON.';
  }
}

export function limitsUpdate({ stored, saved }: ReturnType<typeof loadLimits>, draft: Limits | string) {
  const { version } = stored;
  if (typeof draft === 'string') {
    const error = repairError(draft);
    if (error) throw new Error(error);
    return { limits: draft, version };
  }
  if (!saved) throw new Error('Repair the stored limits before saving.');
  // A rotation retry must not expand a compact document past the size limit.
  const unchanged = limitChanges(saved, draft).length === 0;
  return { limits: unchanged && stored.limits !== null ? stored.limits : limitsDocument(draft), version };
}

export function limitsDocument(limits: Limits): string {
  return JSON.stringify(Object.fromEntries(Array.from(limits, ([key, value]) => {
    if (!validRate(value)) throw new Error(`Invalid rate for ${key}`);
    return [key, Number(value)];
  })));
}

export function limitChanges(saved: Limits, draft: Limits) {
  return Array.from(new Set([...saved.keys(), ...draft.keys()])).filter(key =>
    !saved.has(key) || !validRate(draft.get(key) ?? '') || Number(saved.get(key)) !== Number(draft.get(key)));
}

// Both native mounts have independent buckets. Session attach/proxy requests
// go to the data plane, outside the API rate limiter.
export function publicRoutes(spec: { paths: Record<string, object> }): string[] {
  const routes: string[] = [];
  for (const prefix of ['/v1', '/api/v1']) {
    for (const [path, item] of Object.entries(spec.paths)) {
      if (!path.startsWith('/') || path.startsWith('/sessions/')) continue;
      for (const method of Object.keys(item)) {
        if (/^(get|post|put|delete|patch|head|options|trace)$/.test(method)) {
          routes.push(`${method.toUpperCase()} ${prefix}${path}`);
        }
      }
    }
  }
  return routes;
}

// Which of the page's overlapping requests may still apply its answer: only
// the latest one started. A save supersedes any load still in flight, so the
// load can't overwrite what the save returned.
export interface RequestGenerations {
  // Starts a request; the returned check is true until another starts or a
  // supersede.
  start(): () => boolean;
  supersede(): void;
}

export function requestGenerations(): RequestGenerations {
  let current = 0;
  return {
    start() {
      const mine = ++current;
      return () => mine === current;
    },
    supersede() {
      current += 1;
    },
  };
}
