// An absent key inherits the default. A blank field is an unfinished edit,
// never an instruction to drop an override.
export type Limits = Map<string, string>;
export const MIN_RPS = 0.001;

export function validRate(value: string): boolean {
  return /^(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(value)
    && Number.isFinite(Number(value)) && Number(value) >= MIN_RPS;
}

export function readLimits(document: string | null): Limits {
  const raw = JSON.parse(document?.trim() || '{}');
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)
    || Object.values(raw).some(value => typeof value !== 'number' || !validRate(String(value)))) {
    throw new Error('Expected a JSON object of numeric rate limits.');
  }
  return new Map(Object.entries(raw).map(([key, value]) => [key, String(value)]));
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
