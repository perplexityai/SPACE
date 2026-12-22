// An absent key inherits the default. A blank field is an unfinished edit,
// never an instruction to drop an override.
export type Limits = Map<string, string>;
export const MIN_RPS = 0.001;
const MAX_DOCUMENT_BYTES = 64 * 1024;
const encoder = new TextEncoder();
// Match Rust str::trim for blank policies, including U+0085 but not a BOM.
const blank = /^\p{White_Space}*$/u;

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
  if (document && encoder.encode(document).length > MAX_DOCUMENT_BYTES) {
    throw new Error('The limits document exceeds 64 KiB.');
  }
  const raw = JSON.parse(document === null || blank.test(document) ? '{}' : document);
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
  if (blank.test(text)) return 'Enter a JSON object. Use {} to reset all limits.';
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
  const entries = Array.from(limits, ([key, value]) => {
    if (!validRate(value)) throw new Error(`Invalid rate for ${key}`);
    return [key, Number(value)] as const;
  });
  const json = JSON.stringify(Object.fromEntries(entries));
  if (encoder.encode(json).length <= MAX_DOCUMENT_BYTES) return json;

  // Near the cap, avoid expanding compact rates such as 2e3 into 2000.
  // Only shorten numeric values; route names still use JSON escaping.
  const fields = entries.map(([key, rate]) => {
    const decimal = String(rate);
    const exponent = rate.toExponential().replace('e+', 'e');
    return `${JSON.stringify(key)}:${exponent.length < decimal.length ? exponent : decimal}`;
  });
  return `{${fields.join(',')}}`;
}

export function limitChanges(saved: Limits, draft: Limits) {
  return Array.from(new Set([...saved.keys(), ...draft.keys()])).filter(key =>
    !saved.has(key) || !validRate(draft.get(key) ?? '') || Number(saved.get(key)) !== Number(draft.get(key)));
}

// E2B is not part of the native OpenAPI document. Keep these method/template
// pairs in sync with control/plane/src/routes/e2b/router.rs. The limiter uses
// the exact matched path, including the mount and parameter spelling.
const e2bOperations = [
  ['GET', '/sandboxes'],
  ['POST', '/sandboxes'],
  ['GET', '/v2/sandboxes'],
  ['POST', '/v2/sandboxes'],
  ['GET', '/sandboxes/metrics'],
  ['GET', '/sandboxes/{sandboxID}'],
  ['DELETE', '/sandboxes/{sandboxID}'],
  ['POST', '/sandboxes/{sandboxID}/pause'],
  ['POST', '/sandboxes/{sandboxID}/fork'],
  ['POST', '/sandboxes/{sandboxID}/resume'],
  ['POST', '/sandboxes/{sandboxID}/connect'],
  ['POST', '/v2/sandboxes/{sandboxID}/connect'],
  ['POST', '/sandboxes/{sandboxID}/timeout'],
  ['POST', '/sandboxes/{sandboxID}/refreshes'],
  ['POST', '/v3/templates'],
  ['GET', '/templates/aliases/{alias}'],
  ['GET', '/templates/{templateID}/files/{filesHash}'],
  ['POST', '/v2/templates/{templateID}/builds/{buildID}'],
  ['GET', '/templates/{templateID}/builds/{buildID}/status'],
  ['PUT', '/v1/internal/e2b-files/{templateID}/{filesHash}'],
] as const;

export const e2bRoutes = ['', '/e2b/api'].flatMap(prefix =>
  e2bOperations.map(([method, path]) => `${method} ${prefix}${path}`));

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
