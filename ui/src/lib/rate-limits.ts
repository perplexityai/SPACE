// What the console can tell about a rate-limits draft before the API does
// (`RequestRateLimits::parse`, crates/l20_domain/request/rate/limits):
// a JSON object of numbers of at least 0.001. Null means none found; the API
// still has the last word.
export function rateLimitsProblem(draft: string): string | null {
  if (!draft.trim()) return 'Enter a JSON object; {} keeps the default for every route.';
  let parsed: unknown;
  try {
    parsed = JSON.parse(draft);
  } catch {
    return 'Not valid JSON.';
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return 'Must be a JSON object from route key to requests per second.';
  }
  for (const [route, limit] of Object.entries(parsed)) {
    if (typeof limit !== 'number' || !Number.isFinite(limit) || limit < 0.001) {
      return `${route}: the limit must be a number of at least 0.001.`;
    }
  }
  return null;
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
