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
