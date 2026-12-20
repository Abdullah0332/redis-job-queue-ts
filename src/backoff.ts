export interface BackoffOptions {
  /** Delay before the first retry. Default 1000 ms. */
  baseMs?: number;
  /** Multiplier applied per further attempt. Default 2. */
  factor?: number;
  /** Upper bound on the delay. Default 5 minutes. */
  maxMs?: number;
  /** "full" picks a uniform random delay between 0 and the exponential value. Default "none". */
  jitter?: "none" | "full";
  random?: () => number;
}

/** Maps the attempts made so far (1 for the first failure) to a delay in ms. */
export type BackoffFn = (attempt: number) => number;

export function exponentialBackoff(options: BackoffOptions = {}): BackoffFn {
  const { baseMs = 1000, factor = 2, maxMs = 5 * 60_000, jitter = "none", random = Math.random } = options;
  if (baseMs < 0 || factor < 1 || maxMs < 0) {
    throw new RangeError("backoff needs baseMs >= 0, factor >= 1 and maxMs >= 0");
  }
  return (attempt) => {
    const exponent = Math.max(0, attempt - 1);
    const delay = Math.min(maxMs, baseMs * factor ** exponent);
    return jitter === "full" ? Math.floor(random() * delay) : delay;
  };
}
