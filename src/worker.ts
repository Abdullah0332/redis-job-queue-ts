import { EventEmitter } from "node:events";
import { exponentialBackoff, type BackoffFn } from "./backoff.js";
import type { Job, Storage } from "./types.js";

export interface JobContext {
  /** Aborted when the worker no longer owns the job: the lease was lost or `stop` timed out. */
  signal: AbortSignal;
}

export type Handler<T> = (job: Job<T>, context: JobContext) => Promise<void> | void;

export interface WorkerOptions {
  /** How many jobs run at once in this worker. Default 1. */
  concurrency?: number;
  /** How long a claimed job stays hidden from other workers without a heartbeat. Default 30 s. */
  visibilityTimeoutMs?: number;
  /** How long to sleep when the queue is empty. Default 200 ms. */
  pollIntervalMs?: number;
  /** How often to look for jobs abandoned by crashed workers. Default 1 s. */
  reapIntervalMs?: number;
  /** Delay before a failed job is retried. Default: 1 s, doubling, capped at 5 minutes. */
  backoff?: BackoffFn;
  now?: () => number;
}

export interface WorkerEvents<T> {
  completed: [job: Job<T>];
  /** The handler threw. `outcome` says whether the job will run again. */
  failed: [job: Job<T>, error: Error, outcome: "retried" | "dead"];
  /** A storage call failed. The worker keeps running. */
  error: [error: Error];
}

const REAP_BATCH = 100;

export class Worker<T = unknown> extends EventEmitter<WorkerEvents<T>> {
  private readonly concurrency: number;
  private readonly visibilityTimeoutMs: number;
  private readonly pollIntervalMs: number;
  private readonly reapIntervalMs: number;
  private readonly backoff: BackoffFn;
  private readonly now: () => number;

  private running = false;
  private loopDone: Promise<void> = Promise.resolve();
  private readonly inFlight = new Map<Promise<void>, AbortController>();
  private lastReapAt = Number.NEGATIVE_INFINITY;
  private wake: (() => void) | undefined;

  constructor(
    private readonly storage: Storage,
    private readonly handler: Handler<T>,
    options: WorkerOptions = {},
  ) {
    super();
    this.concurrency = options.concurrency ?? 1;
    this.visibilityTimeoutMs = options.visibilityTimeoutMs ?? 30_000;
    this.pollIntervalMs = options.pollIntervalMs ?? 200;
    this.reapIntervalMs = options.reapIntervalMs ?? 1000;
    this.backoff = options.backoff ?? exponentialBackoff();
    this.now = options.now ?? Date.now;
    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new RangeError("concurrency must be a positive integer");
    }
    if (!(this.visibilityTimeoutMs > 0) || !(this.pollIntervalMs > 0) || !(this.reapIntervalMs > 0)) {
      throw new RangeError("visibilityTimeoutMs, pollIntervalMs and reapIntervalMs must be positive");
    }
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loopDone = this.loop();
  }

  /**
   * Stops claiming and waits for running handlers. Resolves false if `timeoutMs` passes
   * first; those jobs are abandoned and redelivered after their visibility timeout.
   */
  async stop(options: { timeoutMs?: number } = {}): Promise<boolean> {
    const timeoutMs = options.timeoutMs ?? 30_000;
    this.running = false;
    this.wake?.();
    await this.loopDone;
    if (this.inFlight.size === 0) return true;

    let timer: NodeJS.Timeout | undefined;
    const timedOut = new Promise<false>((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
    });
    const drained = Promise.all(this.inFlight.keys()).then(() => true as const);
    const finished = await Promise.race([drained, timedOut]);
    clearTimeout(timer);
    if (!finished) {
      for (const controller of this.inFlight.values()) {
        controller.abort(new Error("worker stopped before the job finished"));
      }
    }
    return finished;
  }

  private async loop(): Promise<void> {
    while (this.running) {
      try {
        await this.reapIfDue();
        if (this.inFlight.size >= this.concurrency) {
          await this.sleep(this.pollIntervalMs);
          continue;
        }
        const job = await this.storage.claim(this.now(), this.visibilityTimeoutMs);
        if (job) {
          // Claimed jobs always run, even if stop() was called during the claim.
          this.track(job as Job<T>);
        } else {
          await this.sleep(this.pollIntervalMs);
        }
      } catch (error) {
        this.report(error);
        await this.sleep(this.pollIntervalMs);
      }
    }
  }

  /** Every worker reaps. requeueExpired is atomic, so several doing it at once is safe. */
  private async reapIfDue(): Promise<void> {
    const now = this.now();
    if (now - this.lastReapAt < this.reapIntervalMs) return;
    this.lastReapAt = now;
    await this.storage.requeueExpired(now, REAP_BATCH);
  }

  private track(job: Job<T>): void {
    const controller = new AbortController();
    const done = this.run(job, controller).finally(() => {
      this.inFlight.delete(done);
      this.wake?.();
    });
    this.inFlight.set(done, controller);
  }

  private async run(job: Job<T>, controller: AbortController): Promise<void> {
    const { signal } = controller;
    const heartbeat = setInterval(() => {
      this.storage
        .extendLease(job.id, job.attempts, this.now(), this.visibilityTimeoutMs)
        .then((held) => {
          if (!held) controller.abort(new Error("lease lost to another worker"));
        })
        .catch((error) => this.report(error));
    }, this.visibilityTimeoutMs / 2);
    signal.addEventListener("abort", () => clearInterval(heartbeat), { once: true });

    let failure: Error | undefined;
    try {
      await this.handler(job, { signal });
    } catch (error) {
      failure = toError(error);
    }
    clearInterval(heartbeat);

    // The job belongs to someone else now (or will soon). Leave it alone.
    if (signal.aborted) return;

    try {
      if (!failure) {
        if (await this.storage.ack(job.id, job.attempts)) this.emit("completed", job);
        return;
      }
      const now = this.now();
      const retryAt = now + this.backoff(job.attempts);
      const outcome = await this.storage.fail(job.id, job.attempts, failure.message, now, retryAt);
      if (outcome !== "stale") this.emit("failed", job, failure, outcome);
    } catch (error) {
      // The job stays active and is redelivered after its visibility timeout.
      this.report(error);
    }
  }

  /** Resolves after `ms`, or earlier if a job finishes or stop() is called. */
  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const finish = () => {
        clearTimeout(timer);
        this.wake = undefined;
        resolve();
      };
      const timer = setTimeout(finish, ms);
      this.wake = finish;
    });
  }

  private report(error: unknown): void {
    // EventEmitter throws on an "error" event nobody listens to, which would kill the loop.
    if (this.listenerCount("error") > 0) this.emit("error", toError(error));
    else console.error("[worker]", error);
  }
}

function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}
