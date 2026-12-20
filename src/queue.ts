import type { Job, QueueCounts, Storage } from "./types.js";

export interface QueueOptions {
  /** Attempts a job gets before it is dead-lettered, unless set per job. Default 3. */
  defaultMaxAttempts?: number;
  now?: () => number;
}

export interface AddOptions {
  delayMs?: number;
  maxAttempts?: number;
}

export class Queue<T = unknown> {
  private readonly defaultMaxAttempts: number;
  private readonly now: () => number;

  constructor(
    private readonly storage: Storage,
    options: QueueOptions = {},
  ) {
    this.defaultMaxAttempts = options.defaultMaxAttempts ?? 3;
    this.now = options.now ?? Date.now;
  }

  /** Returns the job id. The payload must be JSON-serialisable. */
  async add(name: string, payload: T, options: AddOptions = {}): Promise<string> {
    const maxAttempts = options.maxAttempts ?? this.defaultMaxAttempts;
    const delayMs = options.delayMs ?? 0;
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new RangeError("maxAttempts must be a positive integer");
    }
    if (!Number.isFinite(delayMs) || delayMs < 0) {
      throw new RangeError("delayMs must be zero or more");
    }
    const now = this.now();
    return this.storage.enqueue({ name, payload, maxAttempts, runAt: now + delayMs }, now);
  }

  getJob(id: string): Promise<Job<T> | null> {
    return this.storage.getJob(id) as Promise<Job<T> | null>;
  }

  counts(): Promise<QueueCounts> {
    return this.storage.counts(this.now());
  }

  /** Dead-lettered jobs, oldest first. */
  deadLetters(limit = 100): Promise<Job<T>[]> {
    return this.storage.listDead(limit) as Promise<Job<T>[]>;
  }

  /** Puts a dead job back in the queue with a fresh attempt budget. */
  retryDead(id: string): Promise<boolean> {
    return this.storage.retryDead(id, this.now());
  }
}
