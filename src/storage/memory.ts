import type { FailOutcome, Job, NewJob, QueueCounts, RequeueResult, Storage } from "../types.js";

const VISIBILITY_ERROR = "visibility timeout expired";

interface Entry {
  job: Job;
  leaseUntil: number;
  diedAt: number;
}

/**
 * In-process Storage for tests and for running without Redis. No method awaits, so each
 * runs to completion and is atomic.
 */
export class MemoryStorage implements Storage {
  private readonly entries = new Map<string, Entry>();
  private seq = 0;
  private completed = 0;

  async enqueue(job: NewJob, now: number): Promise<string> {
    const id = formatId(++this.seq);
    this.entries.set(id, {
      job: {
        id,
        name: job.name,
        // Round-trip through JSON so the stored payload behaves as it would in Redis.
        payload: JSON.parse(JSON.stringify(job.payload)),
        state: "scheduled",
        attempts: 0,
        maxAttempts: job.maxAttempts,
        createdAt: now,
        runAt: job.runAt,
      },
      leaseUntil: 0,
      diedAt: 0,
    });
    return id;
  }

  async claim(now: number, visibilityTimeoutMs: number): Promise<Job | null> {
    let next: Entry | undefined;
    for (const entry of this.entries.values()) {
      const { job } = entry;
      if (job.state !== "scheduled" || job.runAt > now) continue;
      if (!next || job.runAt < next.job.runAt || (job.runAt === next.job.runAt && job.id < next.job.id)) {
        next = entry;
      }
    }
    if (!next) return null;
    next.job.state = "active";
    next.job.attempts += 1;
    next.leaseUntil = now + visibilityTimeoutMs;
    return { ...next.job };
  }

  async ack(id: string, attempt: number): Promise<boolean> {
    if (!this.holdsLease(id, attempt)) return false;
    this.entries.delete(id);
    this.completed += 1;
    return true;
  }

  async fail(id: string, attempt: number, error: string, now: number, retryAt: number): Promise<FailOutcome> {
    const entry = this.holdsLease(id, attempt);
    if (!entry) return "stale";
    entry.job.lastError = error;
    if (entry.job.attempts >= entry.job.maxAttempts) {
      this.bury(entry, now);
      return "dead";
    }
    entry.job.state = "scheduled";
    entry.job.runAt = retryAt;
    return "retried";
  }

  async extendLease(id: string, attempt: number, now: number, visibilityTimeoutMs: number): Promise<boolean> {
    const entry = this.holdsLease(id, attempt);
    if (!entry) return false;
    entry.leaseUntil = now + visibilityTimeoutMs;
    return true;
  }

  async requeueExpired(now: number, limit: number): Promise<RequeueResult> {
    const result: RequeueResult = { requeued: 0, dead: 0 };
    for (const entry of this.entries.values()) {
      if (result.requeued + result.dead >= limit) break;
      if (entry.job.state !== "active" || entry.leaseUntil > now) continue;
      if (entry.job.attempts >= entry.job.maxAttempts) {
        entry.job.lastError = VISIBILITY_ERROR;
        this.bury(entry, now);
        result.dead += 1;
      } else {
        entry.job.state = "scheduled";
        entry.job.runAt = now;
        result.requeued += 1;
      }
    }
    return result;
  }

  async getJob(id: string): Promise<Job | null> {
    const entry = this.entries.get(id);
    return entry ? { ...entry.job } : null;
  }

  async counts(now: number): Promise<QueueCounts> {
    const counts: QueueCounts = { ready: 0, delayed: 0, active: 0, dead: 0, completed: this.completed };
    for (const { job } of this.entries.values()) {
      if (job.state === "active") counts.active += 1;
      else if (job.state === "dead") counts.dead += 1;
      else if (job.runAt <= now) counts.ready += 1;
      else counts.delayed += 1;
    }
    return counts;
  }

  async listDead(limit: number): Promise<Job[]> {
    return [...this.entries.values()]
      .filter((entry) => entry.job.state === "dead")
      .sort((a, b) => a.diedAt - b.diedAt || (a.job.id < b.job.id ? -1 : 1))
      .slice(0, limit)
      .map((entry) => ({ ...entry.job }));
  }

  async retryDead(id: string, now: number): Promise<boolean> {
    const entry = this.entries.get(id);
    if (!entry || entry.job.state !== "dead") return false;
    entry.job.state = "scheduled";
    entry.job.attempts = 0;
    entry.job.runAt = now;
    return true;
  }

  private holdsLease(id: string, attempt: number): Entry | undefined {
    const entry = this.entries.get(id);
    if (!entry || entry.job.state !== "active" || entry.job.attempts !== attempt) return undefined;
    return entry;
  }

  private bury(entry: Entry, now: number): void {
    entry.job.state = "dead";
    entry.diedAt = now;
  }
}

/** Zero-padded so that ids sort in creation order, as they do in Redis. */
export function formatId(seq: number): string {
  return String(seq).padStart(12, "0");
}
