import type { Redis } from "ioredis";
import type { FailOutcome, Job, JobState, NewJob, QueueCounts, RequeueResult, Storage } from "../types.js";
import * as lua from "./lua.js";

const VISIBILITY_ERROR = "visibility timeout expired";

const SCRIPTS = {
  jqEnqueue: lua.ENQUEUE,
  jqClaim: lua.CLAIM,
  jqAck: lua.ACK,
  jqFail: lua.FAIL,
  jqExtendLease: lua.EXTEND_LEASE,
  jqRequeueExpired: lua.REQUEUE_EXPIRED,
  jqRetryDead: lua.RETRY_DEAD,
} as const;

type ScriptName = keyof typeof SCRIPTS;
type ScriptRunner = (...args: (string | number)[]) => Promise<unknown>;

/** The caller owns the ioredis connection and closes it. */
export class RedisStorage implements Storage {
  private readonly keys: string[];
  private readonly jobPrefix: string;

  constructor(
    private readonly redis: Redis,
    queueName: string,
  ) {
    // The braces are a Redis Cluster hash tag: a multi-key script needs all keys in one slot.
    const base = `jq:{${queueName}}`;
    this.keys = [`${base}:scheduled`, `${base}:active`, `${base}:dead`, `${base}:stats`, `${base}:seq`];
    this.jobPrefix = `${base}:job:`;

    for (const [name, script] of Object.entries(SCRIPTS)) {
      redis.defineCommand(name, { lua: script, numberOfKeys: this.keys.length });
    }
  }

  async enqueue(job: NewJob, now: number): Promise<string> {
    const id = await this.run("jqEnqueue", job.name, JSON.stringify(job.payload), job.maxAttempts, now, job.runAt);
    return String(id);
  }

  async claim(now: number, visibilityTimeoutMs: number): Promise<Job | null> {
    const fields = await this.run("jqClaim", now, visibilityTimeoutMs);
    return Array.isArray(fields) ? parseJob(pairsToRecord(fields)) : null;
  }

  async ack(id: string, attempt: number): Promise<boolean> {
    return (await this.run("jqAck", id, attempt)) === 1;
  }

  async fail(id: string, attempt: number, error: string, now: number, retryAt: number): Promise<FailOutcome> {
    const code = await this.run("jqFail", id, attempt, error, now, retryAt);
    return code === 1 ? "retried" : code === 2 ? "dead" : "stale";
  }

  async extendLease(id: string, attempt: number, now: number, visibilityTimeoutMs: number): Promise<boolean> {
    return (await this.run("jqExtendLease", id, attempt, now, visibilityTimeoutMs)) === 1;
  }

  async requeueExpired(now: number, limit: number): Promise<RequeueResult> {
    const [requeued, dead] = (await this.run("jqRequeueExpired", now, limit, VISIBILITY_ERROR)) as [number, number];
    return { requeued, dead };
  }

  async getJob(id: string): Promise<Job | null> {
    const record = await this.redis.hgetall(this.jobPrefix + id);
    return record.id ? parseJob(record) : null;
  }

  async counts(now: number): Promise<QueueCounts> {
    const [scheduled, active, dead, stats] = this.keys as [string, string, string, string];
    // MULTI gives one consistent snapshot of all five numbers.
    const replies = await this.redis
      .multi()
      .zcount(scheduled, "-inf", now)
      .zcard(scheduled)
      .zcard(active)
      .zcard(dead)
      .hget(stats, "completed")
      .exec();
    if (!replies) throw new Error("counts: Redis transaction was aborted");
    const [ready, total, activeCount, deadCount, completed] = replies.map(([error, value]) => {
      if (error) throw error;
      return Number(value ?? 0);
    }) as [number, number, number, number, number];
    return { ready, delayed: total - ready, active: activeCount, dead: deadCount, completed };
  }

  async listDead(limit: number): Promise<Job[]> {
    if (limit <= 0) return [];
    const ids = await this.redis.zrange(this.keys[2] as string, 0, limit - 1);
    const jobs = await Promise.all(ids.map((id) => this.getJob(id)));
    return jobs.filter((job): job is Job => job !== null);
  }

  async retryDead(id: string, now: number): Promise<boolean> {
    return (await this.run("jqRetryDead", id, now)) === 1;
  }

  private run(name: ScriptName, ...args: (string | number)[]): Promise<unknown> {
    const command = (this.redis as unknown as Record<ScriptName, ScriptRunner>)[name];
    return command.call(this.redis, ...this.keys, this.jobPrefix, ...args);
  }
}

/** HGETALL inside a script comes back as a flat [field, value, field, value] array. */
function pairsToRecord(pairs: unknown[]): Record<string, string> {
  const record: Record<string, string> = {};
  for (let i = 0; i + 1 < pairs.length; i += 2) {
    record[String(pairs[i])] = String(pairs[i + 1]);
  }
  return record;
}

function parseJob(record: Record<string, string>): Job {
  const job: Job = {
    id: record.id ?? "",
    name: record.name ?? "",
    payload: JSON.parse(record.payload ?? "null"),
    state: record.state as JobState,
    attempts: Number(record.attempts),
    maxAttempts: Number(record.maxAttempts),
    createdAt: Number(record.createdAt),
    runAt: Number(record.runAt),
  };
  if (record.lastError !== undefined) job.lastError = record.lastError;
  return job;
}
