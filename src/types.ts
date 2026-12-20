export type JobState = "scheduled" | "active" | "dead";

/** A job as stored. Completed jobs are deleted, so they have no state here. */
export interface Job<T = unknown> {
  id: string;
  name: string;
  payload: T;
  state: JobState;
  /** How many times the job has been handed to a worker. Incremented on claim. */
  attempts: number;
  maxAttempts: number;
  createdAt: number;
  /** Earliest time (ms since epoch) at which the job may be claimed. */
  runAt: number;
  lastError?: string;
}

export interface NewJob {
  name: string;
  payload: unknown;
  maxAttempts: number;
  runAt: number;
}

export interface QueueCounts {
  /** Scheduled and due now. */
  ready: number;
  /** Scheduled for a later time (delayed jobs and jobs waiting out a backoff). */
  delayed: number;
  active: number;
  dead: number;
  /** Jobs acknowledged since the queue was created. */
  completed: number;
}

export type FailOutcome = "retried" | "dead" | "stale";

export interface RequeueResult {
  requeued: number;
  dead: number;
}

/**
 * Every operation is atomic and takes the time from the caller. `ack`, `fail` and
 * `extendLease` do nothing unless (id, attempt) is the attempt currently active.
 */
export interface Storage {
  enqueue(job: NewJob, now: number): Promise<string>;

  /** Takes the due job with the earliest runAt and hides it until `now + visibilityTimeoutMs`. */
  claim(now: number, visibilityTimeoutMs: number): Promise<Job | null>;

  /** Deletes the job. False if the claim is stale. */
  ack(id: string, attempt: number): Promise<boolean>;

  /** Reschedules the job at `retryAt`, or dead-letters it if it is out of attempts. */
  fail(id: string, attempt: number, error: string, now: number, retryAt: number): Promise<FailOutcome>;

  extendLease(id: string, attempt: number, now: number, visibilityTimeoutMs: number): Promise<boolean>;

  /** Reschedules active jobs whose visibility deadline has passed, or dead-letters them. */
  requeueExpired(now: number, limit: number): Promise<RequeueResult>;

  getJob(id: string): Promise<Job | null>;
  counts(now: number): Promise<QueueCounts>;
  listDead(limit: number): Promise<Job[]>;

  retryDead(id: string, now: number): Promise<boolean>;
}
