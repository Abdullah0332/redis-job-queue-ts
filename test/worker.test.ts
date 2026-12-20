import { afterEach, describe, expect, it } from "vitest";
import { MemoryStorage, Queue, Worker, type Handler, type Job, type WorkerOptions } from "../src/index.js";

// Real timers with short intervals; waits have generous upper bounds so a slow machine is slower, not flaky.

const FAST: WorkerOptions = { pollIntervalMs: 5, reapIntervalMs: 10, backoff: () => 10 };

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function waitFor(condition: () => boolean | Promise<boolean>, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await condition())) {
    if (Date.now() > deadline) throw new Error("waitFor: condition not met in time");
    await sleep(5);
  }
}

function gate(): { promise: Promise<void>; open: () => void } {
  let open = () => {};
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

describe("Worker", () => {
  const workers: Worker<unknown>[] = [];

  function startWorker<T>(storage: MemoryStorage, handler: Handler<T>, options: WorkerOptions = {}): Worker<T> {
    const worker = new Worker<T>(storage, handler, { ...FAST, ...options });
    workers.push(worker as Worker<unknown>);
    worker.start();
    return worker;
  }

  afterEach(async () => {
    await Promise.all(workers.splice(0).map((worker) => worker.stop({ timeoutMs: 0 })));
  });

  it("runs every job once and removes it", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue<number>(storage);
    const seen: number[] = [];
    for (let i = 0; i < 20; i++) await queue.add("n", i);

    startWorker<number>(storage, (job) => {
      seen.push(job.payload);
    }, { concurrency: 4 });

    await waitFor(async () => (await queue.counts()).completed === 20);
    expect([...seen].sort((a, b) => a - b)).toEqual(Array.from({ length: 20 }, (_, i) => i));
    expect(await queue.counts()).toEqual({ ready: 0, delayed: 0, active: 0, dead: 0, completed: 20 });
  });

  it("never runs more jobs at once than the concurrency limit", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    for (let i = 0; i < 12; i++) await queue.add("n", i);
    let running = 0;
    let peak = 0;

    startWorker(storage, async () => {
      running += 1;
      peak = Math.max(peak, running);
      await sleep(10);
      running -= 1;
    }, { concurrency: 3 });

    await waitFor(async () => (await queue.counts()).completed === 12);
    expect(peak).toBe(3);
  });

  it("does not run a delayed job before it is due", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    let ranAt = 0;
    const addedAt = Date.now();
    await queue.add("later", null, { delayMs: 150 });

    startWorker(storage, () => {
      ranAt = Date.now();
    });

    await waitFor(() => ranAt > 0);
    expect(ranAt - addedAt).toBeGreaterThanOrEqual(150);
  });

  it("retries a failing job after the backoff delay, then completes it", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    const attemptTimes: number[] = [];
    const failures: string[] = [];
    await queue.add("flaky", null, { maxAttempts: 5 });

    const worker = startWorker(storage, (job) => {
      attemptTimes.push(Date.now());
      if (job.attempts < 3) throw new Error(`attempt ${job.attempts} failed`);
    }, { backoff: (attempt) => attempt * 40 });
    worker.on("failed", (_job, error, outcome) => failures.push(`${outcome}: ${error.message}`));

    await waitFor(async () => (await queue.counts()).completed === 1);
    expect(failures).toEqual(["retried: attempt 1 failed", "retried: attempt 2 failed"]);
    expect(attemptTimes).toHaveLength(3);
    expect((attemptTimes[1] as number) - (attemptTimes[0] as number)).toBeGreaterThanOrEqual(40);
    expect((attemptTimes[2] as number) - (attemptTimes[1] as number)).toBeGreaterThanOrEqual(80);
  });

  it("dead-letters a job that fails on every attempt, and can retry it later", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    let healthy = false;
    let calls = 0;
    const id = await queue.add("broken", null, { maxAttempts: 3 });

    const worker = startWorker(storage, () => {
      calls += 1;
      if (!healthy) throw new Error("downstream is down");
    });
    const outcomes: string[] = [];
    worker.on("failed", (_job, _error, outcome) => outcomes.push(outcome));

    await waitFor(async () => (await queue.counts()).dead === 1);
    expect(calls).toBe(3);
    expect(outcomes).toEqual(["retried", "retried", "dead"]);
    expect(await queue.deadLetters()).toMatchObject([{ id, attempts: 3, lastError: "downstream is down" }]);

    healthy = true;
    expect(await queue.retryDead(id)).toBe(true);
    await waitFor(async () => (await queue.counts()).completed === 1);
    expect(await queue.deadLetters()).toEqual([]);
  });

  it("treats a non-Error throw as a failure with that message", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    const id = await queue.add("odd", null, { maxAttempts: 1 });

    startWorker(storage, () => {
      throw "plain string";
    });

    await waitFor(async () => (await queue.counts()).dead === 1);
    expect((await queue.getJob(id))?.lastError).toBe("plain string");
  });

  it("redelivers a job when the worker that claimed it dies mid-job", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue<string>(storage);
    const id = await queue.add("report", "payload");
    const forever = gate();
    let firstStarted = false;

    const doomed = startWorker<string>(storage, async () => {
      firstStarted = true;
      await forever.promise;
    }, { visibilityTimeoutMs: 100 });
    await waitFor(() => firstStarted);
    expect(await doomed.stop({ timeoutMs: 0 })).toBe(false);
    expect((await queue.getJob(id))?.state).toBe("active");

    const delivered: Job<string>[] = [];
    startWorker<string>(storage, (job) => {
      delivered.push(job);
    }, { visibilityTimeoutMs: 100 });

    await waitFor(async () => (await queue.counts()).completed === 1);
    expect(delivered).toHaveLength(1);
    expect(delivered[0]).toMatchObject({ id, payload: "payload", attempts: 2 });
  });

  it("ignores the result of a handler that finishes after the job was abandoned", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    const id = await queue.add("slow", null);
    const hold = gate();
    let aborted = false;

    const worker = startWorker(storage, async (_job, { signal }) => {
      signal.addEventListener("abort", () => {
        aborted = true;
      });
      await hold.promise;
    }, { visibilityTimeoutMs: 10_000 });
    await waitFor(async () => (await queue.counts()).active === 1);
    await worker.stop({ timeoutMs: 0 });
    expect(aborted).toBe(true);

    hold.open();
    await sleep(20);
    expect((await queue.getJob(id))?.state).toBe("active");
    expect((await queue.counts()).completed).toBe(0);
  });

  it("keeps a long job hidden by renewing its lease while the handler runs", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    await queue.add("long", null);
    let calls = 0;

    const handler: Handler<unknown> = async () => {
      calls += 1;
      await sleep(240);
    };
    startWorker(storage, handler, { visibilityTimeoutMs: 60 });
    startWorker(storage, handler, { visibilityTimeoutMs: 60 });

    await waitFor(async () => (await queue.counts()).completed === 1);
    expect(calls).toBe(1);
  });

  it("on stop, waits for the running job and claims nothing new", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue<number>(storage);
    const hold = gate();
    const started: number[] = [];
    await queue.add("n", 1);
    await queue.add("n", 2);

    const worker = startWorker<number>(storage, async (job) => {
      started.push(job.payload);
      await hold.promise;
    });
    await waitFor(() => started.length === 1);

    let stopped: boolean | undefined;
    const stopping = worker.stop().then((result) => {
      stopped = result;
    });
    await sleep(30);
    expect(stopped).toBeUndefined();

    hold.open();
    await stopping;
    expect(stopped).toBe(true);
    expect(started).toEqual([1]);
    expect(await queue.counts()).toEqual({ ready: 1, delayed: 0, active: 0, dead: 0, completed: 1 });
  });

  it("can be started again after a stop", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    const worker = startWorker(storage, () => {});
    await worker.stop();

    await queue.add("n", null);
    worker.start();
    await waitFor(async () => (await queue.counts()).completed === 1);
  });

  it("reports a storage error and keeps working", async () => {
    const storage = new MemoryStorage();
    const queue = new Queue(storage);
    const claim = storage.claim.bind(storage);
    let failuresLeft = 2;
    storage.claim = async (now, visibilityTimeoutMs) => {
      if (failuresLeft > 0) {
        failuresLeft -= 1;
        throw new Error("connection reset");
      }
      return claim(now, visibilityTimeoutMs);
    };
    await queue.add("n", null);

    const errors: string[] = [];
    const worker = new Worker(storage, () => {}, FAST);
    workers.push(worker);
    worker.on("error", (error) => errors.push(error.message));
    worker.start();

    await waitFor(async () => (await queue.counts()).completed === 1);
    expect(errors).toEqual(["connection reset", "connection reset"]);
  });

  it("rejects invalid options", () => {
    const storage = new MemoryStorage();
    expect(() => new Worker(storage, () => {}, { concurrency: 0 })).toThrow(RangeError);
    expect(() => new Worker(storage, () => {}, { visibilityTimeoutMs: 0 })).toThrow(RangeError);
    expect(() => new Worker(storage, () => {}, { pollIntervalMs: -5 })).toThrow(RangeError);
  });
});
