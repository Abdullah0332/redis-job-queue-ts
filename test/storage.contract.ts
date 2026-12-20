import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { NewJob, Storage } from "../src/index.js";

const VISIBILITY = 1000;

function newJob(overrides: Partial<NewJob> = {}): NewJob {
  return { name: "email", payload: { to: "a" }, maxAttempts: 3, runAt: 0, ...overrides };
}

/** Runs once per Storage implementation, so MemoryStorage cannot drift from RedisStorage. */
export function storageContract(
  label: string,
  create: () => Promise<Storage> | Storage,
  cleanup: () => Promise<void> = async () => {},
): void {
  describe(`${label}: storage contract`, () => {
    let storage: Storage;

    beforeEach(async () => {
      storage = await create();
    });
    afterEach(cleanup);

    it("stores a job and hands it out with its payload", async () => {
      const id = await storage.enqueue(newJob({ payload: { to: "a", n: [1, 2] } }), 5);
      expect(await storage.getJob(id)).toEqual({
        id,
        name: "email",
        payload: { to: "a", n: [1, 2] },
        state: "scheduled",
        attempts: 0,
        maxAttempts: 3,
        createdAt: 5,
        runAt: 0,
      });

      const job = await storage.claim(10, VISIBILITY);
      expect(job).toMatchObject({ id, state: "active", attempts: 1, payload: { to: "a", n: [1, 2] } });
    });

    it("returns null when nothing is due", async () => {
      expect(await storage.claim(10, VISIBILITY)).toBeNull();
    });

    it("does not hand out a delayed job before its time", async () => {
      const id = await storage.enqueue(newJob({ runAt: 500 }), 0);
      expect(await storage.claim(499, VISIBILITY)).toBeNull();
      expect((await storage.claim(500, VISIBILITY))?.id).toBe(id);
    });

    it("hands out jobs by runAt, then in the order they were added", async () => {
      const late = await storage.enqueue(newJob({ runAt: 30 }), 0);
      const firstAt10 = await storage.enqueue(newJob({ runAt: 10 }), 0);
      const secondAt10 = await storage.enqueue(newJob({ runAt: 10 }), 0);

      const order = [];
      for (let i = 0; i < 3; i++) order.push((await storage.claim(100, VISIBILITY))?.id);
      expect(order).toEqual([firstAt10, secondAt10, late]);
    });

    it("gives a job to only one of many concurrent claimers", async () => {
      for (let i = 0; i < 5; i++) await storage.enqueue(newJob(), 0);
      const claims = await Promise.all(Array.from({ length: 20 }, () => storage.claim(10, VISIBILITY)));
      const ids = claims.filter((job) => job !== null).map((job) => job.id);
      expect(ids).toHaveLength(5);
      expect(new Set(ids).size).toBe(5);
    });

    it("deletes a job on ack and counts it as completed", async () => {
      const id = await storage.enqueue(newJob(), 0);
      await storage.claim(10, VISIBILITY);
      expect(await storage.ack(id, 1)).toBe(true);
      expect(await storage.getJob(id)).toBeNull();
      expect(await storage.counts(10)).toEqual({ ready: 0, delayed: 0, active: 0, dead: 0, completed: 1 });
    });

    it("reschedules a failed job at retryAt and records the error", async () => {
      const id = await storage.enqueue(newJob(), 0);
      await storage.claim(10, VISIBILITY);
      expect(await storage.fail(id, 1, "boom", 20, 520)).toBe("retried");
      expect(await storage.getJob(id)).toMatchObject({ state: "scheduled", runAt: 520, lastError: "boom", attempts: 1 });

      expect(await storage.claim(519, VISIBILITY)).toBeNull();
      expect(await storage.claim(520, VISIBILITY)).toMatchObject({ id, attempts: 2 });
    });

    it("moves a job to the dead-letter set when its last attempt fails", async () => {
      const id = await storage.enqueue(newJob({ maxAttempts: 2 }), 0);
      await storage.claim(10, VISIBILITY);
      expect(await storage.fail(id, 1, "first", 20, 20)).toBe("retried");
      await storage.claim(30, VISIBILITY);
      expect(await storage.fail(id, 2, "second", 40, 40)).toBe("dead");

      expect(await storage.claim(1_000_000, VISIBILITY)).toBeNull();
      expect(await storage.listDead(10)).toMatchObject([{ id, state: "dead", attempts: 2, lastError: "second" }]);
      expect(await storage.counts(50)).toMatchObject({ ready: 0, active: 0, dead: 1 });
    });

    it("requeues an active job whose visibility timeout has passed", async () => {
      const id = await storage.enqueue(newJob(), 0);
      await storage.claim(10, VISIBILITY);

      expect(await storage.requeueExpired(10 + VISIBILITY - 1, 10)).toEqual({ requeued: 0, dead: 0 });
      expect(await storage.claim(10 + VISIBILITY - 1, VISIBILITY)).toBeNull();

      expect(await storage.requeueExpired(10 + VISIBILITY, 10)).toEqual({ requeued: 1, dead: 0 });
      expect(await storage.claim(10 + VISIBILITY, VISIBILITY)).toMatchObject({ id, attempts: 2 });
    });

    it("dead-letters an expired job that is out of attempts", async () => {
      const id = await storage.enqueue(newJob({ maxAttempts: 1 }), 0);
      await storage.claim(10, VISIBILITY);
      expect(await storage.requeueExpired(5000, 10)).toEqual({ requeued: 0, dead: 1 });
      expect(await storage.getJob(id)).toMatchObject({ state: "dead", lastError: "visibility timeout expired" });
    });

    it("respects the limit when requeueing expired jobs", async () => {
      for (let i = 0; i < 3; i++) await storage.enqueue(newJob(), 0);
      for (let i = 0; i < 3; i++) await storage.claim(10, VISIBILITY);
      expect(await storage.requeueExpired(5000, 2)).toEqual({ requeued: 2, dead: 0 });
      expect(await storage.requeueExpired(5000, 2)).toEqual({ requeued: 1, dead: 0 });
    });

    it("keeps a job hidden for longer when the lease is extended", async () => {
      const id = await storage.enqueue(newJob(), 0);
      await storage.claim(10, VISIBILITY);
      expect(await storage.extendLease(id, 1, 900, VISIBILITY)).toBe(true);
      expect(await storage.requeueExpired(1500, 10)).toEqual({ requeued: 0, dead: 0 });
      expect(await storage.requeueExpired(1900, 10)).toEqual({ requeued: 1, dead: 0 });
    });

    it("ignores ack, fail and extendLease from a worker that lost its claim", async () => {
      const id = await storage.enqueue(newJob(), 0);
      await storage.claim(10, VISIBILITY);
      await storage.requeueExpired(2000, 10);
      await storage.claim(2000, VISIBILITY);

      expect(await storage.ack(id, 1)).toBe(false);
      expect(await storage.fail(id, 1, "late", 2100, 2100)).toBe("stale");
      expect(await storage.extendLease(id, 1, 2100, VISIBILITY)).toBe(false);
      expect(await storage.getJob(id)).toMatchObject({ state: "active", attempts: 2 });

      expect(await storage.ack(id, 2)).toBe(true);
    });

    it("ignores ack for a job that is not active or does not exist", async () => {
      const id = await storage.enqueue(newJob(), 0);
      expect(await storage.ack(id, 0)).toBe(false);
      expect(await storage.ack("000000009999", 1)).toBe(false);
      expect(await storage.getJob(id)).toMatchObject({ state: "scheduled" });
    });

    it("puts a dead job back in the queue with a fresh attempt budget", async () => {
      const id = await storage.enqueue(newJob({ maxAttempts: 1 }), 0);
      await storage.claim(10, VISIBILITY);
      await storage.fail(id, 1, "boom", 20, 20);

      expect(await storage.retryDead(id, 100)).toBe(true);
      expect(await storage.listDead(10)).toEqual([]);
      expect(await storage.claim(100, VISIBILITY)).toMatchObject({ id, attempts: 1 });
      expect(await storage.retryDead(id, 100)).toBe(false);
    });

    it("lists dead jobs oldest first, up to the limit", async () => {
      const ids = [];
      for (let i = 0; i < 3; i++) ids.push(await storage.enqueue(newJob({ maxAttempts: 1 }), 0));
      for (let i = 0; i < 3; i++) await storage.claim(10, VISIBILITY);
      await storage.fail(ids[2] as string, 1, "x", 100, 100);
      await storage.fail(ids[0] as string, 1, "x", 200, 200);
      await storage.fail(ids[1] as string, 1, "x", 300, 300);

      expect((await storage.listDead(10)).map((job) => job.id)).toEqual([ids[2], ids[0], ids[1]]);
      expect(await storage.listDead(2)).toHaveLength(2);
      expect(await storage.listDead(0)).toEqual([]);
    });

    it("counts ready, delayed, active and dead jobs separately", async () => {
      await storage.enqueue(newJob(), 0);
      await storage.enqueue(newJob(), 0);
      await storage.enqueue(newJob({ runAt: 9999 }), 0);
      const doomed = await storage.enqueue(newJob({ maxAttempts: 1, runAt: -1 }), 0);
      await storage.claim(10, VISIBILITY);
      await storage.fail(doomed, 1, "boom", 10, 10);
      await storage.claim(10, VISIBILITY);

      expect(await storage.counts(10)).toEqual({ ready: 1, delayed: 1, active: 1, dead: 1, completed: 0 });
    });
  });
}
