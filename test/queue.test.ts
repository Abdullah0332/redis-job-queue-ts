import { describe, expect, it } from "vitest";
import { MemoryStorage, Queue } from "../src/index.js";

describe("Queue", () => {
  it("adds a job that is due now with the default attempt budget", async () => {
    const queue = new Queue<{ to: string }>(new MemoryStorage(), { now: () => 1000 });
    const id = await queue.add("email", { to: "a" });

    expect(await queue.getJob(id)).toMatchObject({
      name: "email",
      payload: { to: "a" },
      state: "scheduled",
      maxAttempts: 3,
      runAt: 1000,
    });
    expect(await queue.counts()).toMatchObject({ ready: 1, delayed: 0 });
  });

  it("schedules a delayed job in the future", async () => {
    let now = 1000;
    const queue = new Queue(new MemoryStorage(), { now: () => now });
    const id = await queue.add("email", null, { delayMs: 500 });

    expect((await queue.getJob(id))?.runAt).toBe(1500);
    expect(await queue.counts()).toMatchObject({ ready: 0, delayed: 1 });
    now = 1500;
    expect(await queue.counts()).toMatchObject({ ready: 1, delayed: 0 });
  });

  it("lets a job override the default attempt budget", async () => {
    const queue = new Queue(new MemoryStorage(), { defaultMaxAttempts: 5 });
    expect((await queue.getJob(await queue.add("a", null)))?.maxAttempts).toBe(5);
    expect((await queue.getJob(await queue.add("b", null, { maxAttempts: 1 })))?.maxAttempts).toBe(1);
  });

  it("rejects invalid options", async () => {
    const queue = new Queue(new MemoryStorage());
    await expect(queue.add("a", null, { maxAttempts: 0 })).rejects.toThrow(RangeError);
    await expect(queue.add("a", null, { maxAttempts: 1.5 })).rejects.toThrow(RangeError);
    await expect(queue.add("a", null, { delayMs: -1 })).rejects.toThrow(RangeError);
  });

  it("returns null for an unknown job", async () => {
    expect(await new Queue(new MemoryStorage()).getJob("000000000042")).toBeNull();
  });
});
