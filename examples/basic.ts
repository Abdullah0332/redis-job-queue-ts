import { Redis } from "ioredis";
import { exponentialBackoff, MemoryStorage, Queue, RedisStorage, Worker, type Storage } from "../src/index.js";

interface EmailJob {
  to: string;
  failUntilAttempt?: number;
}

const redisUrl = process.env.REDIS_URL;
const redis = redisUrl ? new Redis(redisUrl) : undefined;
const storage: Storage = redis ? new RedisStorage(redis, "example") : new MemoryStorage();
console.log(`storage: ${redis ? "Redis" : "in-memory"}`);

const queue = new Queue<EmailJob>(storage);
const startedAt = Date.now();
const elapsed = () => `${String(Date.now() - startedAt).padStart(5)} ms`;

const worker = new Worker<EmailJob>(
  storage,
  async (job) => {
    if (job.attempts < (job.payload.failUntilAttempt ?? 0)) {
      throw new Error("mail server did not answer");
    }
    console.log(`${elapsed()}  sent mail to ${job.payload.to} (attempt ${job.attempts})`);
  },
  {
    concurrency: 2,
    pollIntervalMs: 50,
    backoff: exponentialBackoff({ baseMs: 200 }),
  },
);
worker.on("failed", (job, error, outcome) => {
  console.log(`${elapsed()}  job ${job.id} failed on attempt ${job.attempts}: ${error.message} -> ${outcome}`);
});

await queue.add("email", { to: "first" });
await queue.add("email", { to: "delayed by 500 ms" }, { delayMs: 500 });
await queue.add("email", { to: "succeeds on attempt 3", failUntilAttempt: 3 });
await queue.add("email", { to: "never succeeds", failUntilAttempt: 99 }, { maxAttempts: 2 });

worker.start();

for (;;) {
  const counts = await queue.counts();
  if (counts.ready + counts.delayed + counts.active === 0) break;
  await new Promise((resolve) => setTimeout(resolve, 50));
}

await worker.stop();
console.log("counts:", await queue.counts());
console.log(
  "dead letters:",
  (await queue.deadLetters()).map((job) => ({ id: job.id, to: job.payload.to, lastError: job.lastError })),
);
await redis?.quit();
