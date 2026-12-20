/**
 * In-process simulation with synthetic jobs. A "crash" is a worker stopped with no grace
 * period mid-handler: heartbeats stop and nothing is acknowledged, as with a killed process.
 */
import { Redis } from "ioredis";
import { MemoryStorage, Queue, RedisStorage, Worker, type Storage } from "../src/index.js";

const JOBS = 2000;
const WORKERS = 4;
const CONCURRENCY = 5;
const CRASH_PROBABILITY = 0.02;
const VISIBILITY_TIMEOUT_MS = 200;
const WORK_MS = 2;
const SEED = 42;

/** mulberry32, seeded so every run draws the same random numbers. */
function seededRandom(seed: number): () => number {
  let state = seed;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const redisUrl = process.env.REDIS_URL;
const redis = redisUrl ? new Redis(redisUrl) : undefined;
const storage: Storage = redis
  ? new RedisStorage(redis, `crash-simulation-${Date.now()}`)
  : new MemoryStorage();

const random = seededRandom(SEED);
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const never = new Promise<void>(() => {});

const effects = new Array<number>(JOBS).fill(0);
let crashesBeforeEffect = 0;
let crashesAfterEffect = 0;
const live = new Set<Worker<number>>();

function spawnWorker(): void {
  const worker: Worker<number> = new Worker<number>(
    storage,
    async (job) => {
      await sleep(WORK_MS);
      // A killed process runs no more code, so the other jobs of a crashed worker stop here.
      if (!live.has(worker)) await never;
      const crash = random() < CRASH_PROBABILITY;
      const afterEffect = crash && random() < 0.5;
      if (!crash || afterEffect) effects[job.payload] = (effects[job.payload] ?? 0) + 1;
      if (!crash) return;

      if (afterEffect) crashesAfterEffect += 1;
      else crashesBeforeEffect += 1;
      // Stopping the worker abandons every job it is running, not only this one.
      live.delete(worker);
      void worker.stop({ timeoutMs: 0 });
      spawnWorker();
      await never;
    },
    {
      concurrency: CONCURRENCY,
      visibilityTimeoutMs: VISIBILITY_TIMEOUT_MS,
      pollIntervalMs: 5,
      reapIntervalMs: 20,
    },
  );
  live.add(worker);
  worker.start();
}

const queue = new Queue<number>(storage, { defaultMaxAttempts: 10 });
for (let i = 0; i < JOBS; i++) await queue.add("work", i);

const startedAt = Date.now();
for (let i = 0; i < WORKERS; i++) spawnWorker();

for (;;) {
  const counts = await queue.counts();
  if (counts.ready + counts.delayed + counts.active === 0) break;
  await sleep(20);
}
const elapsedMs = Date.now() - startedAt;
await Promise.all([...live].map((worker) => worker.stop()));

const counts = await queue.counts();
const neverProcessed = effects.filter((n) => n === 0).length;
const duplicated = effects.filter((n) => n > 1).length;
const totalEffects = effects.reduce((sum, n) => sum + n, 0);

console.log(`storage                        ${redis ? "Redis" : "in-memory"}`);
console.log(`jobs                           ${JOBS}`);
console.log(`workers x concurrency          ${WORKERS} x ${CONCURRENCY}`);
console.log(`crash probability per job      ${CRASH_PROBABILITY}`);
console.log(`worker crashes                 ${crashesBeforeEffect + crashesAfterEffect}`);
console.log(`  before the side effect       ${crashesBeforeEffect}`);
console.log(`  after the side effect        ${crashesAfterEffect}`);
console.log(`jobs acknowledged              ${counts.completed}`);
console.log(`jobs dead-lettered             ${counts.dead}`);
console.log(`jobs never processed           ${neverProcessed}`);
console.log(`jobs processed more than once  ${duplicated}`);
console.log(`side effects in total          ${totalEffects}`);
console.log(`wall time                      ${elapsedMs} ms`);

await redis?.quit();
if (neverProcessed > 0 || counts.completed + counts.dead !== JOBS) {
  console.error("FAILED: a job was lost");
  process.exitCode = 1;
}
