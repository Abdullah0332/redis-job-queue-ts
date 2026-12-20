# redis-job-queue-ts

A background job queue library in TypeScript, backed by Redis. A producer writes work down as a job and returns, and separate worker processes run it, retry it when it fails and pick it up again when a worker crashes.

It is a learning project that shows how queues such as BullMQ and SQS keep jobs safe when workers crash. It has not been used in production. For real workloads use BullMQ.

## What it does

- Delayed jobs: a job can be scheduled to run no earlier than some time from now.
- Retries with exponential backoff: a job whose handler throws is retried after 1 s, 2 s, 4 s and so on (configurable, with optional jitter).
- Dead-letter queue: a job that has used all of its attempts is set aside with its last error. It can be inspected and put back.
- Visibility timeout: a claimed job is hidden from other workers for a limited time. If the worker dies, the claim runs out and another worker picks the job up.
- At-least-once delivery: a job is deleted only after its handler has returned. A job can therefore run twice, so handlers have to be idempotent.
- Graceful shutdown: `worker.stop()` stops claiming and waits for the running handlers.

## How it works

### States

A job is in exactly one of three places:

```
            claim                    ack
scheduled ---------> active ------------------> (deleted)
    ^                  |
    |   fail, attempts |  fail or timeout,
    |   left           |  no attempts left
    +------------------+----------------------> dead
    ^                                             |
    +----------------- retryDead -----------------+
```

In Redis each of the three is a sorted set of job ids, and each job is a hash:

| Key | Type | Score |
| --- | --- | --- |
| `jq:{name}:scheduled` | sorted set | time the job may run (`runAt`) |
| `jq:{name}:active` | sorted set | visibility deadline |
| `jq:{name}:dead` | sorted set | time of death |
| `jq:{name}:job:<id>` | hash | job fields |
| `jq:{name}:stats`, `jq:{name}:seq` | hash, counter | completed count, id sequence |

A delayed job and a job waiting out a backoff are the same thing: an entry in `scheduled` with a score in the future. Claiming is `ZRANGEBYSCORE scheduled -inf now LIMIT 0 1`.

### Atomic moves

Every state change removes the id from one set and adds it to another. Done as two commands, a crash in between would lose the job, and two workers could claim the same one. So each change is one Lua script ([src/storage/lua.ts](src/storage/lua.ts)). Redis runs a script without interleaving other commands.

### Visibility timeout and heartbeat

`claim` moves a job to `active` with the score `now + visibilityTimeoutMs`. While the handler runs, the worker pushes that deadline out again every half timeout. A worker that crashes stops doing so. Every worker also runs a reaper once a second that moves `active` entries with a passed deadline back to `scheduled`, or to `dead` if they are out of attempts.

The visibility timeout is therefore how long a crashed worker's job waits before it is redelivered. It does not limit how long a handler may run.

### Stale claims

A worker can stall (long GC pause, network partition), lose its job to another worker and then come back and try to acknowledge it. To stop that, a claim is identified by the job id plus the attempt number, and `ack`, `fail` and `extendLease` do nothing unless that attempt is the one currently active. When a heartbeat finds the claim gone, the handler's `AbortSignal` fires.

### Storage interface

`Queue` and `Worker` talk to a `Storage` interface ([src/types.ts](src/types.ts)) with ten operations. There are two implementations:

- `RedisStorage`: the sorted sets and Lua scripts above.
- `MemoryStorage`: a `Map` in one process, for tests and for trying the library without Redis.

The store never reads a clock. The caller passes the current time into every operation, so the storage tests need no sleeps. One contract test suite ([test/storage.contract.ts](test/storage.contract.ts)) runs against both implementations.

### Layout

```
src/types.ts            Job and the Storage interface
src/queue.ts            producer: add jobs, counts, dead letters
src/worker.ts           consumer: poll loop, heartbeat, reaper, shutdown
src/backoff.ts          exponential backoff with optional jitter
src/storage/memory.ts   in-memory Storage
src/storage/redis.ts    Redis Storage (ioredis)
src/storage/lua.ts      the Lua scripts
examples/basic.ts       producer and worker in one process
experiments/crash-simulation.ts   workers killed mid-job, in one process
```

## How to run

Needs Node 20 or later.

```bash
npm install
npm run example      # in-memory storage, no Redis needed
```

With Redis:

```bash
docker compose up -d
REDIS_URL=redis://localhost:6379 npm run example
```

`.env.example` documents `REDIS_URL`. It is the only setting, and nothing loads `.env` files for you: export the variable or put it on the command line.

Usage:

```ts
import { Redis } from "ioredis";
import { Queue, RedisStorage, Worker, exponentialBackoff } from "redis-job-queue-ts";

const redis = new Redis(process.env.REDIS_URL!);
const storage = new RedisStorage(redis, "emails");

// Producer
const queue = new Queue<{ to: string }>(storage);
await queue.add("welcome", { to: "user-17" });
await queue.add("reminder", { to: "user-17" }, { delayMs: 60_000, maxAttempts: 5 });

// Worker, normally in another process
const worker = new Worker<{ to: string }>(
  storage,
  async (job, { signal }) => {
    await sendMail(job.payload.to, { signal });
  },
  { concurrency: 5, visibilityTimeoutMs: 30_000, backoff: exponentialBackoff({ jitter: "full" }) },
);
worker.on("failed", (job, error, outcome) => console.error(job.id, error.message, outcome));
worker.start();

process.on("SIGTERM", async () => {
  await worker.stop({ timeoutMs: 20_000 });
  await redis.quit();
});
```

The package is not published to npm. To use it from another project, run `npm run build` and install the folder.

## Tests

```bash
npm test             # vitest
npm run typecheck
```

There are 60 tests in four files:

- `storage.test.ts` runs the 17 contract tests three times: against `MemoryStorage`, against `RedisStorage` on [ioredis-mock](https://github.com/stipsan/ioredis-mock), and against `RedisStorage` on a real server if `REDIS_URL` is set. ioredis-mock executes the Lua scripts in a Lua VM written in JavaScript, so the scripts themselves run without a server.
- `worker.test.ts` covers concurrency, delays, retry timing, dead-lettering, redelivery after a worker dies, lease renewal for long jobs and graceful shutdown. It uses real timers with short intervals.
- `queue.test.ts` and `backoff.test.ts` cover the producer API and the backoff maths.

The GitHub Actions workflow ([.github/workflows/ci.yml](.github/workflows/ci.yml)) starts a Redis 7 service container and sets `REDIS_URL`, so in CI the contract tests also run against a real server.

## Results

Everything below was run on 20 December 2026 on macOS with Node 24.11.0, with the in-memory storage. No Redis server was available on that machine.

### Test suite

`npm test`: 59 passed, 1 skipped, in about 1 s. The skipped test is the placeholder for the real-Redis run. Five runs in a row gave the same result.

### Example

`npm run example`, with a 200 ms backoff base:

```
storage: in-memory
    0 ms  sent mail to first (attempt 1)
    0 ms  job 000000000003 failed on attempt 1: mail server did not answer -> retried
    1 ms  job 000000000004 failed on attempt 1: mail server did not answer -> retried
  204 ms  job 000000000003 failed on attempt 2: mail server did not answer -> retried
  204 ms  job 000000000004 failed on attempt 2: mail server did not answer -> dead
  510 ms  sent mail to delayed by 500 ms (attempt 1)
  615 ms  sent mail to succeeds on attempt 3 (attempt 3)
counts: { ready: 0, delayed: 0, active: 0, dead: 1, completed: 3 }
dead letters: [
  {
    id: '000000000004',
    to: 'never succeeds',
    lastError: 'mail server did not answer'
  }
]
```

The millisecond figures differ by a few ms from run to run. Job 3 is retried after 200 ms and then after 400 ms. Job 4 has two attempts and ends in the dead-letter set.

### Crash simulation

`npm run experiment` ([experiments/crash-simulation.ts](experiments/crash-simulation.ts)) is a simulation with synthetic jobs in a single process. It queues 2000 jobs and runs 4 workers with 5 jobs each at a time. Each job has a 2 % chance of killing its worker. A kill is `worker.stop({ timeoutMs: 0 })` while handlers are running: heartbeats stop, nothing is acknowledged, and a replacement worker starts. About half of the kills happen before the job's side effect (a counter increment) and the rest after it. The visibility timeout is 200 ms.

```
storage                        in-memory
jobs                           2000
workers x concurrency          4 x 5
crash probability per job      0.02
worker crashes                 32
  before the side effect       19
  after the side effect        13
jobs acknowledged              2000
jobs dead-lettered             0
jobs never processed           0
jobs processed more than once  13
side effects in total          2013
wall time                      733 ms
```

No job was lost across 32 worker crashes. The 13 crashes that came after the side effect each caused one extra execution, which is what at-least-once means in practice. The random seed is fixed, but timing decides which job draws which number, so the figures can move between runs. In a second check of nine runs on the same machine every run gave the numbers above, apart from the wall time (668 to 733 ms).

What this does not show: it kills workers inside one Node process on the in-memory store. It says nothing about real process kills, network failures or Redis itself. The wall time is not a benchmark.

## Not run yet

- Anything against a real Redis server. The Lua scripts have only run inside ioredis-mock's Lua VM, which can differ from real Redis. To run: `docker compose up -d`, then `REDIS_URL=redis://localhost:6379 npm test`, and the same variable for `npm run example` and `npm run experiment`.
- The CI workflow. It has not run on GitHub because the repository has not been pushed.
- `docker-compose.yml`. Written, not started.
- Throughput and latency. There is no benchmark. It needs a real Redis server and a load script that does not exist yet.
- A crash test with real processes. Killing worker processes with `SIGKILL` against Redis would be a stronger test than the in-process simulation.
- Redis Cluster. The keys of a queue share a hash tag so that they land in one slot, but this was never tried on a cluster.

## Limitations

- Delivery is at-least-once. A handler can run twice for the same job (see the simulation), so it has to be idempotent or check for duplicates itself.
- A job whose worker crashes uses up an attempt. A job that reliably kills its worker ends in the dead-letter set after `maxAttempts`, which is intended, but so does a job that was unlucky several times.
- Workers poll (every 200 ms by default). An idle worker costs one Redis round trip per poll, and a new job waits up to one poll interval.
- Timestamps come from the worker and producer clocks, not from Redis. Clock skew between machines shifts delays and visibility deadlines by the same amount.
- The heartbeat runs on the Node event loop. A handler that blocks the loop for longer than the visibility timeout loses its claim and the job runs a second time elsewhere.
- The scripts build job hash keys from a prefix and do not list them in `KEYS`. That works on a single server and should work on a cluster because of the hash tag, but Redis does not promise it.
- Completed jobs are deleted. There are no return values, no job history and no progress reporting.
- The dead-letter set is never trimmed.
- No priorities, no repeating (cron) jobs, no rate limiting, no deduplication by key.
- `MemoryStorage.claim` scans all jobs. It is meant for tests.

## Next steps

1. Run the contract tests, the example and the simulation against real Redis and record the results here.
2. Add a crash test that kills real worker processes.
3. Write a small benchmark (jobs per second for enqueue and for a no-op handler) and report it with the hardware.
4. Replace polling with a blocking wake-up: a list that producers push to and idle workers `BLPOP` on.
5. Take the time from Redis (`TIME`) inside the scripts to remove the dependence on worker clocks.
6. Deduplication by a caller-supplied job key.

## License

MIT, see [LICENSE](LICENSE).
