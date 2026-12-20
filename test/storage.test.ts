import { Redis } from "ioredis";
import RedisMock from "ioredis-mock";
import { describe, expect, it } from "vitest";
import { MemoryStorage, RedisStorage } from "../src/index.js";
import { storageContract } from "./storage.contract.js";

storageContract("MemoryStorage", () => new MemoryStorage());

// ioredis-mock runs the real Lua scripts in a JavaScript Lua VM, so no server is needed.
{
  let mock: Redis | undefined;
  storageContract(
    "RedisStorage on ioredis-mock",
    async () => {
      mock = new RedisMock() as unknown as Redis;
      await mock.flushall();
      return new RedisStorage(mock, "test");
    },
    async () => {
      mock?.disconnect();
    },
  );
}

const redisUrl = process.env.REDIS_URL;
if (redisUrl) {
  let redis: Redis | undefined;
  let queueName = "";
  let run = 0;
  storageContract(
    "RedisStorage on a real Redis server",
    async () => {
      redis = new Redis(redisUrl);
      queueName = `test-${process.pid}-${Date.now()}-${run++}`;
      return new RedisStorage(redis, queueName);
    },
    async () => {
      if (!redis) return;
      const keys = await redis.keys(`jq:{${queueName}}:*`);
      if (keys.length > 0) await redis.del(...keys);
      await redis.quit();
    },
  );
} else {
  describe("RedisStorage on a real Redis server", () => {
    it.skip("needs REDIS_URL", () => {});
  });
}

describe("RedisStorage", () => {
  it("keeps two queues on one server apart", async () => {
    const mock = new RedisMock() as unknown as Redis;
    await mock.flushall();
    const emails = new RedisStorage(mock, "emails");
    const reports = new RedisStorage(mock, "reports");

    await emails.enqueue({ name: "send", payload: 1, maxAttempts: 1, runAt: 0 }, 0);

    expect(await reports.claim(10, 1000)).toBeNull();
    expect(await emails.claim(10, 1000)).toMatchObject({ name: "send", payload: 1 });
    mock.disconnect();
  });
});
