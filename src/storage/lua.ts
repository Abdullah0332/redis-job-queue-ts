/**
 * Redis runs a script as one atomic step, so a job is never seen half-moved between two sets.
 *
 *   KEYS[1] scheduled   sorted set, score = runAt
 *   KEYS[2] active      sorted set, score = visibility deadline
 *   KEYS[3] dead        sorted set, score = time of death
 *   KEYS[4] stats       hash, field "completed"
 *   KEYS[5] seq         counter used to build job ids
 *   ARGV[1]             prefix of the per-job hash keys
 */

/** ARGV: prefix, name, payload, maxAttempts, now, runAt. Returns the new id. */
export const ENQUEUE = `
local seq = redis.call('INCR', KEYS[5])
local id = string.format('%012d', seq)
redis.call('HSET', ARGV[1] .. id,
  'id', id, 'name', ARGV[2], 'payload', ARGV[3], 'state', 'scheduled',
  'attempts', 0, 'maxAttempts', ARGV[4], 'createdAt', ARGV[5], 'runAt', ARGV[6])
redis.call('ZADD', KEYS[1], ARGV[6], id)
return id
`;

/** ARGV: prefix, now, visibilityTimeoutMs. Returns the job hash or false. */
export const CLAIM = `
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[2], 'LIMIT', 0, 1)
local id = due[1]
if not id then return false end
local key = ARGV[1] .. id
redis.call('ZREM', KEYS[1], id)
redis.call('ZADD', KEYS[2], tonumber(ARGV[2]) + tonumber(ARGV[3]), id)
redis.call('HINCRBY', key, 'attempts', 1)
redis.call('HSET', key, 'state', 'active')
return redis.call('HGETALL', key)
`;

// Shared guard: the caller must still hold the claim it was given.
const HOLDS_LEASE = `
local key = ARGV[1] .. ARGV[2]
if not redis.call('ZSCORE', KEYS[2], ARGV[2]) then return 0 end
if redis.call('HGET', key, 'attempts') ~= ARGV[3] then return 0 end
`;

/** ARGV: prefix, id, attempt. Returns 1 if acknowledged, 0 if the claim is stale. */
export const ACK = `${HOLDS_LEASE}
redis.call('ZREM', KEYS[2], ARGV[2])
redis.call('DEL', key)
redis.call('HINCRBY', KEYS[4], 'completed', 1)
return 1
`;

/** ARGV: prefix, id, attempt, error, now, retryAt. Returns 1 retried, 2 dead, 0 stale. */
export const FAIL = `${HOLDS_LEASE}
redis.call('ZREM', KEYS[2], ARGV[2])
if tonumber(ARGV[3]) >= tonumber(redis.call('HGET', key, 'maxAttempts')) then
  redis.call('HSET', key, 'state', 'dead', 'lastError', ARGV[4])
  redis.call('ZADD', KEYS[3], ARGV[5], ARGV[2])
  return 2
end
redis.call('HSET', key, 'state', 'scheduled', 'lastError', ARGV[4], 'runAt', ARGV[6])
redis.call('ZADD', KEYS[1], ARGV[6], ARGV[2])
return 1
`;

/** ARGV: prefix, id, attempt, now, visibilityTimeoutMs. Returns 1 or 0. */
export const EXTEND_LEASE = `${HOLDS_LEASE}
redis.call('ZADD', KEYS[2], tonumber(ARGV[4]) + tonumber(ARGV[5]), ARGV[2])
return 1
`;

/** ARGV: prefix, now, limit, error text. Returns {requeued, dead}. */
export const REQUEUE_EXPIRED = `
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[2], 'LIMIT', 0, ARGV[3])
local requeued = 0
local dead = 0
for _, id in ipairs(expired) do
  local key = ARGV[1] .. id
  redis.call('ZREM', KEYS[2], id)
  local attempts = tonumber(redis.call('HGET', key, 'attempts'))
  local maxAttempts = tonumber(redis.call('HGET', key, 'maxAttempts'))
  if attempts >= maxAttempts then
    redis.call('HSET', key, 'state', 'dead', 'lastError', ARGV[4])
    redis.call('ZADD', KEYS[3], ARGV[2], id)
    dead = dead + 1
  else
    redis.call('HSET', key, 'state', 'scheduled', 'runAt', ARGV[2])
    redis.call('ZADD', KEYS[1], ARGV[2], id)
    requeued = requeued + 1
  end
end
return {requeued, dead}
`;

/** ARGV: prefix, id, now. Returns 1 if the job was dead and is scheduled again. */
export const RETRY_DEAD = `
if redis.call('ZREM', KEYS[3], ARGV[2]) == 0 then return 0 end
redis.call('HSET', ARGV[1] .. ARGV[2], 'state', 'scheduled', 'attempts', 0, 'runAt', ARGV[3])
redis.call('ZADD', KEYS[1], ARGV[3], ARGV[2])
return 1
`;
