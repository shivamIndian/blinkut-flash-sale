import { randomUUID } from 'node:crypto';
import { Counter, Gauge, type Registry } from '@blinkut/observability';

/**
 * Subset of ioredis commands needed for rate limiting, admission leases, and FIFO waiting room.
 * Keeps traffic controls cleanly testable both against real Redis and deterministic test doubles.
 */
export interface TrafficRedisClient {
  eval(script: string, numkeys: number, ...args: Array<string | number>): Promise<unknown>;
  get(key: string): Promise<string | null>;
  set(key: string, value: string, ...args: Array<string | number>): Promise<unknown>;
  del(...keys: string[]): Promise<number>;
  zadd(key: string, ...args: Array<string | number>): Promise<number>;
  zrank(key: string, member: string): Promise<number | null>;
  zcard(key: string): Promise<number>;
  zrem(key: string, ...members: string[]): Promise<number>;
  zrange(key: string, start: number, stop: number): Promise<string[]>;
  sadd(key: string, ...members: string[]): Promise<number>;
  srem(key: string, ...members: string[]): Promise<number>;
  smembers(key: string): Promise<string[]>;
  scard(key: string): Promise<number>;
}

export class TrafficMetrics {
  public readonly rateLimitShedTotal: Counter;
  public readonly admissionShedTotal: Counter;
  public readonly admissionInflight: Gauge;
  public readonly waitingRoomQueueLength: Gauge;
  public readonly waitingRoomAdmittedTotal: Counter;
  public readonly waitingRoomReleasedTotal: Counter;
  public readonly redisFallbackTotal: Counter;

  constructor(registry: Registry) {
    this.rateLimitShedTotal = new Counter({
      name: 'gateway_rate_limit_shed_total',
      help: 'Requests rejected by rate limiter (429)',
      registers: [registry],
    });
    this.admissionShedTotal = new Counter({
      name: 'gateway_admission_shed_total',
      help: 'Requests rejected by concurrency admission control or waiting room (429)',
      labelNames: ['reason'],
      registers: [registry],
    });
    this.admissionInflight = new Gauge({
      name: 'gateway_admission_inflight',
      help: 'Current in-flight reservation requests admitted to Inventory Service',
      registers: [registry],
    });
    this.waitingRoomQueueLength = new Gauge({
      name: 'waiting_room_queue_length',
      help: 'Current waiting-room queue length for flash-sale products',
      labelNames: ['store_id', 'product_id'],
      registers: [registry],
    });
    this.waitingRoomAdmittedTotal = new Counter({
      name: 'waiting_room_admitted_total',
      help: 'Total users granted waiting-room admission permits',
      registers: [registry],
    });
    this.waitingRoomReleasedTotal = new Counter({
      name: 'waiting_room_released_total',
      help: 'Total waiting-room admission permits released',
      registers: [registry],
    });
    this.redisFallbackTotal = new Counter({
      name: 'gateway_redis_fallback_total',
      help: 'Total times gateway fell back to local in-memory traffic controls due to Redis errors',
      registers: [registry],
    });
  }
}

export interface TrafficControlConfig {
  admissionMode: 'strict' | 'eval_bypass_waiting_room';
  rateLimitMaxRequests: number;
  rateLimitWindowSec: number;
  admissionMaxInflight: number;
  waitingRoomActiveCap: number;
  waitingRoomPermitTtlSec: number;
}

export interface WaitingRoomStatus {
  status: 'QUEUED' | 'ADMITTED' | 'RELEASED';
  position: number | null;
  queue_length: number;
  permit_token: string | null;
  permit_expires_at: string | null;
  retry_after_seconds: number;
}

const RATE_LIMIT_LUA = `
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
local pttl = redis.call('PTTL', KEYS[1])
return {current, pttl}
`;

const ACQUIRE_LEASE_LUA = `
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local max = tonumber(ARGV[1])
if current >= max then
  return {0, current}
end
local next = redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
return {1, next}
`;

const RELEASE_LEASE_LUA = `
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
if current <= 1 then
  redis.call('DEL', KEYS[1])
  return 0
end
return redis.call('DECR', KEYS[1])
`;

interface LocalPermit {
  token: string;
  expiresAt: number;
}

export class TrafficControlService {
  // Bounded local fallbacks activated ONLY when Redis is temporarily unavailable
  private readonly localRateBuckets = new Map<string, { count: number; resetAt: number }>();
  private readonly localInflight = new Map<string, number>();
  private readonly localQueues = new Map<string, string[]>();
  private readonly localPermits = new Map<string, Map<string, LocalPermit>>();

  constructor(
    private readonly redis: TrafficRedisClient,
    private readonly cfg: TrafficControlConfig,
    private readonly metrics: TrafficMetrics,
  ) {}

  private skuKey(storeId: string, productId: string): string {
    return `${storeId}:${productId}`;
  }

  private rateKey(scope: string): string {
    return `rl:${scope}`;
  }

  private admKey(storeId: string, productId: string): string {
    return `adm:${storeId}:${productId}`;
  }

  private wrQueueKey(storeId: string, productId: string): string {
    return `wr:queue:${storeId}:${productId}`;
  }

  private wrPermitsKey(storeId: string, productId: string): string {
    return `wr:permits:${storeId}:${productId}`;
  }

  private wrPermitKey(storeId: string, productId: string, userId: string): string {
    return `wr:permit:${storeId}:${productId}:${userId}`;
  }

  /**
   * Sliding-window-style atomic Redis rate limiter with local in-memory fallback.
   */
  async checkRateLimit(scope: string): Promise<{ allowed: boolean; retryAfterSec: number }> {
    const windowMs = this.cfg.rateLimitWindowSec * 1000;
    try {
      const res = (await this.redis.eval(RATE_LIMIT_LUA, 1, this.rateKey(scope), windowMs)) as [
        number,
        number,
      ];
      const count = Number(res[0]);
      const pttl = Number(res[1]);
      if (count > this.cfg.rateLimitMaxRequests) {
        this.metrics.rateLimitShedTotal.inc();
        return {
          allowed: false,
          retryAfterSec: Math.max(1, Math.ceil(Math.max(pttl, 1000) / 1000)),
        };
      }
      return { allowed: true, retryAfterSec: 0 };
    } catch {
      this.metrics.redisFallbackTotal.inc();
      const now = Date.now();
      const existing = this.localRateBuckets.get(scope);
      if (!existing || existing.resetAt <= now) {
        this.localRateBuckets.set(scope, { count: 1, resetAt: now + windowMs });
        return { allowed: true, retryAfterSec: 0 };
      }
      existing.count++;
      if (existing.count > this.cfg.rateLimitMaxRequests) {
        this.metrics.rateLimitShedTotal.inc();
        return {
          allowed: false,
          retryAfterSec: Math.max(1, Math.ceil((existing.resetAt - now) / 1000)),
        };
      }
      return { allowed: true, retryAfterSec: 0 };
    }
  }

  /**
   * Acquires a bounded in-flight concurrency lease protecting Inventory DB from request storms.
   */
  async acquireAdmissionLease(
    storeId: string,
    productId: string,
  ): Promise<{ admitted: boolean; retryAfterSec: number; mode: 'redis' | 'local' }> {
    const key = this.admKey(storeId, productId);
    try {
      const res = (await this.redis.eval(
        ACQUIRE_LEASE_LUA,
        1,
        key,
        this.cfg.admissionMaxInflight,
        30,
      )) as [number, number];
      const ok = Number(res[0]) === 1;
      this.metrics.admissionInflight.set(Number(res[1]));
      if (!ok) {
        this.metrics.admissionShedTotal.inc({ reason: 'concurrency_cap' });
        return { admitted: false, retryAfterSec: 1, mode: 'redis' };
      }
      return { admitted: true, retryAfterSec: 0, mode: 'redis' };
    } catch {
      this.metrics.redisFallbackTotal.inc();
      const sku = this.skuKey(storeId, productId);
      const current = this.localInflight.get(sku) ?? 0;
      if (current >= this.cfg.admissionMaxInflight) {
        this.metrics.admissionShedTotal.inc({ reason: 'concurrency_cap_local' });
        return { admitted: false, retryAfterSec: 1, mode: 'local' };
      }
      this.localInflight.set(sku, current + 1);
      this.metrics.admissionInflight.set(current + 1);
      return { admitted: true, retryAfterSec: 0, mode: 'local' };
    }
  }

  async releaseAdmissionLease(
    storeId: string,
    productId: string,
    mode: 'redis' | 'local',
  ): Promise<void> {
    if (mode === 'local') {
      const sku = this.skuKey(storeId, productId);
      const next = Math.max(0, (this.localInflight.get(sku) ?? 1) - 1);
      this.localInflight.set(sku, next);
      this.metrics.admissionInflight.set(next);
      return;
    }
    try {
      const next = Number(
        await this.redis.eval(RELEASE_LEASE_LUA, 1, this.admKey(storeId, productId)),
      );
      this.metrics.admissionInflight.set(next);
    } catch {
      this.metrics.redisFallbackTotal.inc();
    }
  }

  private async reapAndPromoteRedis(storeId: string, productId: string): Promise<number> {
    const permitsKey = this.wrPermitsKey(storeId, productId);
    const queueKey = this.wrQueueKey(storeId, productId);

    const activeUsers = await this.redis.smembers(permitsKey);
    for (const uid of activeUsers) {
      const alive = await this.redis.get(this.wrPermitKey(storeId, productId, uid));
      if (!alive) {
        await this.redis.srem(permitsKey, uid);
      }
    }

    let activeCount = await this.redis.scard(permitsKey);
    while (activeCount < this.cfg.waitingRoomActiveCap) {
      const nextUsers = await this.redis.zrange(queueKey, 0, 0);
      const nextUser = nextUsers[0];
      if (!nextUser) break;
      await this.redis.zrem(queueKey, nextUser);
      const token = randomUUID();
      const expiresAt = new Date(
        Date.now() + this.cfg.waitingRoomPermitTtlSec * 1000,
      ).toISOString();
      await this.redis.set(
        this.wrPermitKey(storeId, productId, nextUser),
        JSON.stringify({ token, expiresAt }),
        'EX',
        this.cfg.waitingRoomPermitTtlSec,
      );
      await this.redis.sadd(permitsKey, nextUser);
      this.metrics.waitingRoomAdmittedTotal.inc();
      activeCount++;
    }

    const qLen = await this.redis.zcard(queueKey);
    this.metrics.waitingRoomQueueLength.set({ store_id: storeId, product_id: productId }, qLen);
    return qLen;
  }

  private reapAndPromoteLocal(storeId: string, productId: string): number {
    const sku = this.skuKey(storeId, productId);
    const now = Date.now();
    let permits = this.localPermits.get(sku);
    if (!permits) {
      permits = new Map();
      this.localPermits.set(sku, permits);
    }
    for (const [uid, p] of permits.entries()) {
      if (p.expiresAt <= now) permits.delete(uid);
    }
    let queue = this.localQueues.get(sku);
    if (!queue) {
      queue = [];
      this.localQueues.set(sku, queue);
    }
    while (permits.size < this.cfg.waitingRoomActiveCap && queue.length > 0) {
      const nextUser = queue.shift()!;
      permits.set(nextUser, {
        token: randomUUID(),
        expiresAt: now + this.cfg.waitingRoomPermitTtlSec * 1000,
      });
      this.metrics.waitingRoomAdmittedTotal.inc();
    }
    this.metrics.waitingRoomQueueLength.set(
      { store_id: storeId, product_id: productId },
      queue.length,
    );
    return queue.length;
  }

  async joinWaitingRoom(
    storeId: string,
    productId: string,
    userId: string,
  ): Promise<WaitingRoomStatus> {
    try {
      const existingRaw = await this.redis.get(this.wrPermitKey(storeId, productId, userId));
      if (existingRaw) {
        const parsed = JSON.parse(existingRaw) as { token: string; expiresAt: string };
        const qLen = await this.reapAndPromoteRedis(storeId, productId);
        return {
          status: 'ADMITTED',
          position: 0,
          queue_length: qLen,
          permit_token: parsed.token,
          permit_expires_at: parsed.expiresAt,
          retry_after_seconds: 1,
        };
      }

      const queueKey = this.wrQueueKey(storeId, productId);
      await this.redis.zadd(queueKey, 'NX', Date.now(), userId);
      const qLen = await this.reapAndPromoteRedis(storeId, productId);

      const promotedRaw = await this.redis.get(this.wrPermitKey(storeId, productId, userId));
      if (promotedRaw) {
        const parsed = JSON.parse(promotedRaw) as { token: string; expiresAt: string };
        return {
          status: 'ADMITTED',
          position: 0,
          queue_length: qLen,
          permit_token: parsed.token,
          permit_expires_at: parsed.expiresAt,
          retry_after_seconds: 1,
        };
      }

      const rank = (await this.redis.zrank(queueKey, userId)) ?? 0;
      return {
        status: 'QUEUED',
        position: rank + 1,
        queue_length: qLen,
        permit_token: null,
        permit_expires_at: null,
        retry_after_seconds: Math.max(1, Math.min(30, rank + 1)),
      };
    } catch {
      this.metrics.redisFallbackTotal.inc();
      const sku = this.skuKey(storeId, productId);
      let queue = this.localQueues.get(sku);
      if (!queue) {
        queue = [];
        this.localQueues.set(sku, queue);
      }
      const existing = this.localPermits.get(sku)?.get(userId);
      if (!existing && !queue.includes(userId)) {
        queue.push(userId);
      }
      const qLen = this.reapAndPromoteLocal(storeId, productId);
      const active = this.localPermits.get(sku)?.get(userId);
      if (active) {
        return {
          status: 'ADMITTED',
          position: 0,
          queue_length: qLen,
          permit_token: active.token,
          permit_expires_at: new Date(active.expiresAt).toISOString(),
          retry_after_seconds: 1,
        };
      }
      const idx = Math.max(0, queue.indexOf(userId));
      return {
        status: 'QUEUED',
        position: idx + 1,
        queue_length: qLen,
        permit_token: null,
        permit_expires_at: null,
        retry_after_seconds: Math.max(1, Math.min(30, idx + 1)),
      };
    }
  }

  async getWaitingRoomStatus(
    storeId: string,
    productId: string,
    userId: string,
  ): Promise<WaitingRoomStatus> {
    try {
      const qLen = await this.reapAndPromoteRedis(storeId, productId);
      const raw = await this.redis.get(this.wrPermitKey(storeId, productId, userId));
      if (raw) {
        const parsed = JSON.parse(raw) as { token: string; expiresAt: string };
        return {
          status: 'ADMITTED',
          position: 0,
          queue_length: qLen,
          permit_token: parsed.token,
          permit_expires_at: parsed.expiresAt,
          retry_after_seconds: 1,
        };
      }
      const rank = await this.redis.zrank(this.wrQueueKey(storeId, productId), userId);
      if (rank === null) {
        return {
          status: 'RELEASED',
          position: null,
          queue_length: qLen,
          permit_token: null,
          permit_expires_at: null,
          retry_after_seconds: 1,
        };
      }
      return {
        status: 'QUEUED',
        position: rank + 1,
        queue_length: qLen,
        permit_token: null,
        permit_expires_at: null,
        retry_after_seconds: Math.max(1, Math.min(30, rank + 1)),
      };
    } catch {
      this.metrics.redisFallbackTotal.inc();
      const qLen = this.reapAndPromoteLocal(storeId, productId);
      const sku = this.skuKey(storeId, productId);
      const permit = this.localPermits.get(sku)?.get(userId);
      if (permit) {
        return {
          status: 'ADMITTED',
          position: 0,
          queue_length: qLen,
          permit_token: permit.token,
          permit_expires_at: new Date(permit.expiresAt).toISOString(),
          retry_after_seconds: 1,
        };
      }
      const idx = this.localQueues.get(sku)?.indexOf(userId) ?? -1;
      if (idx === -1) {
        return {
          status: 'RELEASED',
          position: null,
          queue_length: qLen,
          permit_token: null,
          permit_expires_at: null,
          retry_after_seconds: 1,
        };
      }
      return {
        status: 'QUEUED',
        position: idx + 1,
        queue_length: qLen,
        permit_token: null,
        permit_expires_at: null,
        retry_after_seconds: Math.max(1, Math.min(30, idx + 1)),
      };
    }
  }

  async releaseWaitingRoomPermit(
    storeId: string,
    productId: string,
    userId: string,
  ): Promise<WaitingRoomStatus> {
    try {
      await this.redis.del(this.wrPermitKey(storeId, productId, userId));
      await this.redis.srem(this.wrPermitsKey(storeId, productId), userId);
      await this.redis.zrem(this.wrQueueKey(storeId, productId), userId);
      this.metrics.waitingRoomReleasedTotal.inc();
      const qLen = await this.reapAndPromoteRedis(storeId, productId);
      return {
        status: 'RELEASED',
        position: null,
        queue_length: qLen,
        permit_token: null,
        permit_expires_at: null,
        retry_after_seconds: 1,
      };
    } catch {
      this.metrics.redisFallbackTotal.inc();
      const sku = this.skuKey(storeId, productId);
      this.localPermits.get(sku)?.delete(userId);
      const q = this.localQueues.get(sku);
      if (q) {
        const idx = q.indexOf(userId);
        if (idx >= 0) q.splice(idx, 1);
      }
      this.metrics.waitingRoomReleasedTotal.inc();
      const qLen = this.reapAndPromoteLocal(storeId, productId);
      return {
        status: 'RELEASED',
        position: null,
        queue_length: qLen,
        permit_token: null,
        permit_expires_at: null,
        retry_after_seconds: 1,
      };
    }
  }

  /**
   * Gates POST /api/cart/reserve in strict mode.
   * In eval_bypass_waiting_room mode, direct eval hooks proceed without a pre-fetched ticket
   * while remaining subject to rate limiting and concurrency admission control.
   */
  async enforceWaitingRoom(
    storeId: string,
    productId: string,
    userId: string,
    suppliedPermitToken?: string,
  ): Promise<{ admitted: true } | { admitted: false; status: WaitingRoomStatus }> {
    if (this.cfg.admissionMode === 'eval_bypass_waiting_room') {
      return { admitted: true };
    }
    const status = await this.joinWaitingRoom(storeId, productId, userId);
    if (status.status !== 'ADMITTED') {
      this.metrics.admissionShedTotal.inc({ reason: 'waiting_room_queued' });
      return { admitted: false, status };
    }
    if (suppliedPermitToken && status.permit_token && suppliedPermitToken !== status.permit_token) {
      this.metrics.admissionShedTotal.inc({ reason: 'invalid_permit_token' });
      return { admitted: false, status: { ...status, status: 'QUEUED', permit_token: null } };
    }
    return { admitted: true };
  }

  /**
   * Clears catalog cache and waiting-room / admission keys for a reset SKU during POST /api/eval/setup.
   */
  async clearSkuState(storeId: string, productId: string): Promise<void> {
    const sku = this.skuKey(storeId, productId);
    this.localQueues.delete(sku);
    this.localPermits.delete(sku);
    this.localInflight.delete(sku);
    this.localRateBuckets.clear();
    try {
      const members = await this.redis.smembers(this.wrPermitsKey(storeId, productId));
      const keys = [
        `catalog:store:${storeId}:products`,
        this.admKey(storeId, productId),
        this.wrQueueKey(storeId, productId),
        this.wrPermitsKey(storeId, productId),
        ...members.map((uid) => this.wrPermitKey(storeId, productId, uid)),
      ];
      await this.redis.del(...keys);
    } catch {
      this.metrics.redisFallbackTotal.inc();
    }
  }
}
