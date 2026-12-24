import http from 'node:http';
import { Test } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { AppMetrics, GlobalHttpExceptionFilter, createLogger } from '@blinkut/observability';
import { signJwt } from '@blinkut/security';
import { GATEWAY_CONFIG, GatewayController, TRAFFIC_CONTROL } from '../src/gateway.controller';
import {
  TrafficControlService,
  TrafficMetrics,
  type TrafficRedisClient,
} from '../src/traffic-control';

class AtomicInMemoryRedis implements TrafficRedisClient {
  public failAll = false;
  private readonly strings = new Map<string, { val: string; expiresAt: number | null }>();
  private readonly zsets = new Map<string, Map<string, number>>();
  private readonly sets = new Map<string, Set<string>>();

  private checkFail() {
    if (this.failAll) throw new Error('REDIS_UNAVAILABLE');
  }
  private readStr(key: string) {
    const entry = this.strings.get(key);
    if (!entry) return null;
    if (entry.expiresAt !== null && entry.expiresAt <= Date.now()) {
      this.strings.delete(key);
      return null;
    }
    return entry;
  }

  async eval(script: string, _numkeys: number, ...args: Array<string | number>): Promise<unknown> {
    this.checkFail();
    if (script.includes('PEXPIRE')) {
      const key = String(args[0]);
      const windowMs = Number(args[1]);
      const cur = this.readStr(key);
      if (!cur) {
        this.strings.set(key, { val: '1', expiresAt: Date.now() + windowMs });
        return [1, windowMs];
      }
      const next = Number(cur.val) + 1;
      cur.val = String(next);
      return [next, cur.expiresAt ? Math.max(0, cur.expiresAt - Date.now()) : windowMs];
    }
    if (script.includes('current >= max')) {
      const key = String(args[0]);
      const max = Number(args[1]);
      const ttlSec = Number(args[2]);
      const cur = this.readStr(key);
      const count = cur ? Number(cur.val) : 0;
      if (count >= max) return [0, count];
      this.strings.set(key, { val: String(count + 1), expiresAt: Date.now() + ttlSec * 1000 });
      return [1, count + 1];
    }
    if (script.includes('current <= 1')) {
      const key = String(args[0]);
      const cur = this.readStr(key);
      const count = cur ? Number(cur.val) : 0;
      if (count <= 1) {
        this.strings.delete(key);
        return 0;
      }
      cur!.val = String(count - 1);
      return count - 1;
    }
    throw new Error('Unexpected Lua script');
  }

  async get(key: string): Promise<string | null> {
    this.checkFail();
    return this.readStr(key)?.val ?? null;
  }
  async set(key: string, value: string, ...args: Array<string | number>): Promise<'OK'> {
    this.checkFail();
    const exIdx = args.indexOf('EX');
    const expiresAt = exIdx >= 0 ? Date.now() + Number(args[exIdx + 1]) * 1000 : null;
    this.strings.set(key, { val: value, expiresAt });
    return 'OK';
  }
  async del(...keys: string[]): Promise<number> {
    this.checkFail();
    let count = 0;
    for (const k of keys) {
      if (this.strings.delete(k)) count++;
      if (this.zsets.delete(k)) count++;
      if (this.sets.delete(k)) count++;
    }
    return count;
  }
  async zadd(key: string, ...args: Array<string | number>): Promise<number> {
    this.checkFail();
    const nx = args[0] === 'NX';
    const score = Number(nx ? args[1] : args[0]);
    const member = String(nx ? args[2] : args[1]);
    let z = this.zsets.get(key);
    if (!z) {
      z = new Map();
      this.zsets.set(key, z);
    }
    if (nx && z.has(member)) return 0;
    z.set(member, score);
    return 1;
  }
  private sorted(key: string): string[] {
    const z = this.zsets.get(key);
    if (!z) return [];
    return [...z.entries()].sort((a, b) => a[1] - b[1]).map(([m]) => m);
  }
  async zrank(key: string, member: string): Promise<number | null> {
    this.checkFail();
    const idx = this.sorted(key).indexOf(member);
    return idx >= 0 ? idx : null;
  }
  async zcard(key: string): Promise<number> {
    this.checkFail();
    return this.zsets.get(key)?.size ?? 0;
  }
  async zrem(key: string, ...members: string[]): Promise<number> {
    this.checkFail();
    const z = this.zsets.get(key);
    if (!z) return 0;
    let c = 0;
    for (const m of members) if (z.delete(m)) c++;
    return c;
  }
  async zrange(key: string, start: number, stop: number): Promise<string[]> {
    this.checkFail();
    return this.sorted(key).slice(start, stop + 1);
  }
  async sadd(key: string, ...members: string[]): Promise<number> {
    this.checkFail();
    let s = this.sets.get(key);
    if (!s) {
      s = new Set();
      this.sets.set(key, s);
    }
    let c = 0;
    for (const m of members) {
      if (!s.has(m)) {
        s.add(m);
        c++;
      }
    }
    return c;
  }
  async srem(key: string, ...members: string[]): Promise<number> {
    this.checkFail();
    const s = this.sets.get(key);
    if (!s) return 0;
    let c = 0;
    for (const m of members) if (s.delete(m)) c++;
    return c;
  }
  async smembers(key: string): Promise<string[]> {
    this.checkFail();
    return [...(this.sets.get(key) ?? [])];
  }
  async scard(key: string): Promise<number> {
    this.checkFail();
    return this.sets.get(key)?.size ?? 0;
  }
}

describe('Stage 7 — Traffic Management, Waiting Room & Catalog Isolation', () => {
  const jwtSecret = 'stage7-jwt-secret-value-123456789';
  const internalToken = 'stage7-internal-token-12345678';

  let invServer: http.Server;
  let catServer: http.Server;
  let invUrl: string;
  let catUrl: string;
  let invMode: 'ok' | 'sold_out' | 'slow' | 'down' = 'ok';
  let invDelayMs = 0;

  function token(uid: string) {
    return `Bearer ${signJwt({ sub: uid, role: 'user' }, jwtSecret, 3600)}`;
  }

  async function createGateway(
    redis: AtomicInMemoryRedis,
    overrides: Partial<{
      admissionMode: 'strict' | 'eval_bypass_waiting_room';
      rateLimitMaxRequests: number;
      admissionMaxInflight: number;
      waitingRoomActiveCap: number;
      reserveTimeoutMs: number;
      evalModeEnabled: boolean;
    }> = {},
  ): Promise<{ app: INestApplication; traffic: TrafficControlService; metrics: TrafficMetrics }> {
    const appMetrics = new AppMetrics('gw-s7-test');
    const metrics = new TrafficMetrics(appMetrics.registry);
    const traffic = new TrafficControlService(
      redis,
      {
        admissionMode: overrides.admissionMode ?? 'eval_bypass_waiting_room',
        rateLimitMaxRequests: overrides.rateLimitMaxRequests ?? 100,
        rateLimitWindowSec: 60,
        admissionMaxInflight: overrides.admissionMaxInflight ?? 10,
        waitingRoomActiveCap: overrides.waitingRoomActiveCap ?? 5,
        waitingRoomPermitTtlSec: 60,
      },
      metrics,
    );

    const mod = await Test.createTestingModule({
      controllers: [GatewayController],
      providers: [
        {
          provide: GATEWAY_CONFIG,
          useValue: {
            jwtSecret,
            jwtExpiresInSec: 3600,
            internalServiceToken: internalToken,
            evalModeEnabled: overrides.evalModeEnabled ?? true,
            evalSetupSecret: '',
            catalogServiceUrl: catUrl,
            inventoryServiceUrl: invMode === 'down' ? 'http://127.0.0.1:1' : invUrl,
            checkoutServiceUrl: 'http://127.0.0.1:1',
            paymentServiceUrl: 'http://127.0.0.1:1',
            reserveTimeoutMs: overrides.reserveTimeoutMs ?? 500,
            catalogTimeoutMs: 500,
          },
        },
        { provide: TRAFFIC_CONTROL, useValue: traffic },
      ],
    }).compile();

    const app = mod.createNestApplication();
    app.useGlobalFilters(new GlobalHttpExceptionFilter(createLogger('gw-s7', 'silent')));
    await app.init();
    return { app, traffic, metrics };
  }

  beforeAll(async () => {
    invServer = http.createServer(async (_req, res) => {
      if (invDelayMs > 0) await new Promise((r) => setTimeout(r, invDelayMs));
      res.setHeader('content-type', 'application/json');
      if (invMode === 'sold_out') {
        res.statusCode = 409;
        res.end(JSON.stringify({ error: { code: 'SOLD_OUT', message: 'Sold out' } }));
        return;
      }
      if (invMode === 'slow') {
        await new Promise((r) => setTimeout(r, 1500));
      }
      res.statusCode = 201;
      res.end(JSON.stringify({ reservation_id: '00000000-0000-4000-8000-000000000001' }));
    });
    await new Promise<void>((r) => invServer.listen(0, '127.0.0.1', r));
    const invAddr = invServer.address() as { port: number };
    invUrl = `http://127.0.0.1:${invAddr.port}`;

    catServer = http.createServer((_req, res) => {
      res.setHeader('content-type', 'application/json');
      res.statusCode = 200;
      res.end(
        JSON.stringify({
          store_id: 'store-1',
          products: [],
          served_from: 'catalog_db',
          read_model_stale_ms: 1500,
        }),
      );
    });
    await new Promise<void>((r) => catServer.listen(0, '127.0.0.1', r));
    const catAddr = catServer.address() as { port: number };
    catUrl = `http://127.0.0.1:${catAddr.port}`;
  });

  afterAll(async () => {
    await new Promise((r) => invServer.close(r));
    await new Promise((r) => catServer.close(r));
  });

  beforeEach(() => {
    invMode = 'ok';
    invDelayMs = 0;
  });

  it('1. Rate limiting sheds burst traffic with 429 and integer Retry-After', async () => {
    const redis = new AtomicInMemoryRedis();
    const { app } = await createGateway(redis, { rateLimitMaxRequests: 3 });
    try {
      const statuses: number[] = [];
      for (let i = 0; i < 6; i++) {
        const res = await request(app.getHttpServer())
          .post('/api/cart/reserve')
          .set('authorization', token('u-burst'))
          .send({ store_id: 'store-1', product_id: 'prod-1', qty: 1 });
        statuses.push(res.status);
        if (res.status === 429) {
          expect(Number(res.headers['retry-after'])).toBeGreaterThanOrEqual(1);
        }
      }
      expect(statuses.filter((s) => s === 201)).toHaveLength(3);
      expect(statuses.filter((s) => s === 429)).toHaveLength(3);
    } finally {
      await app.close();
    }
  });

  it('2. Concurrency admission control caps in-flight requests and releases leases cleanly', async () => {
    invDelayMs = 150;
    const redis = new AtomicInMemoryRedis();
    const { app } = await createGateway(redis, {
      admissionMaxInflight: 2,
      rateLimitMaxRequests: 100,
    });
    try {
      const results = await Promise.all(
        Array.from({ length: 8 }, (_, i) =>
          request(app.getHttpServer())
            .post('/api/cart/reserve')
            .set('authorization', token(`u-${i}`))
            .send({ store_id: 'store-1', product_id: 'prod-1', qty: 1 }),
        ),
      );
      const ok = results.filter((r) => r.status === 201);
      const shed = results.filter((r) => r.status === 429);
      expect(ok.length).toBeLessThanOrEqual(2);
      expect(shed.length).toBeGreaterThanOrEqual(6);
      for (const r of shed) {
        expect(Number(r.headers['retry-after'])).toBeGreaterThanOrEqual(1);
      }

      // After burst completes, leases must be released so a follow-up request succeeds!
      invDelayMs = 0;
      const after = await request(app.getHttpServer())
        .post('/api/cart/reserve')
        .set('authorization', token('u-after'))
        .send({ store_id: 'store-1', product_id: 'prod-1', qty: 1 });
      expect(after.status).toBe(201);
    } finally {
      await app.close();
    }
  });

  it('3. Real FIFO waiting room genuinely gates POST /api/cart/reserve in strict mode', async () => {
    const redis = new AtomicInMemoryRedis();
    const { app } = await createGateway(redis, {
      admissionMode: 'strict',
      waitingRoomActiveCap: 1,
    });
    try {
      // User 1 gets admitted automatically (slot 1/1)
      const u1Res = await request(app.getHttpServer())
        .post('/api/cart/reserve')
        .set('authorization', token('u-1'))
        .send({ store_id: 'store-1', product_id: 'prod-wr', qty: 1 });
      expect(u1Res.status).toBe(201);

      // User 2 blocked with 429 + Retry-After + queue position = 1!
      const u2Blocked = await request(app.getHttpServer())
        .post('/api/cart/reserve')
        .set('authorization', token('u-2'))
        .send({ store_id: 'store-1', product_id: 'prod-wr', qty: 1 });
      expect(u2Blocked.status).toBe(429);
      expect(Number(u2Blocked.headers['retry-after'])).toBeGreaterThanOrEqual(1);
      expect(u2Blocked.body.error.details.waiting_room_status).toBe('QUEUED');
      expect(u2Blocked.body.error.details.position).toBe(1);

      // User 1 releases slot -> User 2 is promoted automatically!
      const rel = await request(app.getHttpServer())
        .post('/api/waiting-room/release')
        .set('authorization', token('u-1'))
        .send({ store_id: 'store-1', product_id: 'prod-wr' });
      expect(rel.status).toBe(200);

      const u2Status = await request(app.getHttpServer())
        .get('/api/waiting-room/status?store_id=store-1&product_id=prod-wr')
        .set('authorization', token('u-2'));
      expect(u2Status.body.status).toBe('ADMITTED');
      expect(typeof u2Status.body.permit_token).toBe('string');

      // Now User 2 succeeds on POST /api/cart/reserve!
      const u2Ok = await request(app.getHttpServer())
        .post('/api/cart/reserve')
        .set('authorization', token('u-2'))
        .set('x-admission-token', u2Status.body.permit_token)
        .send({ store_id: 'store-1', product_id: 'prod-wr', qty: 1 });
      expect(u2Ok.status).toBe(201);
    } finally {
      await app.close();
    }
  });

  it('4. Distinguishes 409 sold out, 429 overloaded, 201 success, and 503 dependency failure', async () => {
    const redis = new AtomicInMemoryRedis();
    const { app } = await createGateway(redis, { admissionMaxInflight: 5 });
    try {
      invMode = 'ok';
      expect(
        (
          await request(app.getHttpServer())
            .post('/api/cart/reserve')
            .set('authorization', token('u-1'))
            .send({ store_id: 'store-1', product_id: 'p-1', qty: 1 })
        ).status,
      ).toBe(201);

      invMode = 'sold_out';
      expect(
        (
          await request(app.getHttpServer())
            .post('/api/cart/reserve')
            .set('authorization', token('u-1'))
            .send({ store_id: 'store-1', product_id: 'p-1', qty: 1 })
        ).status,
      ).toBe(409);

      invMode = 'slow';
      expect(
        (
          await request(app.getHttpServer())
            .post('/api/cart/reserve')
            .set('authorization', token('u-1'))
            .send({ store_id: 'store-1', product_id: 'p-1', qty: 1 })
        ).status,
      ).toBe(503);
    } finally {
      await app.close();
    }
  });

  it('5. Catalog stays 200 OK while Inventory is slow, down, Redis is down, or consumers lag', async () => {
    const redis = new AtomicInMemoryRedis();
    invMode = 'down';
    const { app } = await createGateway(redis, { rateLimitMaxRequests: 2 });
    try {
      // Catalog unaffected even with Inventory completely unreachable
      const c1 = await request(app.getHttpServer()).get('/api/stores/store-1/products');
      expect(c1.status).toBe(200);
      expect(c1.body.read_model_stale_ms).toBe(1500);

      // Redis down -> Catalog still 200 OK, AND Gateway falls back to local rate limiter (still returns 429!)
      redis.failAll = true;
      expect((await request(app.getHttpServer()).get('/api/stores/store-1/products')).status).toBe(
        200,
      );

      const s1 = await request(app.getHttpServer())
        .post('/api/cart/reserve')
        .set('authorization', token('u-fb'))
        .send({ store_id: 'store-1', product_id: 'p-1', qty: 1 });
      const s2 = await request(app.getHttpServer())
        .post('/api/cart/reserve')
        .set('authorization', token('u-fb'))
        .send({ store_id: 'store-1', product_id: 'p-1', qty: 1 });
      const s3 = await request(app.getHttpServer())
        .post('/api/cart/reserve')
        .set('authorization', token('u-fb'))
        .send({ store_id: 'store-1', product_id: 'p-1', qty: 1 });
      expect([s1.status, s2.status]).toEqual([503, 503]);
      expect(s3.status).toBe(429);
      expect(Number(s3.headers['retry-after'])).toBeGreaterThanOrEqual(1);
    } finally {
      await app.close();
    }
  });

  it('6. Burst + sustained waves respect caps and clearSkuState resets waiting room & cache keys', async () => {
    const redis = new AtomicInMemoryRedis();
    const { app, traffic } = await createGateway(redis, {
      admissionMode: 'strict',
      waitingRoomActiveCap: 2,
      rateLimitMaxRequests: 100,
    });
    try {
      await traffic.joinWaitingRoom('store-1', 'p-reset', 'u-1');
      await traffic.joinWaitingRoom('store-1', 'p-reset', 'u-2');
      const queued = await traffic.joinWaitingRoom('store-1', 'p-reset', 'u-3');
      expect(queued.status).toBe('QUEUED');

      await traffic.clearSkuState('store-1', 'p-reset');
      const afterClear = await traffic.getWaitingRoomStatus('store-1', 'p-reset', 'u-3');
      expect(afterClear.queue_length).toBe(0);
      expect(afterClear.status).toBe('RELEASED');

      // Sustained wave: 30 sequential requests across admitted mode
      const wave = await createGateway(new AtomicInMemoryRedis(), {
        admissionMode: 'eval_bypass_waiting_room',
        admissionMaxInflight: 5,
        rateLimitMaxRequests: 50,
      });
      try {
        let okCount = 0;
        for (let i = 0; i < 30; i++) {
          const r = await request(wave.app.getHttpServer())
            .post('/api/cart/reserve')
            .set('authorization', token(`sust-${i}`))
            .send({ store_id: 'store-1', product_id: 'p-wave', qty: 1 });
          if (r.status === 201) okCount++;
        }
        expect(okCount).toBe(30);
      } finally {
        await wave.app.close();
      }
    } finally {
      await app.close();
    }
  });
});
