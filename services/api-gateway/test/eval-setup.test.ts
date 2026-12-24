import { Test } from '@nestjs/testing';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { GlobalHttpExceptionFilter, createLogger } from '@blinkut/observability';
import { verifyJwt } from '@blinkut/security';
import { GATEWAY_CONFIG, GatewayController, TRAFFIC_CONTROL } from '../src/gateway.controller';
import {
  TrafficControlService,
  TrafficMetrics,
  type TrafficRedisClient,
} from '../src/traffic-control';
import { AppMetrics } from '@blinkut/observability';

const noopRedis = {
  eval: async () => [1, 60000],
  get: async () => null,
  set: async () => 'OK',
  del: async () => 1,
  zadd: async () => 1,
  zrank: async () => null,
  zcard: async () => 0,
  zrem: async () => 0,
  zrange: async () => [],
  sadd: async () => 1,
  srem: async () => 1,
  smembers: async () => [],
  scard: async () => 0,
} as TrafficRedisClient;

describe('API Gateway — Eval Setup Flag & Contract', () => {
  const jwtSecret = 'gateway-test-jwt-secret-12345678';
  const internalToken = 'gateway-test-internal-token-1234';

  async function buildApp(
    evalModeEnabled: boolean,
    evalSetupSecret = '',
  ): Promise<INestApplication> {
    const moduleRef = await Test.createTestingModule({
      controllers: [GatewayController],
      providers: [
        {
          provide: GATEWAY_CONFIG,
          useValue: {
            jwtSecret,
            jwtExpiresInSec: 3600,
            internalServiceToken: internalToken,
            evalModeEnabled,
            evalSetupSecret,
            catalogServiceUrl: 'http://127.0.0.1:19996',
            inventoryServiceUrl: 'http://127.0.0.1:19999',
            checkoutServiceUrl: 'http://127.0.0.1:19998',
            paymentServiceUrl: 'http://127.0.0.1:19997',
          },
        },
        {
          provide: TRAFFIC_CONTROL,
          useValue: new TrafficControlService(
            noopRedis,
            {
              admissionMode: 'eval_bypass_waiting_room',
              rateLimitMaxRequests: 100,
              rateLimitWindowSec: 60,
              admissionMaxInflight: 50,
              waitingRoomActiveCap: 100,
              waitingRoomPermitTtlSec: 120,
            },
            new TrafficMetrics(new AppMetrics('gw-eval-test').registry),
          ),
        },
      ],
    }).compile();

    const app = moduleRef.createNestApplication();
    app.useGlobalFilters(new GlobalHttpExceptionFilter(createLogger('gw-test', 'silent')));
    await app.init();
    return app;
  }

  it('returns 404 when EVAL_MODE_ENABLED=false', async () => {
    const app = await buildApp(false);
    try {
      const res = await request(app.getHttpServer())
        .post('/api/eval/setup')
        .send({ store_id: 'store-1', product_id: 'product-1', stock: 10, users: 2 });
      expect(res.status).toBe(404);
    } finally {
      await app.close();
    }
  });

  it('returns 401 when EVAL_SETUP_SECRET is set and missing/invalid', async () => {
    const app = await buildApp(true, 'top-secret-eval');
    try {
      const res = await request(app.getHttpServer())
        .post('/api/eval/setup')
        .set('x-eval-secret', 'wrong')
        .send({ store_id: 'store-1', product_id: 'product-1', stock: 10, users: 2 });
      expect(res.status).toBe(401);
    } finally {
      await app.close();
    }
  });

  it('calls inventory eval-reset and returns N verifiable JWT user tokens when enabled', async () => {
    const origFetch = global.fetch;
    global.fetch = jest.fn().mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({}),
    }) as unknown as typeof fetch;

    const app = await buildApp(true, '');
    try {
      const res = await request(app.getHttpServer())
        .post('/api/eval/setup')
        .send({ store_id: 'store-1', product_id: 'product-1', stock: 50, users: 3 });
      expect(res.status).toBe(200);
      expect(res.body.users).toHaveLength(3);
      for (const user of res.body.users as Array<{ id: string; token: string }>) {
        const payload = verifyJwt(user.token, jwtSecret);
        expect(payload.sub).toBe(user.id);
      }
      expect(global.fetch).toHaveBeenCalledTimes(1);
    } finally {
      global.fetch = origFetch;
      await app.close();
    }
  });
});
