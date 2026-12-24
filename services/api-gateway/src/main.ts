import 'reflect-metadata';
import { Controller, Get, Header, Inject, Module, Res, type OnModuleDestroy } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { Response } from 'express';
import helmet from 'helmet';
import Redis from 'ioredis';
import { ApiGatewayEnvSchema, loadConfig, parseCorsOrigins } from '@blinkut/config';
import type { HealthCheckDetail, HealthResponse } from '@blinkut/contracts';
import {
  AppMetrics,
  GlobalHttpExceptionFilter,
  createCorrelationMiddleware,
  createLogger,
} from '@blinkut/observability';
import { GATEWAY_CONFIG, GatewayController, TRAFFIC_CONTROL } from './gateway.controller';
import { TrafficControlService, TrafficMetrics, type TrafficRedisClient } from './traffic-control';

const SERVICE_NAME = 'api-gateway';
const config = loadConfig(ApiGatewayEnvSchema);
const logger = createLogger(SERVICE_NAME, config.LOG_LEVEL);
const metrics = new AppMetrics(SERVICE_NAME);
const trafficMetrics = new TrafficMetrics(metrics.registry);

const REDIS_CLIENT = Symbol('REDIS_CLIENT');

@Controller()
class HealthController implements OnModuleDestroy {
  constructor(@Inject(REDIS_CLIENT) private readonly redis: Redis) {}

  @Get('/health/live')
  getLive(): HealthResponse {
    return { status: 'ok', service: SERVICE_NAME, timestamp: new Date().toISOString() };
  }

  @Get('/health/ready')
  async getReady(@Res({ passthrough: true }) res: Response): Promise<HealthResponse> {
    const start = Date.now();
    let redisCheck: HealthCheckDetail;
    try {
      await this.redis.ping();
      redisCheck = { status: 'ok', latency_ms: Date.now() - start };
    } catch (err) {
      redisCheck = {
        status: 'error',
        latency_ms: Date.now() - start,
        message: err instanceof Error ? err.message : 'Redis ping failed',
      };
    }

    const healthy = redisCheck.status === 'ok';
    res.status(healthy ? 200 : 503);
    return {
      status: healthy ? 'ok' : 'error',
      service: SERVICE_NAME,
      timestamp: new Date().toISOString(),
      checks: { redis: redisCheck },
    };
  }

  @Get('/metrics')
  @Header('Content-Type', metrics.registry.contentType)
  async getMetrics(): Promise<string> {
    return metrics.registry.metrics();
  }

  async onModuleDestroy(): Promise<void> {
    await this.redis.quit().catch(() => this.redis.disconnect());
  }
}

@Module({
  controllers: [HealthController, GatewayController],
  providers: [
    {
      provide: GATEWAY_CONFIG,
      useValue: {
        jwtSecret: config.JWT_SECRET,
        jwtExpiresInSec: config.JWT_EXPIRES_IN_SEC,
        internalServiceToken: config.INTERNAL_SERVICE_TOKEN,
        evalModeEnabled: config.EVAL_MODE_ENABLED,
        evalSetupSecret: config.EVAL_SETUP_SECRET,
        catalogServiceUrl: config.CATALOG_SERVICE_URL,
        inventoryServiceUrl: config.INVENTORY_SERVICE_URL,
        checkoutServiceUrl: config.CHECKOUT_SERVICE_URL,
        paymentServiceUrl: config.PAYMENT_SERVICE_URL,
      },
    },
    {
      provide: REDIS_CLIENT,
      useFactory: () =>
        new Redis(config.REDIS_URL, {
          lazyConnect: true,
          maxRetriesPerRequest: 2,
          connectTimeout: 3_000,
        }),
    },
    {
      provide: TRAFFIC_CONTROL,
      inject: [REDIS_CLIENT],
      useFactory: (redis: Redis) =>
        new TrafficControlService(
          redis as unknown as TrafficRedisClient,
          {
            admissionMode: config.ADMISSION_MODE,
            rateLimitMaxRequests: config.RATE_LIMIT_MAX_REQUESTS,
            rateLimitWindowSec: config.RATE_LIMIT_WINDOW_SEC,
            admissionMaxInflight: config.ADMISSION_MAX_INFLIGHT,
            waitingRoomActiveCap: config.WAITING_ROOM_ACTIVE_CAP,
            waitingRoomPermitTtlSec: config.WAITING_ROOM_PERMIT_TTL_SEC,
          },
          trafficMetrics,
        ),
    },
  ],
})
class AppModule {}

async function bootstrap(): Promise<void> {
  // rawBody: true preserves exact webhook bytes for HMAC verification
  const app = await NestFactory.create(AppModule, { logger: false, rawBody: true });
  app.use(helmet());
  app.enableCors({ origin: parseCorsOrigins(config.CORS_ORIGINS), credentials: true });
  app.use(createCorrelationMiddleware(logger));
  app.use(metrics.createHttpMetricsMiddleware());
  app.useGlobalFilters(new GlobalHttpExceptionFilter(logger));
  app.enableShutdownHooks();

  await app.listen(config.PORT, '0.0.0.0');
  logger.info(
    {
      port: config.PORT,
      eval_mode: config.EVAL_MODE_ENABLED,
      admission_mode: config.ADMISSION_MODE,
    },
    'service_started',
  );
}

void bootstrap().catch((err: unknown) => {
  logger.fatal({ err }, 'service_boot_failed');
  process.exit(1);
});
