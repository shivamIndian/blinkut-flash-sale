import 'reflect-metadata';
import { Controller, Get, Header, Inject, Module, Res, type OnModuleDestroy } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { Response } from 'express';
import Redis from 'ioredis';
import type { Pool } from 'pg';
import { CatalogServiceEnvSchema, loadConfig, parseKafkaBrokers } from '@blinkut/config';
import type { HealthCheckDetail, HealthResponse } from '@blinkut/contracts';
import { checkDatabaseHealth, createPgPool } from '@blinkut/database';
import { KAFKA_TOPICS } from '@blinkut/contracts';
import {
  MessagingMetrics,
  MessagingRuntime,
  SequenceGapError,
  checkKafkaHealth,
  createKafkaClient,
  type Kafka,
} from '@blinkut/messaging';
import {
  AppMetrics,
  GlobalHttpExceptionFilter,
  createCorrelationMiddleware,
  createLogger,
} from '@blinkut/observability';
import { CatalogRepository } from './catalog.repository';
import { CatalogCache, CatalogCacheMetrics } from './catalog.cache';
import {
  CATALOG_CACHE,
  CATALOG_INTERNAL_TOKEN,
  CATALOG_METRICS,
  CATALOG_REPO,
  CatalogController,
} from './catalog.controller';

const SERVICE_NAME = 'catalog-service';
const config = loadConfig(CatalogServiceEnvSchema);
const logger = createLogger(SERVICE_NAME, config.LOG_LEVEL);
const appMetrics = new AppMetrics(SERVICE_NAME);
const cacheMetrics = new CatalogCacheMetrics(appMetrics.registry);
const messagingMetrics = new MessagingMetrics(appMetrics.registry);

const PG_POOL = Symbol('PG_POOL');
const REDIS_CLIENT = Symbol('REDIS_CLIENT');
const KAFKA_CLIENT = Symbol('KAFKA_CLIENT');

@Controller()
class HealthController implements OnModuleDestroy {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(REDIS_CLIENT) private readonly redis: Redis,
    @Inject(KAFKA_CLIENT) private readonly kafka: Kafka,
  ) {}

  @Get('/health/live')
  getLive(): HealthResponse {
    return { status: 'ok', service: SERVICE_NAME, timestamp: new Date().toISOString() };
  }

  @Get('/health/ready')
  async getReady(@Res({ passthrough: true }) res: Response): Promise<HealthResponse> {
    const [dbCheck, redisCheck, kafkaCheck] = await Promise.all([
      checkDatabaseHealth(this.pool),
      (async (): Promise<HealthCheckDetail> => {
        const start = Date.now();
        try {
          await this.redis.ping();
          return { status: 'ok', latency_ms: Date.now() - start };
        } catch (err) {
          return {
            status: 'error',
            latency_ms: Date.now() - start,
            message: err instanceof Error ? err.message : 'Redis ping failed',
          };
        }
      })(),
      checkKafkaHealth(this.kafka),
    ]);

    const dbHealthy = dbCheck.status === 'ok';
    const allHealthy = dbHealthy && redisCheck.status === 'ok' && kafkaCheck.status === 'ok';
    res.status(dbHealthy ? 200 : 503);
    return {
      status: allHealthy ? 'ok' : dbHealthy ? 'degraded' : 'error',
      service: SERVICE_NAME,
      timestamp: new Date().toISOString(),
      checks: { catalog_db: dbCheck, redis: redisCheck, redpanda: kafkaCheck },
    };
  }

  @Get('/metrics')
  @Header('Content-Type', appMetrics.registry.contentType)
  async getMetrics(): Promise<string> {
    return appMetrics.registry.metrics();
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool.end();
    await this.redis.quit().catch(() => this.redis.disconnect());
  }
}

@Module({
  controllers: [HealthController, CatalogController],
  providers: [
    {
      provide: PG_POOL,
      useFactory: () =>
        createPgPool({ connectionString: config.DATABASE_URL, max: config.DB_POOL_MAX }),
    },
    {
      provide: REDIS_CLIENT,
      useFactory: () => new Redis(config.REDIS_URL, { lazyConnect: true, maxRetriesPerRequest: 2 }),
    },
    {
      provide: KAFKA_CLIENT,
      useFactory: () =>
        createKafkaClient(config.KAFKA_CLIENT_ID, parseKafkaBrokers(config.KAFKA_BROKERS)),
    },
    {
      provide: CATALOG_REPO,
      inject: [PG_POOL],
      useFactory: (pool: Pool) => new CatalogRepository(pool, true),
    },
    {
      provide: CATALOG_METRICS,
      useValue: cacheMetrics,
    },
    {
      provide: CATALOG_CACHE,
      inject: [REDIS_CLIENT],
      useFactory: (redis: Redis) =>
        new CatalogCache(redis, config.CATALOG_CACHE_TTL_SEC, cacheMetrics),
    },
    {
      provide: CATALOG_INTERNAL_TOKEN,
      useValue: config.INTERNAL_SERVICE_TOKEN,
    },
    {
      provide: MessagingRuntime,
      inject: [KAFKA_CLIENT, CATALOG_REPO, CATALOG_CACHE],
      useFactory: (kafka: Kafka, repo: CatalogRepository, cache: CatalogCache) =>
        new MessagingRuntime({
          kafka,
          metrics: messagingMetrics,
          logger,
          consumers: [
            {
              groupId: 'catalog-projector',
              topics: [KAFKA_TOPICS.INVENTORY_EVENTS],
              handler: async (envelope, meta) => {
                try {
                  const res = await repo.applyInventoryEvent(envelope, meta, 'catalog-projector');
                  if (res.applied && res.storeId) {
                    await cache.invalidateStore(res.storeId);
                  }
                } catch (err) {
                  if (err instanceof SequenceGapError) cacheMetrics.gapTotal.inc();
                  throw err;
                }
              },
            },
          ],
        }),
    },
  ],
})
class AppModule {}

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule, { logger: false });
  app.use(createCorrelationMiddleware(logger));
  app.use(appMetrics.createHttpMetricsMiddleware());
  app.useGlobalFilters(new GlobalHttpExceptionFilter(logger));
  app.enableShutdownHooks();

  await app.listen(config.PORT, '0.0.0.0');
  logger.info(
    { port: config.PORT, cache_ttl_sec: config.CATALOG_CACHE_TTL_SEC },
    'service_started',
  );
}

void bootstrap().catch((err: unknown) => {
  logger.fatal({ err }, 'service_boot_failed');
  process.exit(1);
});
