import 'reflect-metadata';
import { Controller, Get, Header, Inject, Module, Res, type OnModuleDestroy } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { Response } from 'express';
import type { Pool } from 'pg';
import { InventoryServiceEnvSchema, loadConfig, parseKafkaBrokers } from '@blinkut/config';
import type { HealthResponse } from '@blinkut/contracts';
import { checkDatabaseHealth, createPgPool } from '@blinkut/database';
import {
  MessagingMetrics,
  MessagingRuntime,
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
import { InventoryRepository } from './inventory.repository';
import { InventoryBonusService } from './bonus-features';
import { InventoryMetrics } from './inventory.metrics';
import { ExpiryWorkerService } from './expiry-worker.service';
import {
  INVENTORY_BONUS,
  INVENTORY_METRICS,
  INVENTORY_REPO,
  INVENTORY_SETTINGS,
  InventoryController,
} from './inventory.controller';

const SERVICE_NAME = 'inventory-service';
const config = loadConfig(InventoryServiceEnvSchema);
const logger = createLogger(SERVICE_NAME, config.LOG_LEVEL);
const appMetrics = new AppMetrics(SERVICE_NAME);
const domainMetrics = new InventoryMetrics(appMetrics.registry);
const messagingMetrics = new MessagingMetrics(appMetrics.registry);

const PG_POOL = Symbol('PG_POOL');
const KAFKA_CLIENT = Symbol('KAFKA_CLIENT');

@Controller()
class HealthController implements OnModuleDestroy {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(KAFKA_CLIENT) private readonly kafka: Kafka,
  ) {}

  @Get('/health/live')
  getLive(): HealthResponse {
    return { status: 'ok', service: SERVICE_NAME, timestamp: new Date().toISOString() };
  }

  @Get('/health/ready')
  async getReady(@Res({ passthrough: true }) res: Response): Promise<HealthResponse> {
    const [dbCheck, kafkaCheck] = await Promise.all([
      checkDatabaseHealth(this.pool),
      checkKafkaHealth(this.kafka),
    ]);
    const healthy = dbCheck.status === 'ok';
    const allOk = healthy && kafkaCheck.status === 'ok';
    res.status(healthy ? 200 : 503);
    return {
      status: allOk ? 'ok' : healthy ? 'degraded' : 'error',
      service: SERVICE_NAME,
      timestamp: new Date().toISOString(),
      checks: { inventory_db: dbCheck, redpanda: kafkaCheck },
    };
  }

  @Get('/metrics')
  @Header('Content-Type', appMetrics.registry.contentType)
  async getMetrics(): Promise<string> {
    return appMetrics.registry.metrics();
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool.end();
  }
}

@Module({
  controllers: [HealthController, InventoryController],
  providers: [
    {
      provide: PG_POOL,
      useFactory: () =>
        createPgPool({ connectionString: config.DATABASE_URL, max: config.DB_POOL_MAX }),
    },
    {
      provide: KAFKA_CLIENT,
      useFactory: () =>
        createKafkaClient(config.KAFKA_CLIENT_ID, parseKafkaBrokers(config.KAFKA_BROKERS)),
    },
    {
      provide: INVENTORY_REPO,
      inject: [PG_POOL],
      useFactory: (pool: Pool) => new InventoryRepository(pool),
    },
    {
      provide: INVENTORY_BONUS,
      inject: [PG_POOL, INVENTORY_REPO],
      useFactory: (pool: Pool, repo: InventoryRepository) => new InventoryBonusService(pool, repo),
    },
    {
      provide: INVENTORY_METRICS,
      useValue: domainMetrics,
    },
    {
      provide: INVENTORY_SETTINGS,
      useValue: {
        internalServiceToken: config.INTERNAL_SERVICE_TOKEN,
        reservationTtlSeconds: config.RESERVATION_TTL_SECONDS,
        maxReservationQty: config.MAX_RESERVATION_QTY,
      },
    },
    {
      provide: ExpiryWorkerService,
      inject: [INVENTORY_REPO],
      useFactory: (repo: InventoryRepository) =>
        new ExpiryWorkerService(repo, domainMetrics, logger, config.EXPIRY_SWEEP_INTERVAL_MS),
    },
    {
      provide: MessagingRuntime,
      inject: [PG_POOL, KAFKA_CLIENT],
      useFactory: (pool: Pool, kafka: Kafka) =>
        new MessagingRuntime({ kafka, pool, metrics: messagingMetrics, logger }),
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
    {
      port: config.PORT,
      reservation_ttl_sec: config.RESERVATION_TTL_SECONDS,
      expiry_sweep_ms: config.EXPIRY_SWEEP_INTERVAL_MS,
    },
    'service_started',
  );
}

void bootstrap().catch((err: unknown) => {
  logger.fatal({ err }, 'service_boot_failed');
  process.exit(1);
});
