import 'reflect-metadata';
import {
  Controller,
  Get,
  Header,
  Inject,
  Module,
  Res,
  type OnModuleDestroy,
  type OnModuleInit,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { Response } from 'express';
import type { Pool } from 'pg';
import { CheckoutServiceEnvSchema, loadConfig, parseKafkaBrokers } from '@blinkut/config';
import { KAFKA_TOPICS, type HealthResponse } from '@blinkut/contracts';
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
import { CheckoutRepository } from './checkout.repository';
import { CheckoutSagaService } from './checkout.saga';
import {
  CHECKOUT_INTERNAL_TOKEN,
  CHECKOUT_REPO,
  CHECKOUT_SAGA,
  CheckoutController,
} from './checkout.controller';

const SERVICE_NAME = 'checkout-service';
const config = loadConfig(CheckoutServiceEnvSchema);
const logger = createLogger(SERVICE_NAME, config.LOG_LEVEL);
const metrics = new AppMetrics(SERVICE_NAME);
const messagingMetrics = new MessagingMetrics(metrics.registry);

const PG_POOL = Symbol('PG_POOL');
const KAFKA_CLIENT = Symbol('KAFKA_CLIENT');

class ReconcilerWorker implements OnModuleInit, OnModuleDestroy {
  private timer: NodeJS.Timeout | undefined;
  private running = false;

  constructor(private readonly saga: CheckoutSagaService) {}

  onModuleInit(): void {
    this.timer = setInterval(() => {
      if (this.running) return;
      this.running = true;
      void this.saga
        .reconcileBatch(5)
        .catch((err: unknown) => logger.error({ err }, 'saga_reconcile_failed'))
        .finally(() => {
          this.running = false;
        });
    }, 2_000);
    this.timer.unref?.();
  }

  onModuleDestroy(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }
}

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
      checks: { checkout_db: dbCheck, redpanda: kafkaCheck },
    };
  }

  @Get('/metrics')
  @Header('Content-Type', metrics.registry.contentType)
  async getMetrics(): Promise<string> {
    return metrics.registry.metrics();
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool.end();
  }
}

@Module({
  controllers: [HealthController, CheckoutController],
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
      provide: CHECKOUT_REPO,
      inject: [PG_POOL],
      useFactory: (pool: Pool) => new CheckoutRepository(pool),
    },
    {
      provide: CHECKOUT_SAGA,
      inject: [CHECKOUT_REPO],
      useFactory: (repo: CheckoutRepository) =>
        new CheckoutSagaService(repo, {
          internalServiceToken: config.INTERNAL_SERVICE_TOKEN,
          inventoryServiceUrl: config.INVENTORY_SERVICE_URL,
          paymentServiceUrl: config.PAYMENT_SERVICE_URL,
          paymentTimeoutSeconds: config.PAYMENT_TIMEOUT_SECONDS,
          idempotencyTtlHours: config.IDEMPOTENCY_TTL_HOURS,
        }),
    },
    {
      provide: CHECKOUT_INTERNAL_TOKEN,
      useValue: config.INTERNAL_SERVICE_TOKEN,
    },
    {
      provide: ReconcilerWorker,
      inject: [CHECKOUT_SAGA],
      useFactory: (saga: CheckoutSagaService) => new ReconcilerWorker(saga),
    },
    {
      provide: MessagingRuntime,
      inject: [PG_POOL, KAFKA_CLIENT, CHECKOUT_SAGA],
      useFactory: (pool: Pool, kafka: Kafka, saga: CheckoutSagaService) =>
        new MessagingRuntime({
          kafka,
          pool,
          metrics: messagingMetrics,
          logger,
          consumers: [
            {
              groupId: 'checkout-saga',
              topics: [KAFKA_TOPICS.PAYMENT_EVENTS],
              handler: async (envelope) => {
                await saga.handlePaymentEvent(envelope);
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
  app.use(metrics.createHttpMetricsMiddleware());
  app.useGlobalFilters(new GlobalHttpExceptionFilter(logger));
  app.enableShutdownHooks();

  await app.listen(config.PORT, '0.0.0.0');
  logger.info(
    { port: config.PORT, payment_timeout_sec: config.PAYMENT_TIMEOUT_SECONDS },
    'service_started',
  );
}

void bootstrap().catch((err: unknown) => {
  logger.fatal({ err }, 'service_boot_failed');
  process.exit(1);
});
