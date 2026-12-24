import 'reflect-metadata';
import { Controller, Get, Header, Inject, Module, Res, type OnModuleDestroy } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { Response } from 'express';
import type { Pool } from 'pg';
import { PaymentServiceEnvSchema, loadConfig, parseKafkaBrokers } from '@blinkut/config';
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
import { PaymentRepository } from './payment.repository';
import { OutboundWebhookWorker } from './outbound-webhook.worker';
import {
  PAYMENT_METRICS,
  PAYMENT_REPO,
  PAYMENT_SETTINGS,
  PaymentController,
  PaymentMetrics,
} from './payment.controller';

const SERVICE_NAME = 'payment-service';
const config = loadConfig(PaymentServiceEnvSchema);
const logger = createLogger(SERVICE_NAME, config.LOG_LEVEL);
const appMetrics = new AppMetrics(SERVICE_NAME);
const domainMetrics = new PaymentMetrics(appMetrics.registry);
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
      checks: { payment_db: dbCheck, redpanda: kafkaCheck },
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
  controllers: [HealthController, PaymentController],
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
      provide: PAYMENT_REPO,
      inject: [PG_POOL],
      useFactory: (pool: Pool) => new PaymentRepository(pool),
    },
    {
      provide: PAYMENT_METRICS,
      useValue: domainMetrics,
    },
    {
      provide: PAYMENT_SETTINGS,
      useValue: {
        internalServiceToken: config.INTERNAL_SERVICE_TOKEN,
        webhookSecret: config.PAYMENT_WEBHOOK_SECRET,
        webhookReplayWindowSec: config.WEBHOOK_REPLAY_WINDOW_SEC,
        mockDelayMs: config.PAYMENT_MOCK_DELAY_MS,
        mockFailureRate: config.PAYMENT_MOCK_FAILURE_RATE,
      },
    },
    {
      provide: OutboundWebhookWorker,
      inject: [PAYMENT_REPO],
      useFactory: (repo: PaymentRepository) =>
        new OutboundWebhookWorker(
          repo,
          logger,
          config.PAYMENT_WEBHOOK_CALLBACK_URL,
          config.PAYMENT_WEBHOOK_SECRET,
        ),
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
  // rawBody: true preserves exact bytes for HMAC-SHA256 webhook signature verification
  const app = await NestFactory.create(AppModule, { logger: false, rawBody: true });
  app.use(createCorrelationMiddleware(logger));
  app.use(appMetrics.createHttpMetricsMiddleware());
  app.useGlobalFilters(new GlobalHttpExceptionFilter(logger));
  app.enableShutdownHooks();

  await app.listen(config.PORT, '0.0.0.0');
  logger.info(
    { port: config.PORT, replay_window_sec: config.WEBHOOK_REPLAY_WINDOW_SEC },
    'service_started',
  );
}

void bootstrap().catch((err: unknown) => {
  logger.fatal({ err }, 'service_boot_failed');
  process.exit(1);
});
