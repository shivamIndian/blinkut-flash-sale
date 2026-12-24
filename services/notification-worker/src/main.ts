import 'reflect-metadata';
import {
  Body,
  Controller,
  Get,
  Header,
  Headers,
  HttpCode,
  HttpStatus,
  Inject,
  Module,
  Param,
  Post,
  Res,
  type OnModuleDestroy,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { Response } from 'express';
import type { Pool } from 'pg';
import { NotificationWorkerEnvSchema, loadConfig, parseKafkaBrokers } from '@blinkut/config';
import {
  ERROR_CODES,
  HTTP_HEADERS,
  KAFKA_TOPICS,
  type EventEnvelope,
  type HealthResponse,
} from '@blinkut/contracts';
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
  DomainException,
  GlobalHttpExceptionFilter,
  createCorrelationMiddleware,
  createLogger,
} from '@blinkut/observability';
import { safeEqualString } from '@blinkut/security';
import { NotificationRepository } from './notification.repository';

const SERVICE_NAME = 'notification-worker';
const config = loadConfig(NotificationWorkerEnvSchema);
const logger = createLogger(SERVICE_NAME, config.LOG_LEVEL);
const metrics = new AppMetrics(SERVICE_NAME);
const messagingMetrics = new MessagingMetrics(metrics.registry);

const PG_POOL = Symbol('PG_POOL');
const KAFKA_CLIENT = Symbol('KAFKA_CLIENT');
const NOTIF_REPO = Symbol('NOTIF_REPO');

@Controller()
class HealthAndInternalController implements OnModuleDestroy {
  constructor(
    @Inject(PG_POOL) private readonly pool: Pool,
    @Inject(KAFKA_CLIENT) private readonly kafka: Kafka,
    @Inject(NOTIF_REPO) private readonly repo: NotificationRepository,
  ) {}

  private assertInternalAuth(token: string | undefined): void {
    if (!token || !safeEqualString(token, config.INTERNAL_SERVICE_TOKEN)) {
      throw new DomainException({
        status: HttpStatus.UNAUTHORIZED,
        code: ERROR_CODES.UNAUTHORIZED,
        message: 'Invalid internal service token.',
      });
    }
  }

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
      checks: { notification_db: dbCheck, redpanda: kafkaCheck },
    };
  }

  @Get('/metrics')
  @Header('Content-Type', metrics.registry.contentType)
  async getMetrics(): Promise<string> {
    return metrics.registry.metrics();
  }

  @Post('/internal/events/order')
  @HttpCode(HttpStatus.OK)
  async handleOrderEvent(
    @Body() envelope: EventEnvelope,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) token?: string,
  ) {
    this.assertInternalAuth(token);
    return this.repo.processEvent(
      envelope,
      { topic: 'order.events', partition: 0, offset: '0', key: envelope.aggregate_id },
      'notification-worker',
    );
  }

  @Get('/internal/notifications/by-order/:orderId')
  async getByOrder(
    @Param('orderId') orderId: string,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) token?: string,
  ) {
    this.assertInternalAuth(token);
    return this.repo.getByOrderId(orderId);
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool.end();
  }
}

@Module({
  controllers: [HealthAndInternalController],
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
      provide: NOTIF_REPO,
      inject: [PG_POOL],
      useFactory: (pool: Pool) =>
        new NotificationRepository(pool, async (n) => {
          logger.info(
            {
              order_id: n.orderId,
              user_id: n.userId,
              template_type: n.templateType,
              channel: n.channel,
            },
            'notification_dispatched',
          );
        }),
    },
    {
      provide: MessagingRuntime,
      inject: [PG_POOL, KAFKA_CLIENT, NOTIF_REPO],
      useFactory: (pool: Pool, kafka: Kafka, repo: NotificationRepository) =>
        new MessagingRuntime({
          kafka,
          pool,
          metrics: messagingMetrics,
          logger,
          consumers: [
            {
              groupId: 'notification-worker',
              topics: [KAFKA_TOPICS.ORDER_EVENTS, KAFKA_TOPICS.PAYMENT_EVENTS],
              handler: async (envelope, meta) => {
                await repo.processEvent(envelope, meta, 'notification-worker');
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
  logger.info({ port: config.PORT }, 'service_started');
}

void bootstrap().catch((err: unknown) => {
  logger.fatal({ err }, 'service_boot_failed');
  process.exit(1);
});
