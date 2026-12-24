import 'reflect-metadata';
import {
  Body,
  Controller,
  Get,
  Header,
  HttpCode,
  HttpStatus,
  Inject,
  Module,
  Param,
  Post,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { z } from 'zod';
import { AiOpsMcpEnvSchema, loadConfig } from '@blinkut/config';
import { ERROR_CODES, type HealthResponse } from '@blinkut/contracts';
import {
  AppMetrics,
  DomainException,
  GlobalHttpExceptionFilter,
  createCorrelationMiddleware,
  createLogger,
} from '@blinkut/observability';
import { TelemetryClient } from './telemetry-client';
import { DiagnosticEngine, MCP_TOOL_DEFINITIONS } from './diagnostic-engine';

const SERVICE_NAME = 'ai-ops-mcp';
const config = loadConfig(AiOpsMcpEnvSchema);
const logger = createLogger(SERVICE_NAME, config.LOG_LEVEL);
const metrics = new AppMetrics(SERVICE_NAME);

const ENGINE = Symbol('DIAGNOSTIC_ENGINE');

@Controller()
class AiOpsController {
  constructor(@Inject(ENGINE) private readonly engine: DiagnosticEngine) {}

  @Get('/health/live')
  getLive(): HealthResponse {
    return { status: 'ok', service: SERVICE_NAME, timestamp: new Date().toISOString() };
  }

  @Get('/health/ready')
  async getReady(): Promise<HealthResponse> {
    return {
      status: 'ok',
      service: SERVICE_NAME,
      timestamp: new Date().toISOString(),
      checks: {
        prometheus_configured: { status: 'ok', message: config.PROMETHEUS_URL },
        loki_configured: { status: 'ok', message: config.LOKI_URL },
      },
    };
  }

  @Get('/metrics')
  @Header('Content-Type', metrics.registry.contentType)
  async getMetrics(): Promise<string> {
    return metrics.registry.metrics();
  }

  @Get('/tools')
  listTools() {
    return { tools: MCP_TOOL_DEFINITIONS };
  }

  @Post('/tools/:name')
  @HttpCode(HttpStatus.OK)
  async invokeTool(@Param('name') name: string, @Body() body: unknown) {
    if (name === 'query_metrics') {
      const parsed = z
        .object({ promql: z.string().min(1), time: z.string().optional() })
        .safeParse(body);
      if (!parsed.success)
        throw new DomainException({
          status: 400,
          code: ERROR_CODES.VALIDATION_ERROR,
          message: parsed.error.message,
        });
      return this.engine.queryMetrics(parsed.data);
    }
    if (name === 'search_logs') {
      const parsed = z
        .object({
          query: z.string().min(1),
          start: z.string().optional(),
          end: z.string().optional(),
          limit: z.number().int().min(1).max(500).optional(),
        })
        .safeParse(body);
      if (!parsed.success)
        throw new DomainException({
          status: 400,
          code: ERROR_CODES.VALIDATION_ERROR,
          message: parsed.error.message,
        });
      return this.engine.searchLogs(parsed.data);
    }
    if (name === 'get_service_health') {
      return this.engine.getServiceHealth();
    }
    if (name === 'get_trace_by_correlation_id') {
      const parsed = z
        .object({
          correlation_id: z.string().min(1),
          start: z.string().optional(),
          end: z.string().optional(),
        })
        .safeParse(body);
      if (!parsed.success)
        throw new DomainException({
          status: 400,
          code: ERROR_CODES.VALIDATION_ERROR,
          message: parsed.error.message,
        });
      return this.engine.getTraceByCorrelationId(parsed.data);
    }
    if (name === 'diagnose_incident') {
      const parsed = z
        .object({
          question: z.string().min(1),
          start: z.string().optional(),
          end: z.string().optional(),
        })
        .safeParse(body);
      if (!parsed.success)
        throw new DomainException({
          status: 400,
          code: ERROR_CODES.VALIDATION_ERROR,
          message: parsed.error.message,
        });
      return this.engine.diagnoseIncident(parsed.data);
    }
    throw new DomainException({
      status: 404,
      code: ERROR_CODES.NOT_FOUND,
      message: `Unknown MCP tool: ${name}`,
    });
  }
}

@Module({
  controllers: [AiOpsController],
  providers: [
    {
      provide: ENGINE,
      useFactory: () => {
        const telemetry = new TelemetryClient({
          prometheusUrl: config.PROMETHEUS_URL,
          lokiUrl: config.LOKI_URL,
          services: [
            { name: 'catalog-service', url: config.CATALOG_SERVICE_URL },
            { name: 'inventory-service', url: config.INVENTORY_SERVICE_URL },
            { name: 'checkout-service', url: config.CHECKOUT_SERVICE_URL },
            { name: 'payment-service', url: config.PAYMENT_SERVICE_URL },
            { name: 'notification-worker', url: config.NOTIFICATION_SERVICE_URL },
          ],
        });
        return new DiagnosticEngine(telemetry);
      },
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
