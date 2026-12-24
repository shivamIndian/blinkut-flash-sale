import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import pino, { type Logger } from 'pino';
import { Registry, collectDefaultMetrics, Counter, Histogram } from 'prom-client';
export { Counter, Gauge, Histogram, type Registry } from 'prom-client';
export type { Logger } from 'pino';
export {
  buildTraceparent,
  flushSpans,
  generateSpanId,
  generateTraceId,
  initOtlpTracer,
  stopOtlpTracer,
  withSpan,
  type SpanRecord,
} from './tracing';
import {
  type ArgumentsHost,
  Catch,
  type ExceptionFilter,
  HttpException,
  HttpStatus,
} from '@nestjs/common';
import type { NextFunction, Request, Response } from 'express';
import { ERROR_CODES, HTTP_HEADERS, type ErrorEnvelope } from '@blinkut/contracts';

export interface LogContext {
  correlation_id: string;
  request_id: string;
  trace_id?: string;
  order_id?: string;
  reservation_id?: string;
  event_id?: string;
  user_id?: string;
}

const contextStorage = new AsyncLocalStorage<LogContext>();

export function getLogContext(): LogContext | undefined {
  return contextStorage.getStore();
}

export function runWithLogContext<T>(ctx: LogContext, fn: () => T): T {
  return contextStorage.run(ctx, fn);
}

export function updateLogContext(partial: Partial<LogContext>): void {
  const current = contextStorage.getStore();
  if (current) {
    Object.assign(current, partial);
  }
}

export function extractTraceId(traceparent: string | undefined): string | undefined {
  if (!traceparent) return undefined;
  const parts = traceparent.split('-');
  if (parts.length === 4 && parts[1] && /^[0-9a-f]{32}$/i.test(parts[1])) {
    return parts[1];
  }
  return undefined;
}

const REDACT_PATHS = [
  'authorization',
  'req.headers.authorization',
  'req.headers["x-signature"]',
  'req.headers["x-eval-secret"]',
  'req.headers["x-internal-service-token"]',
  'req.headers.cookie',
  'password',
  'secret',
  'token',
  '*.password',
  '*.secret',
  '*.token',
  '*.authorization',
];

export function createLogger(service: string, level: string = 'info'): Logger {
  return pino({
    level,
    base: { service },
    timestamp: pino.stdTimeFunctions.isoTime,
    formatters: {
      level(label) {
        return { level: label };
      },
    },
    redact: {
      paths: REDACT_PATHS,
      censor: '[REDACTED]',
    },
    mixin() {
      const ctx = getLogContext();
      if (!ctx) return {};
      return {
        correlation_id: ctx.correlation_id,
        request_id: ctx.request_id,
        ...(ctx.trace_id ? { trace_id: ctx.trace_id } : {}),
        ...(ctx.order_id ? { order_id: ctx.order_id } : {}),
        ...(ctx.reservation_id ? { reservation_id: ctx.reservation_id } : {}),
        ...(ctx.event_id ? { event_id: ctx.event_id } : {}),
        ...(ctx.user_id ? { user_id: ctx.user_id } : {}),
      };
    },
  });
}

export function createCorrelationMiddleware(logger: Logger) {
  return (req: Request, res: Response, next: NextFunction): void => {
    const incomingCorr = req.header(HTTP_HEADERS.CORRELATION_ID);
    const incomingReqId = req.header(HTTP_HEADERS.REQUEST_ID);
    const traceparent = req.header(HTTP_HEADERS.TRACEPARENT);

    const correlationId = incomingCorr && incomingCorr.length <= 128 ? incomingCorr : randomUUID();
    const requestId = incomingReqId && incomingReqId.length <= 128 ? incomingReqId : randomUUID();
    const traceId = extractTraceId(traceparent) ?? randomUUID().replace(/-/g, '');

    res.setHeader(HTTP_HEADERS.CORRELATION_ID, correlationId);
    res.setHeader(HTTP_HEADERS.REQUEST_ID, requestId);

    const start = process.hrtime.bigint();
    runWithLogContext(
      {
        correlation_id: correlationId,
        request_id: requestId,
        trace_id: traceId,
      },
      () => {
        res.on('finish', () => {
          const durationMs = Number(process.hrtime.bigint() - start) / 1_000_000;
          if (req.path !== '/health/live' && req.path !== '/metrics') {
            logger.info(
              {
                method: req.method,
                path: req.path,
                status_code: res.statusCode,
                duration_ms: Number(durationMs.toFixed(2)),
              },
              'http_request_completed',
            );
          }
        });
        next();
      },
    );
  };
}

export class AppMetrics {
  public readonly registry: Registry;
  public readonly httpRequestsTotal: Counter;
  public readonly httpRequestDurationSeconds: Histogram;
  public readonly dbQueryDurationSeconds: Histogram;

  constructor(public readonly serviceName: string) {
    this.registry = new Registry();
    this.registry.setDefaultLabels({ service: serviceName });
    collectDefaultMetrics({ register: this.registry });

    this.httpRequestsTotal = new Counter({
      name: 'http_requests_total',
      help: 'Total HTTP requests handled',
      labelNames: ['method', 'route', 'status_code'],
      registers: [this.registry],
    });

    this.httpRequestDurationSeconds = new Histogram({
      name: 'http_request_duration_seconds',
      help: 'HTTP request latency in seconds',
      labelNames: ['method', 'route', 'status_code'],
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
      registers: [this.registry],
    });

    this.dbQueryDurationSeconds = new Histogram({
      name: 'db_query_duration_seconds',
      help: 'PostgreSQL query/transaction duration in seconds',
      labelNames: ['operation'],
      buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2],
      registers: [this.registry],
    });
  }

  public createHttpMetricsMiddleware() {
    return (req: Request, res: Response, next: NextFunction): void => {
      const start = process.hrtime.bigint();
      res.on('finish', () => {
        if (req.path === '/metrics') return;
        const durationSec = Number(process.hrtime.bigint() - start) / 1_000_000_000;
        const route =
          (req.route && typeof req.route.path === 'string' ? req.route.path : undefined) ??
          req.path.replace(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, ':id');
        const labels = {
          method: req.method,
          route,
          status_code: String(res.statusCode),
        };
        this.httpRequestsTotal.inc(labels);
        this.httpRequestDurationSeconds.observe(labels, durationSec);
      });
      next();
    };
  }
}

export class DomainException extends HttpException {
  public readonly code: string;
  public readonly retryAfterSeconds?: number;
  public readonly details?: Record<string, unknown>;

  constructor(options: {
    status: number;
    code: string;
    message: string;
    retryAfterSeconds?: number;
    details?: Record<string, unknown>;
  }) {
    super(
      { code: options.code, message: options.message, details: options.details },
      options.status,
    );
    this.code = options.code;
    this.retryAfterSeconds = options.retryAfterSeconds;
    this.details = options.details;
  }
}

@Catch()
export class GlobalHttpExceptionFilter implements ExceptionFilter {
  constructor(private readonly logger: Logger) {}

  catch(exception: unknown, host: ArgumentsHost): void {
    const ctx = host.switchToHttp();
    const res = ctx.getResponse<Response>();
    const correlationId = getLogContext()?.correlation_id ?? randomUUID();

    let status = HttpStatus.INTERNAL_SERVER_ERROR;
    let code: string = ERROR_CODES.INTERNAL_ERROR;
    let message = 'An unexpected internal error occurred.';
    let details: Record<string, unknown> | undefined;

    if (exception instanceof DomainException) {
      status = exception.getStatus();
      code = exception.code;
      message = exception.message;
      details = exception.details;
      if (status === HttpStatus.TOO_MANY_REQUESTS) {
        res.setHeader(
          HTTP_HEADERS.RETRY_AFTER,
          String(Math.max(1, Math.ceil(exception.retryAfterSeconds ?? 1))),
        );
      }
    } else if (exception instanceof HttpException) {
      status = exception.getStatus();
      const body = exception.getResponse();
      if (typeof body === 'string') {
        message = body;
      } else if (body && typeof body === 'object') {
        const obj = body as Record<string, unknown>;
        message = Array.isArray(obj.message)
          ? obj.message.join('; ')
          : typeof obj.message === 'string'
            ? obj.message
            : exception.message;
        if (typeof obj.code === 'string') {
          code = obj.code;
        }
      }
      if (code === ERROR_CODES.INTERNAL_ERROR) {
        if (status === HttpStatus.BAD_REQUEST) code = ERROR_CODES.VALIDATION_ERROR;
        else if (status === HttpStatus.UNAUTHORIZED) code = ERROR_CODES.UNAUTHORIZED;
        else if (status === HttpStatus.FORBIDDEN) code = ERROR_CODES.FORBIDDEN;
        else if (status === HttpStatus.NOT_FOUND) code = ERROR_CODES.NOT_FOUND;
        else if (status === HttpStatus.TOO_MANY_REQUESTS) {
          code = ERROR_CODES.RATE_LIMITED;
          if (!res.getHeader(HTTP_HEADERS.RETRY_AFTER)) {
            res.setHeader(HTTP_HEADERS.RETRY_AFTER, '1');
          }
        } else if (status === HttpStatus.SERVICE_UNAVAILABLE)
          code = ERROR_CODES.SERVICE_UNAVAILABLE;
      }
    } else {
      this.logger.error({ err: exception }, 'unhandled_exception');
    }

    if (status >= 500 && exception instanceof HttpException) {
      this.logger.error({ err: exception, status_code: status, code }, 'http_server_error');
    }

    const envelope: ErrorEnvelope = {
      error: {
        code,
        message,
        correlation_id: correlationId,
        ...(details ? { details } : {}),
      },
    };

    res.setHeader(HTTP_HEADERS.CORRELATION_ID, correlationId);
    res.status(status).json(envelope);
  }
}
