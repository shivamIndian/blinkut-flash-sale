import type { ArgumentsHost } from '@nestjs/common';
import {
  DomainException,
  GlobalHttpExceptionFilter,
  createLogger,
  extractTraceId,
  getLogContext,
  runWithLogContext,
  updateLogContext,
} from '../src';

describe('@blinkut/observability', () => {
  it('propagates correlation and domain IDs via AsyncLocalStorage', () => {
    runWithLogContext({ correlation_id: 'corr-1', request_id: 'req-1' }, () => {
      updateLogContext({ order_id: 'ord-1', reservation_id: 'res-1' });
      expect(getLogContext()).toEqual({
        correlation_id: 'corr-1',
        request_id: 'req-1',
        order_id: 'ord-1',
        reservation_id: 'res-1',
      });
    });
    expect(getLogContext()).toBeUndefined();
  });

  it('extracts valid W3C traceparent trace_id', () => {
    const id = '4bf92f3577b34da6a3ce929d0e0e4736';
    expect(extractTraceId(`00-${id}-00f067aa0ba902b7-01`)).toBe(id);
    expect(extractTraceId('invalid')).toBeUndefined();
  });

  it('sets Retry-After header on 429 DomainException and returns safe envelope', () => {
    const headers: Record<string, string> = {};
    let statusCode = 0;
    let body: unknown;

    const mockRes = {
      setHeader: (k: string, v: string) => {
        headers[k.toLowerCase()] = v;
      },
      getHeader: (k: string) => headers[k.toLowerCase()],
      status: (code: number) => {
        statusCode = code;
        return mockRes;
      },
      json: (payload: unknown) => {
        body = payload;
      },
    };

    const host = {
      switchToHttp: () => ({
        getResponse: () => mockRes,
      }),
    } as unknown as ArgumentsHost;

    const filter = new GlobalHttpExceptionFilter(createLogger('test', 'silent'));
    runWithLogContext({ correlation_id: 'corr-429', request_id: 'req-429' }, () => {
      filter.catch(
        new DomainException({
          status: 429,
          code: 'LOAD_SHED',
          message: 'Too many requests',
          retryAfterSeconds: 3,
        }),
        host,
      );
    });

    expect(statusCode).toBe(429);
    expect(headers['retry-after']).toBe('3');
    expect(headers['x-correlation-id']).toBe('corr-429');
    expect(body).toEqual({
      error: {
        code: 'LOAD_SHED',
        message: 'Too many requests',
        correlation_id: 'corr-429',
      },
    });
  });
});
