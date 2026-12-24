export const HTTP_HEADERS = {
  CORRELATION_ID: 'x-correlation-id',
  REQUEST_ID: 'x-request-id',
  TRACEPARENT: 'traceparent',
  IDEMPOTENCY_KEY: 'idempotency-key',
  IDEMPOTENCY_REPLAYED: 'idempotency-replayed',
  WEBHOOK_SIGNATURE: 'x-signature',
  INTERNAL_SERVICE_TOKEN: 'x-internal-service-token',
  EVAL_SECRET: 'x-eval-secret',
  RETRY_AFTER: 'retry-after',
  USER_ID: 'x-user-id',
} as const;

export const KAFKA_TOPICS = {
  INVENTORY_EVENTS: 'inventory.events',
  INVENTORY_EVENTS_DLQ: 'inventory.events.dlq',
  ORDER_EVENTS: 'order.events',
  ORDER_EVENTS_DLQ: 'order.events.dlq',
  PAYMENT_EVENTS: 'payment.events',
  PAYMENT_EVENTS_DLQ: 'payment.events.dlq',
  NOTIFICATION_EVENTS: 'notification.events',
} as const;

export const ERROR_CODES = {
  VALIDATION_ERROR: 'VALIDATION_ERROR',
  UNAUTHORIZED: 'UNAUTHORIZED',
  FORBIDDEN: 'FORBIDDEN',
  NOT_FOUND: 'NOT_FOUND',
  SOLD_OUT: 'SOLD_OUT',
  RESERVATION_EXPIRED: 'RESERVATION_EXPIRED',
  RESERVATION_NOT_ACTIVE: 'RESERVATION_NOT_ACTIVE',
  IDEMPOTENCY_KEY_MISSING: 'IDEMPOTENCY_KEY_MISSING',
  IDEMPOTENCY_KEY_CONFLICT: 'IDEMPOTENCY_KEY_CONFLICT',
  IDEMPOTENCY_IN_PROGRESS: 'IDEMPOTENCY_IN_PROGRESS',
  INVALID_WEBHOOK_SIGNATURE: 'INVALID_WEBHOOK_SIGNATURE',
  RATE_LIMITED: 'RATE_LIMITED',
  LOAD_SHED: 'LOAD_SHED',
  SERVICE_UNAVAILABLE: 'SERVICE_UNAVAILABLE',
  INTERNAL_ERROR: 'INTERNAL_ERROR',
} as const;

export type ErrorCode = (typeof ERROR_CODES)[keyof typeof ERROR_CODES];

export interface ErrorEnvelope {
  error: {
    code: ErrorCode | string;
    message: string;
    correlation_id: string;
    details?: Record<string, unknown>;
  };
}

export interface HealthCheckDetail {
  status: 'ok' | 'error';
  latency_ms?: number;
  message?: string;
}

export interface HealthResponse {
  status: 'ok' | 'degraded' | 'error';
  service: string;
  timestamp: string;
  checks?: Record<string, HealthCheckDetail>;
}

export interface EventEnvelope<TPayload = Record<string, unknown>> {
  event_id: string;
  event_type: string;
  event_version: number;
  aggregate_type: 'inventory_item' | 'order' | 'payment' | 'notification';
  aggregate_id: string;
  aggregate_version: number;
  occurred_at: string;
  correlation_id: string;
  trace_id: string | null;
  producer: string;
  payload: TPayload;
}

export type OrderStatus =
  | 'INITIATED'
  | 'PAYMENT_PENDING'
  | 'RECONCILING'
  | 'CONFIRMING_INVENTORY'
  | 'RELEASING_INVENTORY'
  | 'COMPENSATING_REFUND'
  | 'CONFIRMED'
  | 'CANCELLED'
  | 'TIMED_OUT'
  | 'REFUNDED'
  | 'REFUND_FAILED';

export type ReservationStatus = 'ACTIVE' | 'CONFIRMED' | 'RELEASED' | 'EXPIRED';

export type PaymentStatus =
  | 'INITIATED'
  | 'PENDING'
  | 'SUCCEEDED'
  | 'FAILED'
  | 'TIMED_OUT'
  | 'VOIDED'
  | 'REFUNDED';
