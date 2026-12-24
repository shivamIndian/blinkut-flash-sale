import { z } from 'zod';

const boolString = z
  .enum(['true', 'false', '1', '0'])
  .default('false')
  .transform((v) => v === 'true' || v === '1');

const intFromEnv = (fallback: number, min = 0) =>
  z.coerce.number().int().min(min).default(fallback);

const floatFromEnv = (fallback: number, min = 0, max = 1) =>
  z.coerce.number().min(min).max(max).default(fallback);

export const BaseEnvSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
  CORS_ORIGINS: z.string().default('http://localhost:3000'),
  INTERNAL_SERVICE_TOKEN: z.string().min(16, 'INTERNAL_SERVICE_TOKEN must be at least 16 chars'),
  OTEL_EXPORTER_OTLP_ENDPOINT: z.string().url().optional(),
});

export const ApiGatewayEnvSchema = BaseEnvSchema.extend({
  PORT: intFromEnv(3000, 1),
  JWT_SECRET: z.string().min(16, 'JWT_SECRET must be at least 16 chars'),
  JWT_EXPIRES_IN_SEC: intFromEnv(3600, 60),
  EVAL_MODE_ENABLED: boolString,
  EVAL_SETUP_SECRET: z.string().optional().default(''),
  REDIS_URL: z.string().url(),
  CATALOG_SERVICE_URL: z.string().url(),
  INVENTORY_SERVICE_URL: z.string().url(),
  CHECKOUT_SERVICE_URL: z.string().url(),
  PAYMENT_SERVICE_URL: z.string().url(),
  ADMISSION_MODE: z
    .enum(['strict', 'eval_bypass_waiting_room'])
    .default('eval_bypass_waiting_room'),
  RATE_LIMIT_MAX_REQUESTS: intFromEnv(120, 1),
  RATE_LIMIT_WINDOW_SEC: intFromEnv(60, 1),
  ADMISSION_MAX_INFLIGHT: intFromEnv(50, 1),
  WAITING_ROOM_ACTIVE_CAP: intFromEnv(100, 1),
  WAITING_ROOM_PERMIT_TTL_SEC: intFromEnv(120, 5),
});

export const CatalogServiceEnvSchema = BaseEnvSchema.extend({
  PORT: intFromEnv(3001, 1),
  DATABASE_URL: z.string().url(),
  DB_POOL_MAX: intFromEnv(15, 1),
  REDIS_URL: z.string().url(),
  CATALOG_CACHE_TTL_SEC: intFromEnv(30, 1),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_CLIENT_ID: z.string().default('blinkut-catalog-service'),
});

export const InventoryServiceEnvSchema = BaseEnvSchema.extend({
  PORT: intFromEnv(3002, 1),
  DATABASE_URL: z.string().url(),
  DB_POOL_MAX: intFromEnv(15, 1),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_CLIENT_ID: z.string().default('blinkut-inventory-service'),
  RESERVATION_TTL_SECONDS: intFromEnv(300, 1),
  EXPIRY_SWEEP_INTERVAL_MS: intFromEnv(5000, 250),
  MAX_RESERVATION_QTY: intFromEnv(10, 1),
});

export const CheckoutServiceEnvSchema = BaseEnvSchema.extend({
  PORT: intFromEnv(3003, 1),
  DATABASE_URL: z.string().url(),
  DB_POOL_MAX: intFromEnv(15, 1),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_CLIENT_ID: z.string().default('blinkut-checkout-service'),
  INVENTORY_SERVICE_URL: z.string().url(),
  PAYMENT_SERVICE_URL: z.string().url(),
  PAYMENT_TIMEOUT_SECONDS: intFromEnv(120, 1),
  IDEMPOTENCY_TTL_HOURS: intFromEnv(24, 1),
});

export const PaymentServiceEnvSchema = BaseEnvSchema.extend({
  PORT: intFromEnv(3004, 1),
  DATABASE_URL: z.string().url(),
  DB_POOL_MAX: intFromEnv(15, 1),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_CLIENT_ID: z.string().default('blinkut-payment-service'),
  PAYMENT_WEBHOOK_SECRET: z.string().min(8, 'PAYMENT_WEBHOOK_SECRET is required'),
  WEBHOOK_REPLAY_WINDOW_SEC: intFromEnv(300, 1),
  PAYMENT_WEBHOOK_CALLBACK_URL: z.string().url(),
  PAYMENT_MOCK_DELAY_MS: intFromEnv(200, 0),
  PAYMENT_MOCK_FAILURE_RATE: floatFromEnv(0.0, 0, 1),
});

export const NotificationWorkerEnvSchema = BaseEnvSchema.extend({
  PORT: intFromEnv(3005, 1),
  DATABASE_URL: z.string().url(),
  DB_POOL_MAX: intFromEnv(10, 1),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_CLIENT_ID: z.string().default('blinkut-notification-worker'),
});

export const AiOpsMcpEnvSchema = BaseEnvSchema.extend({
  PORT: intFromEnv(3006, 1),
  PROMETHEUS_URL: z.string().url(),
  LOKI_URL: z.string().url(),
  CATALOG_SERVICE_URL: z.string().url(),
  INVENTORY_SERVICE_URL: z.string().url(),
  CHECKOUT_SERVICE_URL: z.string().url(),
  PAYMENT_SERVICE_URL: z.string().url(),
  NOTIFICATION_SERVICE_URL: z.string().url(),
});

export function loadConfig<TSchema extends z.ZodTypeAny>(
  schema: TSchema,
  env: NodeJS.ProcessEnv = process.env,
): z.infer<TSchema> {
  const result = schema.safeParse(env);
  if (!result.success) {
    const details = result.error.issues
      .map((issue) => `${issue.path.join('.') || 'env'}: ${issue.message}`)
      .join('; ');
    throw new Error(`Invalid environment configuration: ${details}`);
  }
  return result.data;
}

export function parseKafkaBrokers(raw: string): string[] {
  return raw
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);
}

export function parseCorsOrigins(raw: string): string[] {
  return raw
    .split(',')
    .map((o) => o.trim())
    .filter(Boolean);
}
