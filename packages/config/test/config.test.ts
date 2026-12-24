import { ApiGatewayEnvSchema, PaymentServiceEnvSchema, loadConfig } from '../src';

describe('@blinkut/config', () => {
  it('fails fast when required secrets are missing', () => {
    expect(() => loadConfig(PaymentServiceEnvSchema, {})).toThrow(
      'Invalid environment configuration',
    );
  });

  it('defaults EVAL_MODE_ENABLED to false (fail-closed)', () => {
    const cfg = loadConfig(ApiGatewayEnvSchema, {
      INTERNAL_SERVICE_TOKEN: 'internal-token-123456',
      JWT_SECRET: 'jwt-secret-value-123456',
      REDIS_URL: 'redis://localhost:6379',
      CATALOG_SERVICE_URL: 'http://localhost:3001',
      INVENTORY_SERVICE_URL: 'http://localhost:3002',
      CHECKOUT_SERVICE_URL: 'http://localhost:3003',
      PAYMENT_SERVICE_URL: 'http://localhost:3004',
    });
    expect(cfg.EVAL_MODE_ENABLED).toBe(false);
    expect(cfg.PORT).toBe(3000);
    expect(cfg.ADMISSION_MODE).toBe('eval_bypass_waiting_room');
  });

  it('rejects invalid payment mock failure rate', () => {
    expect(() =>
      loadConfig(PaymentServiceEnvSchema, {
        INTERNAL_SERVICE_TOKEN: 'internal-token-123456',
        DATABASE_URL: 'postgresql://u:p@localhost:5432/payment_db',
        KAFKA_BROKERS: 'localhost:9092',
        PAYMENT_WEBHOOK_SECRET: 'whsec_test',
        PAYMENT_WEBHOOK_CALLBACK_URL: 'http://localhost:3000/api/payments/webhook',
        PAYMENT_MOCK_FAILURE_RATE: '1.5',
      }),
    ).toThrow('PAYMENT_MOCK_FAILURE_RATE');
  });
});
