import {
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  Inject,
  Param,
  Post,
  Req,
} from '@nestjs/common';
import type { RawBodyRequest } from '@nestjs/common';
import type { Request } from 'express';
import { z } from 'zod';
import { ERROR_CODES, HTTP_HEADERS } from '@blinkut/contracts';
import { Counter, DomainException, getLogContext, type Registry } from '@blinkut/observability';
import { safeEqualString, verifyWebhookSignature } from '@blinkut/security';
import type { PaymentRepository } from './payment.repository';

export const PAYMENT_REPO = Symbol('PAYMENT_REPO');
export const PAYMENT_SETTINGS = Symbol('PAYMENT_SETTINGS');
export const PAYMENT_METRICS = Symbol('PAYMENT_METRICS');

export interface PaymentSettings {
  internalServiceToken: string;
  webhookSecret: string;
  webhookReplayWindowSec: number;
  mockDelayMs: number;
  mockFailureRate: number;
}

export class PaymentMetrics {
  public readonly paymentsTotal: Counter;
  public readonly webhookDuplicatesTotal: Counter;
  public readonly webhookSignatureFailuresTotal: Counter;
  public readonly refundsTotal: Counter;

  constructor(registry: Registry) {
    this.paymentsTotal = new Counter({
      name: 'payments_total',
      help: 'Total payment outcomes',
      labelNames: ['outcome'],
      registers: [registry],
    });
    this.webhookDuplicatesTotal = new Counter({
      name: 'payment_duplicate_webhooks_total',
      help: 'Duplicate verified webhook deliveries ignored idempotently',
      registers: [registry],
    });
    this.webhookSignatureFailuresTotal = new Counter({
      name: 'payment_webhook_signature_failures_total',
      help: 'Rejected webhook signature verification attempts',
      registers: [registry],
    });
    this.refundsTotal = new Counter({
      name: 'payment_refunds_total',
      help: 'Total void/refund compensations executed',
      labelNames: ['type'],
      registers: [registry],
    });
  }
}

const CreatePaymentSchema = z
  .object({
    order_id: z.string().uuid(),
    user_id: z.string().min(1),
    amount_paise: z.number().int().min(0),
    currency: z.string().length(3).default('INR'),
    payment_idempotency_key: z.string().min(1).max(160),
    mock_outcome: z.enum(['SUCCEEDED', 'FAILED', 'TIMEOUT']).optional(),
    mock_delay_ms: z.number().int().min(0).max(60_000).optional(),
  })
  .strict();

const WebhookPayloadSchema = z.object({
  event_id: z.string().min(1).max(128),
  event_type: z.enum(['payment.succeeded', 'payment.failed', 'payment.refunded', 'payment.voided']),
  payment_id: z.string().uuid(),
  order_id: z.string().uuid(),
  provider_ref: z.string().optional(),
  amount_paise: z.number().int().min(0).optional(),
  currency: z.string().length(3).optional(),
  failure_code: z.string().nullable().optional(),
  failure_message: z.string().nullable().optional(),
  occurred_at: z.string().min(1),
});

const RefundBodySchema = z
  .object({
    order_id: z.string().uuid(),
    reason: z.string().min(1).max(200),
  })
  .strict();

@Controller()
export class PaymentController {
  constructor(
    @Inject(PAYMENT_REPO) private readonly repo: PaymentRepository,
    @Inject(PAYMENT_SETTINGS) private readonly settings: PaymentSettings,
    @Inject(PAYMENT_METRICS) private readonly metrics: PaymentMetrics,
  ) {}

  private assertInternalAuth(token: string | undefined): void {
    if (!token || !safeEqualString(token, this.settings.internalServiceToken)) {
      throw new DomainException({
        status: HttpStatus.UNAUTHORIZED,
        code: ERROR_CODES.UNAUTHORIZED,
        message: 'Invalid internal service token.',
      });
    }
  }

  private getTrace() {
    const ctx = getLogContext();
    return {
      correlationId: ctx?.correlation_id ?? 'unknown',
      traceId: ctx?.trace_id ?? null,
    };
  }

  @Post('/api/payments/webhook')
  @HttpCode(HttpStatus.OK)
  async receiveWebhook(
    @Req() req: RawBodyRequest<Request>,
    @Headers(HTTP_HEADERS.WEBHOOK_SIGNATURE) signatureHeader: string | undefined,
  ): Promise<{ received: true; duplicate: boolean; event_id: string }> {
    const rawBody = req.rawBody;
    if (!rawBody || !Buffer.isBuffer(rawBody)) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'Raw request body unavailable for signature verification.',
      });
    }

    const verify = verifyWebhookSignature({
      rawBody,
      signatureHeader,
      secret: this.settings.webhookSecret,
      replayWindowSec: this.settings.webhookReplayWindowSec,
    });
    if (!verify.valid || verify.timestamp === undefined) {
      this.metrics.webhookSignatureFailuresTotal.inc();
      throw new DomainException({
        status: HttpStatus.UNAUTHORIZED,
        code: ERROR_CODES.INVALID_WEBHOOK_SIGNATURE,
        message: verify.reason ?? 'Invalid webhook signature.',
      });
    }

    let parsedJson: unknown;
    try {
      parsedJson = JSON.parse(rawBody.toString('utf8'));
    } catch {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'Invalid JSON webhook body.',
      });
    }

    const parsed = WebhookPayloadSchema.safeParse(parsedJson);
    if (!parsed.success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: parsed.error.issues
          .map((i) => `${i.path.join('.') || 'body'}: ${i.message}`)
          .join('; '),
      });
    }

    const { correlationId, traceId } = this.getTrace();
    const result = await this.repo.recordVerifiedWebhook({
      rawBody,
      signatureTimestamp: verify.timestamp,
      payload: parsed.data,
      correlationId,
      traceId,
    });

    if (result.duplicate) {
      this.metrics.webhookDuplicatesTotal.inc();
    } else if (result.transitioned) {
      this.metrics.paymentsTotal.inc({
        outcome: parsed.data.event_type === 'payment.succeeded' ? 'succeeded' : 'failed',
      });
    }

    return { received: true, duplicate: result.duplicate, event_id: result.eventId };
  }

  @Post('/internal/payments')
  @HttpCode(HttpStatus.CREATED)
  async createPayment(
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const parsed = CreatePaymentSchema.safeParse(rawBody);
    if (!parsed.success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: parsed.error.issues
          .map((i) => `${i.path.join('.') || 'body'}: ${i.message}`)
          .join('; '),
      });
    }
    const { correlationId, traceId } = this.getTrace();
    const { payment, replayed } = await this.repo.createPaymentIntent({
      orderId: parsed.data.order_id,
      userId: parsed.data.user_id,
      amountPaise: parsed.data.amount_paise,
      currency: parsed.data.currency,
      paymentIdempotencyKey: parsed.data.payment_idempotency_key,
      mockDelayMs: parsed.data.mock_delay_ms ?? this.settings.mockDelayMs,
      mockFailureRate: this.settings.mockFailureRate,
      mockOutcome: parsed.data.mock_outcome,
      correlationId,
      traceId,
    });
    return {
      payment_id: payment.id,
      order_id: payment.order_id,
      status: payment.status,
      replayed,
    };
  }

  @Get('/internal/payments/by-key/:key')
  async getByKey(
    @Param('key') key: string,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const payment = await this.repo.getByIdempotencyKey(key);
    if (!payment) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Payment not found.',
      });
    }
    return payment;
  }

  @Get('/internal/payments/by-order/:orderId')
  async getByOrder(
    @Param('orderId') orderId: string,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const payment = await this.repo.getByOrderId(orderId);
    if (!payment) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Payment not found.',
      });
    }
    return payment;
  }

  @Post('/internal/payments/:id/timeout')
  @HttpCode(HttpStatus.OK)
  async markTimeout(
    @Param('id') id: string,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const payment = await this.repo.markTimedOut(id);
    if (!payment) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Payment not found.',
      });
    }
    return { payment_id: payment.id, status: payment.status };
  }

  @Post('/internal/payments/:id/refund')
  @HttpCode(HttpStatus.OK)
  async refund(
    @Param('id') id: string,
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const parsed = RefundBodySchema.safeParse(rawBody);
    if (!parsed.success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: parsed.error.issues
          .map((i) => `${i.path.join('.') || 'body'}: ${i.message}`)
          .join('; '),
      });
    }
    const { correlationId, traceId } = this.getTrace();
    const res = await this.repo.compensatePayment({
      paymentId: id,
      orderId: parsed.data.order_id,
      reason: parsed.data.reason,
      correlationId,
      traceId,
    });
    if (!res) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Payment not found.',
      });
    }
    if (!res.alreadyCompensated) {
      this.metrics.refundsTotal.inc({ type: res.compensationType });
    }
    return res;
  }
}
