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
  Res,
} from '@nestjs/common';
import type { Response } from 'express';
import { z } from 'zod';
import { ERROR_CODES, HTTP_HEADERS, type EventEnvelope } from '@blinkut/contracts';
import { DomainException, getLogContext, updateLogContext } from '@blinkut/observability';
import { safeEqualString } from '@blinkut/security';
import { formatOrder, type CheckoutRepository } from './checkout.repository';
import type { CheckoutSagaService } from './checkout.saga';

export const CHECKOUT_REPO = Symbol('CHECKOUT_REPO');
export const CHECKOUT_SAGA = Symbol('CHECKOUT_SAGA');
export const CHECKOUT_INTERNAL_TOKEN = Symbol('CHECKOUT_INTERNAL_TOKEN');

const CheckoutBodySchema = z.object({ reservation_id: z.string().uuid() }).strict();
const UuidSchema = z.string().uuid();

@Controller()
export class CheckoutController {
  constructor(
    @Inject(CHECKOUT_REPO) private readonly repo: CheckoutRepository,
    @Inject(CHECKOUT_SAGA) private readonly saga: CheckoutSagaService,
    @Inject(CHECKOUT_INTERNAL_TOKEN) private readonly internalToken: string,
  ) {}

  private assertInternalAuth(token: string | undefined): void {
    if (!token || !safeEqualString(token, this.internalToken)) {
      throw new DomainException({
        status: HttpStatus.UNAUTHORIZED,
        code: ERROR_CODES.UNAUTHORIZED,
        message: 'Invalid internal service token.',
      });
    }
  }

  @Post('/api/checkout')
  async checkout(
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.IDEMPOTENCY_KEY) idempotencyKey: string | undefined,
    @Headers(HTTP_HEADERS.USER_ID) userIdHeader: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ) {
    if (!idempotencyKey || idempotencyKey.trim().length === 0) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.IDEMPOTENCY_KEY_MISSING,
        message: 'Idempotency-Key header is required.',
      });
    }
    const parsed = CheckoutBodySchema.safeParse(rawBody);
    if (!parsed.success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: parsed.error.issues
          .map((i) => `${i.path.join('.') || 'body'}: ${i.message}`)
          .join('; '),
      });
    }

    const userId = userIdHeader?.trim() || 'anonymous';
    const ctx = getLogContext();
    const result = await this.saga.initiateCheckout({
      userId,
      reservationId: parsed.data.reservation_id,
      idempotencyKey: idempotencyKey.trim(),
      correlationId: ctx?.correlation_id ?? 'checkout',
      traceId: ctx?.trace_id ?? null,
    });

    updateLogContext({
      order_id: result.body.id,
      reservation_id: result.body.reservation_id,
      user_id: userId,
    });
    if (result.replayed) {
      res.setHeader(HTTP_HEADERS.IDEMPOTENCY_REPLAYED, 'true');
    }
    res.status(result.statusCode);
    return result.body;
  }

  @Get('/api/orders/:id')
  async getOrder(
    @Param('id') id: string,
    @Headers(HTTP_HEADERS.USER_ID) userIdHeader: string | undefined,
  ) {
    if (!UuidSchema.safeParse(id).success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'Invalid order ID format.',
      });
    }
    const order = await this.repo.getOrderById(id);
    if (!order) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Order not found.',
      });
    }
    if (userIdHeader && userIdHeader.trim() !== order.user_id) {
      throw new DomainException({
        status: HttpStatus.FORBIDDEN,
        code: ERROR_CODES.FORBIDDEN,
        message: 'Order belongs to a different user.',
      });
    }
    return formatOrder(order);
  }

  @Post('/internal/events/payment')
  @HttpCode(HttpStatus.OK)
  async handlePaymentEvent(
    @Body() envelope: EventEnvelope,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) token?: string,
  ) {
    this.assertInternalAuth(token);
    return this.saga.handlePaymentEvent(envelope);
  }

  @Post('/internal/saga/reconcile')
  @HttpCode(HttpStatus.OK)
  async reconcile(@Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) token?: string) {
    this.assertInternalAuth(token);
    const handled = await this.saga.reconcileBatch(5);
    return { handled };
  }
}
