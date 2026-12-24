import { HttpStatus } from '@nestjs/common';
import { ERROR_CODES, HTTP_HEADERS, type EventEnvelope } from '@blinkut/contracts';
import { DomainException } from '@blinkut/observability';
import {
  formatOrder,
  hashCheckoutBody,
  type CheckoutRepository,
  type OrderRecord,
  type OrderResponseBody,
} from './checkout.repository';

export interface SagaConfig {
  internalServiceToken: string;
  inventoryServiceUrl: string;
  paymentServiceUrl: string;
  paymentTimeoutSeconds: number;
  idempotencyTtlHours: number;
}

export class CheckoutSagaService {
  constructor(
    private readonly repo: CheckoutRepository,
    private readonly cfg: SagaConfig,
  ) {}

  private internalHeaders(correlationId: string): Record<string, string> {
    return {
      'content-type': 'application/json',
      [HTTP_HEADERS.INTERNAL_SERVICE_TOKEN]: this.cfg.internalServiceToken,
      [HTTP_HEADERS.CORRELATION_ID]: correlationId,
    };
  }

  async initiateCheckout(input: {
    userId: string;
    reservationId: string;
    idempotencyKey: string;
    correlationId: string;
    traceId?: string | null;
  }): Promise<{ statusCode: number; body: OrderResponseBody; replayed: boolean }> {
    const requestHash = hashCheckoutBody(input.reservationId);
    const claim = await this.repo.checkOrClaimIdempotency({
      userId: input.userId,
      idempotencyKey: input.idempotencyKey,
      requestHash,
      ttlHours: this.cfg.idempotencyTtlHours,
    });

    if (claim.state === 'COMPLETED') {
      return { statusCode: 200, body: claim.body, replayed: true };
    }
    if (claim.state === 'CONFLICT') {
      throw new DomainException({
        status: HttpStatus.CONFLICT,
        code: ERROR_CODES.IDEMPOTENCY_KEY_CONFLICT,
        message: 'Idempotency-Key was already used with a different reservation_id.',
      });
    }
    if (claim.state === 'IN_PROGRESS') {
      if (claim.orderId) {
        const existingOrder = await this.repo.getOrderById(claim.orderId);
        if (existingOrder) {
          if (existingOrder.status === 'INITIATED') {
            const resumed = await this.completePaymentInitiation(
              existingOrder,
              input.correlationId,
              input.traceId,
            );
            return { statusCode: 200, body: formatOrder(resumed), replayed: true };
          }
          return { statusCode: 200, body: formatOrder(existingOrder), replayed: true };
        }
      }
      throw new DomainException({
        status: HttpStatus.CONFLICT,
        code: ERROR_CODES.IDEMPOTENCY_IN_PROGRESS,
        message: 'Checkout with this Idempotency-Key is currently in progress.',
      });
    }

    // Validate reservation against Inventory Service (performs lazy expiry!)
    let resResp: globalThis.Response;
    try {
      resResp = await fetch(
        `${this.cfg.inventoryServiceUrl}/internal/reservations/${encodeURIComponent(input.reservationId)}`,
        {
          headers: this.internalHeaders(input.correlationId),
          signal: AbortSignal.timeout(5_000),
        },
      );
    } catch {
      await this.repo.releaseIdempotencyClaim(input.userId, input.idempotencyKey);
      throw new DomainException({
        status: HttpStatus.SERVICE_UNAVAILABLE,
        code: ERROR_CODES.SERVICE_UNAVAILABLE,
        message: 'Inventory service unavailable.',
      });
    }

    if (!resResp.ok) {
      await this.repo.releaseIdempotencyClaim(input.userId, input.idempotencyKey);
      throw new DomainException({
        status: resResp.status === 404 ? HttpStatus.NOT_FOUND : HttpStatus.CONFLICT,
        code: resResp.status === 404 ? ERROR_CODES.NOT_FOUND : ERROR_CODES.RESERVATION_NOT_ACTIVE,
        message: 'Reservation not found or unavailable.',
      });
    }

    const reservation = (await resResp.json()) as {
      id: string;
      store_id: string;
      product_id: string;
      user_id: string;
      qty: number;
      status: string;
      price_paise?: number;
      currency?: string;
    };

    if (reservation.user_id !== input.userId) {
      await this.repo.releaseIdempotencyClaim(input.userId, input.idempotencyKey);
      throw new DomainException({
        status: HttpStatus.FORBIDDEN,
        code: ERROR_CODES.FORBIDDEN,
        message: 'Reservation belongs to a different user.',
      });
    }

    if (reservation.status !== 'ACTIVE') {
      await this.repo.releaseIdempotencyClaim(input.userId, input.idempotencyKey);
      throw new DomainException({
        status: HttpStatus.CONFLICT,
        code:
          reservation.status === 'EXPIRED'
            ? ERROR_CODES.RESERVATION_EXPIRED
            : ERROR_CODES.RESERVATION_NOT_ACTIVE,
        message: `Reservation is ${reservation.status} and cannot be checked out.`,
      });
    }

    const order = await this.repo.createInitiatedOrder({
      userId: input.userId,
      reservationId: reservation.id,
      storeId: reservation.store_id,
      productId: reservation.product_id,
      qty: reservation.qty,
      amountPaise: (reservation.price_paise ?? 49900) * reservation.qty,
      currency: reservation.currency ?? 'INR',
      idempotencyKey: input.idempotencyKey,
      correlationId: input.correlationId,
      traceId: input.traceId,
    });

    const pendingOrder = await this.completePaymentInitiation(
      order,
      input.correlationId,
      input.traceId,
    );
    return { statusCode: 201, body: formatOrder(pendingOrder), replayed: false };
  }

  async completePaymentInitiation(
    order: OrderRecord,
    correlationId: string,
    traceId?: string | null,
  ): Promise<OrderRecord> {
    if (order.status !== 'INITIATED') return order;

    const payResp = await fetch(`${this.cfg.paymentServiceUrl}/internal/payments`, {
      method: 'POST',
      headers: this.internalHeaders(correlationId),
      body: JSON.stringify({
        order_id: order.id,
        user_id: order.user_id,
        amount_paise: order.amount_paise,
        currency: order.currency.trim(),
        payment_idempotency_key: order.payment_idempotency_key,
      }),
      signal: AbortSignal.timeout(5_000),
    });

    if (!payResp.ok) {
      throw new DomainException({
        status: HttpStatus.BAD_GATEWAY,
        code: ERROR_CODES.SERVICE_UNAVAILABLE,
        message: `Payment initiation failed with status ${payResp.status}.`,
      });
    }

    const payment = (await payResp.json()) as { payment_id: string };
    return this.repo.markPaymentPending({
      orderId: order.id,
      paymentId: payment.payment_id,
      paymentTimeoutSeconds: this.cfg.paymentTimeoutSeconds,
      correlationId,
      traceId,
    });
  }

  /**
   * Idempotent handler for payment.events (called by Redpanda consumer or internal relay).
   */
  async handlePaymentEvent(
    envelope: EventEnvelope,
  ): Promise<{ processed: boolean; status?: string }> {
    const claimed = await this.repo.claimEvent(envelope, 'checkout-saga', 'payment.events');
    if (!claimed) {
      return { processed: false };
    }

    const payload = envelope.payload as {
      order_id?: string;
      payment_id?: string;
      failure_code?: string;
    };
    const orderId = payload.order_id;
    if (!orderId) return { processed: true };

    if (envelope.event_type === 'payment.succeeded') {
      const updated = await this.advanceOnPaymentSucceeded(
        orderId,
        payload.payment_id ?? null,
        envelope.event_id,
        envelope.correlation_id,
        envelope.trace_id,
      );
      return { processed: true, status: updated?.status };
    }

    if (envelope.event_type === 'payment.failed') {
      const updated = await this.advanceOnPaymentFailed(
        orderId,
        payload.failure_code ?? 'PAYMENT_FAILED',
        envelope.event_id,
        envelope.correlation_id,
        envelope.trace_id,
      );
      return { processed: true, status: updated?.status };
    }

    return { processed: true };
  }

  async advanceOnPaymentSucceeded(
    orderId: string,
    paymentId: string | null,
    triggerEventId: string | null,
    correlationId: string,
    traceId?: string | null,
  ): Promise<OrderRecord | null> {
    const order = await this.repo.getOrderById(orderId);
    if (!order) return null;

    if (order.status === 'CONFIRMED' || order.status === 'REFUNDED') {
      return order;
    }

    // Late payment after order already CANCELLED or TIMED_OUT -> NEVER fulfill; compensate via refund!
    if (order.status === 'CANCELLED' || order.status === 'TIMED_OUT') {
      return this.compensateRefund(
        order,
        paymentId ?? order.payment_id,
        'LATE_PAYMENT_AFTER_CANCELLATION',
        triggerEventId,
        correlationId,
        traceId,
      );
    }

    await this.repo.transitionOrderState(
      order.id,
      ['INITIATED', 'PAYMENT_PENDING', 'RECONCILING', 'RELEASING_INVENTORY'],
      'CONFIRMING_INVENTORY',
      'PAYMENT_SUCCEEDED',
      { triggerEventId, correlationId, traceId },
    );

    // Confirm reservation atomically in Inventory Service
    const invResp = await fetch(
      `${this.cfg.inventoryServiceUrl}/internal/reservations/${encodeURIComponent(order.reservation_id)}/confirm`,
      {
        method: 'POST',
        headers: this.internalHeaders(correlationId),
        body: JSON.stringify({ order_id: order.id }),
        signal: AbortSignal.timeout(5_000),
      },
    );

    if (invResp.ok) {
      return this.repo.transitionOrderState(
        order.id,
        ['CONFIRMING_INVENTORY'],
        'CONFIRMED',
        'INVENTORY_CONFIRMED',
        {
          triggerEventId,
          correlationId,
          traceId,
          outboxEventType: 'order.confirmed',
          outboxPayload: (o) => ({
            order_id: o.id,
            user_id: o.user_id,
            reservation_id: o.reservation_id,
            payment_id: paymentId ?? o.payment_id,
            store_id: o.store_id,
            product_id: o.product_id,
            qty: o.qty,
            amount_paise: o.amount_paise,
            currency: o.currency.trim(),
            confirmed_at: new Date().toISOString(),
          }),
        },
      );
    }

    if (invResp.status === 409) {
      // Reservation EXPIRED or RELEASED while payment was in flight -> safe refund compensation!
      return this.compensateRefund(
        order,
        paymentId ?? order.payment_id,
        'RESERVATION_UNAVAILABLE_AFTER_PAYMENT',
        triggerEventId,
        correlationId,
        traceId,
      );
    }

    // Transient 5xx -> stays in CONFIRMING_INVENTORY for SagaReconciler recovery
    return this.repo.getOrderById(order.id);
  }

  async advanceOnPaymentFailed(
    orderId: string,
    failureCode: string,
    triggerEventId: string | null,
    correlationId: string,
    traceId?: string | null,
  ): Promise<OrderRecord | null> {
    const order = await this.repo.getOrderById(orderId);
    if (!order) return null;
    if (['CONFIRMED', 'CANCELLED', 'TIMED_OUT', 'REFUNDED'].includes(order.status)) {
      return order;
    }

    await this.repo.transitionOrderState(
      order.id,
      ['INITIATED', 'PAYMENT_PENDING', 'RECONCILING'],
      'RELEASING_INVENTORY',
      'PAYMENT_FAILED',
      { triggerEventId, correlationId, traceId, failureReason: failureCode },
    );

    const relResp = await fetch(
      `${this.cfg.inventoryServiceUrl}/internal/reservations/${encodeURIComponent(order.reservation_id)}/release`,
      {
        method: 'POST',
        headers: this.internalHeaders(correlationId),
        body: JSON.stringify({ reason: failureCode, order_id: order.id }),
        signal: AbortSignal.timeout(5_000),
      },
    );

    if (relResp.ok || relResp.status === 404) {
      return this.repo.transitionOrderState(
        order.id,
        ['RELEASING_INVENTORY'],
        'CANCELLED',
        'INVENTORY_RELEASED_ON_PAYMENT_FAILURE',
        {
          triggerEventId,
          correlationId,
          traceId,
          failureReason: failureCode,
          outboxEventType: 'order.cancelled',
          outboxPayload: (o) => ({
            order_id: o.id,
            user_id: o.user_id,
            reservation_id: o.reservation_id,
            payment_id: o.payment_id,
            reason: failureCode,
          }),
        },
      );
    }

    return this.repo.getOrderById(order.id);
  }

  async compensateRefund(
    order: OrderRecord,
    paymentId: string | null,
    reason: string,
    triggerEventId: string | null,
    correlationId: string,
    traceId?: string | null,
  ): Promise<OrderRecord | null> {
    if (!paymentId) return order;

    await this.repo.transitionOrderState(
      order.id,
      ['CONFIRMING_INVENTORY', 'CANCELLED', 'TIMED_OUT', 'PAYMENT_PENDING', 'RECONCILING'],
      'COMPENSATING_REFUND',
      reason,
      {
        triggerEventId,
        correlationId,
        traceId,
        failureReason: reason,
        outboxEventType: 'order.compensation_started',
        outboxPayload: (o) => ({
          order_id: o.id,
          user_id: o.user_id,
          reservation_id: o.reservation_id,
          payment_id: paymentId,
          compensation_type: 'REFUND',
          reason,
        }),
      },
    );

    const refResp = await fetch(
      `${this.cfg.paymentServiceUrl}/internal/payments/${encodeURIComponent(paymentId)}/refund`,
      {
        method: 'POST',
        headers: this.internalHeaders(correlationId),
        body: JSON.stringify({ order_id: order.id, reason }),
        signal: AbortSignal.timeout(5_000),
      },
    );

    if (refResp.ok) {
      const refBody = (await refResp.json()) as { compensationType?: 'REFUND' | 'VOID' };
      return this.repo.transitionOrderState(
        order.id,
        ['COMPENSATING_REFUND'],
        'REFUNDED',
        'PAYMENT_COMPENSATED',
        {
          triggerEventId,
          correlationId,
          traceId,
          outboxEventType: 'order.refunded',
          outboxPayload: (o) => ({
            order_id: o.id,
            user_id: o.user_id,
            payment_id: paymentId,
            amount_paise: o.amount_paise,
            currency: o.currency.trim(),
            compensation_type: refBody.compensationType ?? 'REFUND',
            reason,
            refunded_at: new Date().toISOString(),
          }),
        },
      );
    }

    return this.repo.getOrderById(order.id);
  }

  /**
   * Reconciles timed-out PAYMENT_PENDING orders and recovers stuck in-flight sagas after crashes.
   */
  async reconcileBatch(recoverOlderThanSeconds = 5): Promise<number> {
    let handled = 0;
    const timedOut = await this.repo.findTimedOutPendingOrders(50);
    for (const order of timedOut) {
      const corr = order.correlation_id;
      await this.repo.transitionOrderState(
        order.id,
        ['PAYMENT_PENDING'],
        'RECONCILING',
        'PAYMENT_TIMEOUT_DEADLINE',
        {
          correlationId: corr,
        },
      );

      const payResp = await fetch(
        `${this.cfg.paymentServiceUrl}/internal/payments/by-key/${encodeURIComponent(order.payment_idempotency_key)}`,
        { headers: this.internalHeaders(corr), signal: AbortSignal.timeout(5_000) },
      );

      if (payResp.ok) {
        const pay = (await payResp.json()) as { id: string; status: string };
        if (pay.status === 'SUCCEEDED') {
          await this.advanceOnPaymentSucceeded(order.id, pay.id, null, corr);
        } else if (pay.status === 'FAILED') {
          await this.advanceOnPaymentFailed(order.id, 'PAYMENT_FAILED', null, corr);
        } else {
          await fetch(
            `${this.cfg.paymentServiceUrl}/internal/payments/${encodeURIComponent(pay.id)}/timeout`,
            {
              method: 'POST',
              headers: this.internalHeaders(corr),
              signal: AbortSignal.timeout(5_000),
            },
          );
          await fetch(
            `${this.cfg.inventoryServiceUrl}/internal/reservations/${encodeURIComponent(order.reservation_id)}/release`,
            {
              method: 'POST',
              headers: this.internalHeaders(corr),
              body: JSON.stringify({ reason: 'PAYMENT_TIMEOUT', order_id: order.id }),
              signal: AbortSignal.timeout(5_000),
            },
          );
          await this.repo.transitionOrderState(
            order.id,
            ['RECONCILING'],
            'TIMED_OUT',
            'PAYMENT_TIMEOUT',
            {
              correlationId: corr,
              failureReason: 'PAYMENT_TIMEOUT',
              outboxEventType: 'order.timed_out',
              outboxPayload: (o) => ({
                order_id: o.id,
                user_id: o.user_id,
                reservation_id: o.reservation_id,
                payment_id: pay.id,
                timed_out_at: new Date().toISOString(),
              }),
            },
          );
        }
        handled++;
      }
    }

    const stuck = await this.repo.findRecoverableInFlightOrders(recoverOlderThanSeconds, 50);
    for (const order of stuck) {
      if (order.status === 'INITIATED') {
        await this.completePaymentInitiation(order, order.correlation_id, order.trace_id);
        handled++;
      } else if (order.status === 'CONFIRMING_INVENTORY') {
        await this.advanceOnPaymentSucceeded(
          order.id,
          order.payment_id,
          null,
          order.correlation_id,
        );
        handled++;
      } else if (order.status === 'RELEASING_INVENTORY') {
        await this.advanceOnPaymentFailed(
          order.id,
          order.failure_reason ?? 'RETRY_RELEASE',
          null,
          order.correlation_id,
        );
        handled++;
      } else if (order.status === 'COMPENSATING_REFUND') {
        await this.compensateRefund(
          order,
          order.payment_id,
          order.failure_reason ?? 'RETRY_REFUND',
          null,
          order.correlation_id,
        );
        handled++;
      }
    }
    return handled;
  }
}
