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
  Query,
  Req,
  Res,
} from '@nestjs/common';
import type { RawBodyRequest } from '@nestjs/common';
import type { Request, Response } from 'express';
import { z } from 'zod';
import { ERROR_CODES, HTTP_HEADERS } from '@blinkut/contracts';
import { DomainException, getLogContext } from '@blinkut/observability';
import { safeEqualString, signJwt, verifyJwt } from '@blinkut/security';
import type { TrafficControlService } from './traffic-control';

export const GATEWAY_CONFIG = Symbol('GATEWAY_CONFIG');
export const TRAFFIC_CONTROL = Symbol('TRAFFIC_CONTROL');

export interface GatewayConfig {
  jwtSecret: string;
  jwtExpiresInSec: number;
  internalServiceToken: string;
  evalModeEnabled: boolean;
  evalSetupSecret: string;
  catalogServiceUrl: string;
  inventoryServiceUrl: string;
  checkoutServiceUrl: string;
  paymentServiceUrl: string;
  reserveTimeoutMs?: number;
  catalogTimeoutMs?: number;
}

const EvalSetupBodySchema = z
  .object({
    store_id: z.string().min(1).max(64),
    product_id: z.string().min(1).max(64),
    stock: z.number().int().min(0).max(1_000_000),
    users: z.number().int().min(1).max(10_000),
  })
  .strict();

const ReserveBodySchema = z
  .object({
    store_id: z.string().min(1).max(64),
    product_id: z.string().min(1).max(64),
    qty: z.number().int().min(1),
  })
  .strict();

const CheckoutBodySchema = z.object({ reservation_id: z.string().uuid() }).strict();

const WaitingRoomBodySchema = z
  .object({
    store_id: z.string().min(1).max(64),
    product_id: z.string().min(1).max(64),
  })
  .strict();

const ReserveNearestBodySchema = z
  .object({
    product_id: z.string().min(1).max(64),
    lat: z.number().min(-90).max(90),
    lng: z.number().min(-180).max(180),
    qty: z.number().int().min(1),
    max_distance_km: z.number().positive().max(500).optional(),
  })
  .strict();

@Controller()
export class GatewayController {
  constructor(
    @Inject(GATEWAY_CONFIG) private readonly cfg: GatewayConfig,
    @Inject(TRAFFIC_CONTROL) private readonly traffic: TrafficControlService,
  ) {}

  private parseBody<T extends z.ZodTypeAny>(schema: T, body: unknown): z.infer<T> {
    const parsed = schema.safeParse(body);
    if (!parsed.success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: parsed.error.issues
          .map((i) => `${i.path.join('.') || 'body'}: ${i.message}`)
          .join('; '),
      });
    }
    return parsed.data;
  }

  private authenticate(authHeader: string | undefined): string {
    if (!authHeader || !authHeader.startsWith('Bearer ')) {
      throw new DomainException({
        status: HttpStatus.UNAUTHORIZED,
        code: ERROR_CODES.UNAUTHORIZED,
        message: 'Missing Bearer token.',
      });
    }
    const token = authHeader.slice('Bearer '.length).trim();
    try {
      return verifyJwt(token, this.cfg.jwtSecret).sub;
    } catch (err) {
      throw new DomainException({
        status: HttpStatus.UNAUTHORIZED,
        code: ERROR_CODES.UNAUTHORIZED,
        message: err instanceof Error ? err.message : 'Invalid Bearer token.',
      });
    }
  }

  @Post('/api/eval/setup')
  async evalSetup(
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.EVAL_SECRET) evalSecretHeader: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<{ users: Array<{ id: string; token: string }> }> {
    if (!this.cfg.evalModeEnabled) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Not Found',
      });
    }
    if (this.cfg.evalSetupSecret.length > 0) {
      if (!evalSecretHeader || !safeEqualString(evalSecretHeader, this.cfg.evalSetupSecret)) {
        throw new DomainException({
          status: HttpStatus.UNAUTHORIZED,
          code: ERROR_CODES.UNAUTHORIZED,
          message: 'Invalid evaluation setup secret.',
        });
      }
    }

    const body = this.parseBody(EvalSetupBodySchema, rawBody);
    const correlationId = getLogContext()?.correlation_id ?? 'eval-setup';

    const upstream = await fetch(`${this.cfg.inventoryServiceUrl}/internal/inventory/eval-reset`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        [HTTP_HEADERS.INTERNAL_SERVICE_TOKEN]: this.cfg.internalServiceToken,
        [HTTP_HEADERS.CORRELATION_ID]: correlationId,
      },
      body: JSON.stringify({
        store_id: body.store_id,
        product_id: body.product_id,
        stock: body.stock,
      }),
      signal: AbortSignal.timeout(10_000),
    });

    if (!upstream.ok) {
      throw new DomainException({
        status: HttpStatus.BAD_GATEWAY,
        code: ERROR_CODES.SERVICE_UNAVAILABLE,
        message: `Inventory eval reset failed with status ${upstream.status}.`,
      });
    }

    // Clear stale Redis catalog cache, admission leases, and waiting-room keys for this SKU
    await this.traffic.clearSkuState(body.store_id, body.product_id);

    const users = Array.from({ length: body.users }, (_, idx) => {
      const id = `eval-user-${idx + 1}`;
      const token = signJwt(
        { sub: id, role: 'eval_user' },
        this.cfg.jwtSecret,
        this.cfg.jwtExpiresInSec,
      );
      return { id, token };
    });

    res.status(HttpStatus.OK);
    return { users };
  }

  /**
   * Isolated CQRS Catalog read route — NEVER depends on Inventory Service or inventory admission pool.
   */
  @Get('/api/stores/:storeId/products')
  async getStoreProducts(
    @Param('storeId') storeId: string,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const correlationId = getLogContext()?.correlation_id ?? 'catalog-get';
    let upstream: globalThis.Response;
    try {
      upstream = await fetch(
        `${this.cfg.catalogServiceUrl}/api/stores/${encodeURIComponent(storeId)}/products`,
        {
          headers: { [HTTP_HEADERS.CORRELATION_ID]: correlationId },
          signal: AbortSignal.timeout(this.cfg.catalogTimeoutMs ?? 3_000),
        },
      );
    } catch {
      throw new DomainException({
        status: HttpStatus.SERVICE_UNAVAILABLE,
        code: ERROR_CODES.SERVICE_UNAVAILABLE,
        message: 'Catalog service temporarily unavailable.',
      });
    }
    res.status(upstream.status);
    return upstream.json();
  }

  @Post('/api/waiting-room/join')
  @HttpCode(HttpStatus.OK)
  async joinWaitingRoom(
    @Body() rawBody: unknown,
    @Headers('authorization') authHeader: string | undefined,
  ) {
    const userId = this.authenticate(authHeader);
    const body = this.parseBody(WaitingRoomBodySchema, rawBody);
    return this.traffic.joinWaitingRoom(body.store_id, body.product_id, userId);
  }

  @Get('/api/waiting-room/status')
  async getWaitingRoomStatus(
    @Query('store_id') storeId: string | undefined,
    @Query('product_id') productId: string | undefined,
    @Headers('authorization') authHeader: string | undefined,
  ) {
    const userId = this.authenticate(authHeader);
    if (!storeId || !productId) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'store_id and product_id query parameters are required.',
      });
    }
    return this.traffic.getWaitingRoomStatus(storeId, productId, userId);
  }

  @Post('/api/waiting-room/release')
  @HttpCode(HttpStatus.OK)
  async releaseWaitingRoom(
    @Body() rawBody: unknown,
    @Headers('authorization') authHeader: string | undefined,
  ) {
    const userId = this.authenticate(authHeader);
    const body = this.parseBody(WaitingRoomBodySchema, rawBody);
    return this.traffic.releaseWaitingRoomPermit(body.store_id, body.product_id, userId);
  }

  @Post('/api/cart/reserve')
  async reserve(
    @Body() rawBody: unknown,
    @Headers('authorization') authHeader: string | undefined,
    @Headers(HTTP_HEADERS.IDEMPOTENCY_KEY) idempotencyKey: string | undefined,
    @Headers('x-admission-token') admissionToken: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const userId = this.authenticate(authHeader);
    const body = this.parseBody(ReserveBodySchema, rawBody);

    // Layer 1: Rate limiting (with Redis-down local fallback)
    const rate = await this.traffic.checkRateLimit(`reserve:${userId}`);
    if (!rate.allowed) {
      throw new DomainException({
        status: HttpStatus.TOO_MANY_REQUESTS,
        code: ERROR_CODES.RATE_LIMITED,
        message: 'Rate limit exceeded. Please retry later.',
        retryAfterSeconds: rate.retryAfterSec,
      });
    }

    // Layer 2: Real FIFO waiting room (enforced in strict mode; bypassed only in eval_bypass_waiting_room)
    const wr = await this.traffic.enforceWaitingRoom(
      body.store_id,
      body.product_id,
      userId,
      admissionToken,
    );
    if (!wr.admitted) {
      throw new DomainException({
        status: HttpStatus.TOO_MANY_REQUESTS,
        code: ERROR_CODES.LOAD_SHED,
        message: 'Queued in flash-sale waiting room.',
        retryAfterSeconds: wr.status.retry_after_seconds,
        details: {
          waiting_room_status: wr.status.status,
          position: wr.status.position,
          queue_length: wr.status.queue_length,
        },
      });
    }

    // Layer 3: Per-SKU concurrency admission control lease (protects Inventory DB from storms)
    const lease = await this.traffic.acquireAdmissionLease(body.store_id, body.product_id);
    if (!lease.admitted) {
      throw new DomainException({
        status: HttpStatus.TOO_MANY_REQUESTS,
        code: ERROR_CODES.LOAD_SHED,
        message: 'High demand — temporarily shedding reservation load.',
        retryAfterSeconds: lease.retryAfterSec,
      });
    }

    const correlationId = getLogContext()?.correlation_id ?? 'reserve';
    const headers: Record<string, string> = {
      'content-type': 'application/json',
      [HTTP_HEADERS.USER_ID]: userId,
      [HTTP_HEADERS.CORRELATION_ID]: correlationId,
    };
    if (idempotencyKey) {
      headers[HTTP_HEADERS.IDEMPOTENCY_KEY] = idempotencyKey;
    }

    try {
      let upstream: globalThis.Response;
      try {
        upstream = await fetch(`${this.cfg.inventoryServiceUrl}/api/cart/reserve`, {
          method: 'POST',
          headers,
          body: JSON.stringify(body),
          signal: AbortSignal.timeout(this.cfg.reserveTimeoutMs ?? 5_000),
        });
      } catch {
        throw new DomainException({
          status: HttpStatus.SERVICE_UNAVAILABLE,
          code: ERROR_CODES.SERVICE_UNAVAILABLE,
          message: 'Inventory service temporarily unavailable.',
        });
      }

      const retryAfter = upstream.headers.get(HTTP_HEADERS.RETRY_AFTER);
      if (retryAfter) res.setHeader(HTTP_HEADERS.RETRY_AFTER, retryAfter);
      const replayed = upstream.headers.get(HTTP_HEADERS.IDEMPOTENCY_REPLAYED);
      if (replayed) res.setHeader(HTTP_HEADERS.IDEMPOTENCY_REPLAYED, replayed);

      res.status(upstream.status);
      return upstream.json();
    } finally {
      await this.traffic.releaseAdmissionLease(body.store_id, body.product_id, lease.mode);
    }
  }

  @Post('/api/checkout')
  async checkout(
    @Body() rawBody: unknown,
    @Headers('authorization') authHeader: string | undefined,
    @Headers(HTTP_HEADERS.IDEMPOTENCY_KEY) idempotencyKey: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const userId = this.authenticate(authHeader);
    if (!idempotencyKey || idempotencyKey.trim().length === 0) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.IDEMPOTENCY_KEY_MISSING,
        message: 'Idempotency-Key header is required.',
      });
    }
    const body = this.parseBody(CheckoutBodySchema, rawBody);
    const correlationId = getLogContext()?.correlation_id ?? 'checkout';

    let upstream: globalThis.Response;
    try {
      upstream = await fetch(`${this.cfg.checkoutServiceUrl}/api/checkout`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          [HTTP_HEADERS.USER_ID]: userId,
          [HTTP_HEADERS.IDEMPOTENCY_KEY]: idempotencyKey.trim(),
          [HTTP_HEADERS.CORRELATION_ID]: correlationId,
        },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(10_000),
      });
    } catch {
      throw new DomainException({
        status: HttpStatus.SERVICE_UNAVAILABLE,
        code: ERROR_CODES.SERVICE_UNAVAILABLE,
        message: 'Checkout service temporarily unavailable.',
      });
    }

    const replayed = upstream.headers.get(HTTP_HEADERS.IDEMPOTENCY_REPLAYED);
    if (replayed) res.setHeader(HTTP_HEADERS.IDEMPOTENCY_REPLAYED, replayed);
    res.status(upstream.status);
    return upstream.json();
  }

  @Get('/api/orders/:id')
  async getOrder(
    @Param('id') id: string,
    @Headers('authorization') authHeader: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const userId = this.authenticate(authHeader);
    const correlationId = getLogContext()?.correlation_id ?? 'order-get';

    let upstream: globalThis.Response;
    try {
      upstream = await fetch(
        `${this.cfg.checkoutServiceUrl}/api/orders/${encodeURIComponent(id)}`,
        {
          headers: {
            [HTTP_HEADERS.USER_ID]: userId,
            [HTTP_HEADERS.CORRELATION_ID]: correlationId,
          },
          signal: AbortSignal.timeout(5_000),
        },
      );
    } catch {
      throw new DomainException({
        status: HttpStatus.SERVICE_UNAVAILABLE,
        code: ERROR_CODES.SERVICE_UNAVAILABLE,
        message: 'Checkout service temporarily unavailable.',
      });
    }

    res.status(upstream.status);
    return upstream.json();
  }

  @Post('/api/payments/webhook')
  async forwardPaymentWebhook(
    @Req() req: RawBodyRequest<Request>,
    @Headers(HTTP_HEADERS.WEBHOOK_SIGNATURE) signature: string | undefined,
    @Headers('content-type') contentType: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const rawBody = req.rawBody;
    if (!rawBody || !Buffer.isBuffer(rawBody)) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'Raw request body unavailable.',
      });
    }
    const correlationId = getLogContext()?.correlation_id ?? 'webhook';

    const headers: Record<string, string> = {
      'content-type': contentType ?? 'application/json',
      [HTTP_HEADERS.CORRELATION_ID]: correlationId,
    };
    if (signature) {
      headers[HTTP_HEADERS.WEBHOOK_SIGNATURE] = signature;
    }

    let upstream: globalThis.Response;
    try {
      upstream = await fetch(`${this.cfg.paymentServiceUrl}/api/payments/webhook`, {
        method: 'POST',
        headers,
        body: rawBody,
        signal: AbortSignal.timeout(5_000),
      });
    } catch {
      throw new DomainException({
        status: HttpStatus.SERVICE_UNAVAILABLE,
        code: ERROR_CODES.SERVICE_UNAVAILABLE,
        message: 'Payment service temporarily unavailable.',
      });
    }

    res.status(upstream.status);
    return upstream.json();
  }

  // --- Bonus 1: Nearest-store fulfilment ---

  @Get('/api/inventory/nearest')
  async findNearestStores(
    @Query('product_id') productId: string | undefined,
    @Query('lat') lat: string | undefined,
    @Query('lng') lng: string | undefined,
    @Query('qty') qty: string | undefined,
    @Query('max_distance_km') maxDistanceKm: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const qs = new URLSearchParams();
    if (productId) qs.set('product_id', productId);
    if (lat) qs.set('lat', lat);
    if (lng) qs.set('lng', lng);
    if (qty) qs.set('qty', qty);
    if (maxDistanceKm) qs.set('max_distance_km', maxDistanceKm);

    const correlationId = getLogContext()?.correlation_id ?? 'nearest-lookup';
    const upstream = await fetch(
      `${this.cfg.inventoryServiceUrl}/api/inventory/nearest?${qs.toString()}`,
      {
        headers: { [HTTP_HEADERS.CORRELATION_ID]: correlationId },
        signal: AbortSignal.timeout(this.cfg.reserveTimeoutMs ?? 5_000),
      },
    );
    res.status(upstream.status);
    return upstream.json();
  }

  @Post('/api/cart/reserve/nearest')
  async reserveNearest(
    @Body() rawBody: unknown,
    @Headers('authorization') authHeader: string | undefined,
    @Headers(HTTP_HEADERS.IDEMPOTENCY_KEY) idempotencyKey: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const userId = this.authenticate(authHeader);
    const body = this.parseBody(ReserveNearestBodySchema, rawBody);

    const rate = await this.traffic.checkRateLimit(`reserve:${userId}`);
    if (!rate.allowed) {
      throw new DomainException({
        status: HttpStatus.TOO_MANY_REQUESTS,
        code: ERROR_CODES.RATE_LIMITED,
        message: 'Rate limit exceeded. Please retry later.',
        retryAfterSeconds: rate.retryAfterSec,
      });
    }

    const correlationId = getLogContext()?.correlation_id ?? 'reserve-nearest';
    const headers: Record<string, string> = {
      'content-type': 'application/json',
      [HTTP_HEADERS.USER_ID]: userId,
      [HTTP_HEADERS.CORRELATION_ID]: correlationId,
    };
    if (idempotencyKey) headers[HTTP_HEADERS.IDEMPOTENCY_KEY] = idempotencyKey;

    const upstream = await fetch(`${this.cfg.inventoryServiceUrl}/api/cart/reserve/nearest`, {
      method: 'POST',
      headers,
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(this.cfg.reserveTimeoutMs ?? 5_000),
    });
    res.status(upstream.status);
    return upstream.json();
  }

  // --- Bonus 2: Restock suggestions from sales velocity ---

  @Get('/api/inventory/restock-suggestions')
  async getRestockSuggestions(
    @Query('store_id') storeId: string | undefined,
    @Query('window_minutes') windowMinutes: string | undefined,
    @Query('lead_time_hours') leadTimeHours: string | undefined,
    @Query('target_cover_hours') targetCoverHours: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<unknown> {
    const qs = new URLSearchParams();
    if (storeId) qs.set('store_id', storeId);
    if (windowMinutes) qs.set('window_minutes', windowMinutes);
    if (leadTimeHours) qs.set('lead_time_hours', leadTimeHours);
    if (targetCoverHours) qs.set('target_cover_hours', targetCoverHours);

    const correlationId = getLogContext()?.correlation_id ?? 'restock-suggestions';
    const upstream = await fetch(
      `${this.cfg.inventoryServiceUrl}/api/inventory/restock-suggestions?${qs.toString()}`,
      {
        headers: { [HTTP_HEADERS.CORRELATION_ID]: correlationId },
        signal: AbortSignal.timeout(this.cfg.reserveTimeoutMs ?? 5_000),
      },
    );
    res.status(upstream.status);
    return upstream.json();
  }
}
