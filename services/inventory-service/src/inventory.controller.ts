import {
  Body,
  Controller,
  Get,
  Headers,
  HttpStatus,
  Inject,
  Param,
  Post,
  Put,
  Query,
  Res,
} from '@nestjs/common';
import type { Response } from 'express';
import { z } from 'zod';
import { ERROR_CODES, HTTP_HEADERS } from '@blinkut/contracts';
import { DomainException, getLogContext, updateLogContext } from '@blinkut/observability';
import { safeEqualString } from '@blinkut/security';
import type { InventoryRepository } from './inventory.repository';
import type { InventoryMetrics } from './inventory.metrics';
import type { InventoryBonusService } from './bonus-features';

export const INVENTORY_REPO = Symbol('INVENTORY_REPO');
export const INVENTORY_METRICS = Symbol('INVENTORY_METRICS');
export const INVENTORY_SETTINGS = Symbol('INVENTORY_SETTINGS');
export const INVENTORY_BONUS = Symbol('INVENTORY_BONUS');

export interface InventorySettings {
  internalServiceToken: string;
  reservationTtlSeconds: number;
  maxReservationQty: number;
}

const ReserveBodySchema = z
  .object({
    store_id: z.string().min(1).max(64),
    product_id: z.string().min(1).max(64),
    qty: z.number().int().min(1),
  })
  .strict();

const UpsertStockBodySchema = z
  .object({
    product_name: z.string().min(1).max(160).optional(),
    description: z.string().max(1000).optional(),
    price_paise: z.number().int().min(0).optional(),
    currency: z.string().length(3).optional(),
    total_qty: z.number().int().min(0),
    is_flash_sale: z.boolean().optional(),
    reason: z.string().max(120).optional(),
  })
  .strict();

const EvalResetBodySchema = z
  .object({
    store_id: z.string().min(1).max(64),
    product_id: z.string().min(1).max(64),
    stock: z.number().int().min(0).max(1_000_000),
  })
  .strict();

const ConfirmBodySchema = z.object({ order_id: z.string().uuid() }).strict();
const ReleaseBodySchema = z
  .object({ reason: z.string().min(1).max(160), order_id: z.string().uuid().optional() })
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

const StoreLocationBodySchema = z
  .object({
    store_name: z.string().min(1).max(160),
    latitude: z.number().min(-90).max(90),
    longitude: z.number().min(-180).max(180),
    is_active: z.boolean().optional(),
  })
  .strict();

const UuidParamSchema = z.string().uuid();

@Controller()
export class InventoryController {
  constructor(
    @Inject(INVENTORY_REPO) private readonly repo: InventoryRepository,
    @Inject(INVENTORY_METRICS) private readonly metrics: InventoryMetrics,
    @Inject(INVENTORY_SETTINGS) private readonly settings: InventorySettings,
    @Inject(INVENTORY_BONUS) private readonly bonus: InventoryBonusService,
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

  private getTrace() {
    const ctx = getLogContext();
    return {
      correlationId: ctx?.correlation_id ?? 'unknown',
      traceId: ctx?.trace_id ?? null,
    };
  }

  @Post('/api/cart/reserve')
  async reserve(
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.USER_ID) userIdHeader: string | undefined,
    @Headers(HTTP_HEADERS.IDEMPOTENCY_KEY) idempotencyKey: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ): Promise<{ reservation_id: string; expires_at: string }> {
    const body = this.parseBody(ReserveBodySchema, rawBody);
    if (body.qty > this.settings.maxReservationQty) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: `qty exceeds maximum allowed per reservation (${this.settings.maxReservationQty}).`,
      });
    }

    const userId = userIdHeader?.trim() || 'anonymous';
    const { correlationId, traceId } = this.getTrace();

    const outcome = await this.repo.reserve({
      storeId: body.store_id,
      productId: body.product_id,
      userId,
      qty: body.qty,
      ttlSeconds: this.settings.reservationTtlSeconds,
      idempotencyKey: idempotencyKey?.trim() || undefined,
      correlationId,
      traceId,
    });

    if (!outcome.ok) {
      if (outcome.reason === 'SOLD_OUT') {
        this.metrics.reservationsTotal.inc({ outcome: 'sold_out' });
        this.metrics.soldOutTotal.inc();
        throw new DomainException({
          status: HttpStatus.CONFLICT,
          code: ERROR_CODES.SOLD_OUT,
          message: 'Requested quantity is not available.',
        });
      }
      if (outcome.reason === 'IDEMPOTENCY_CONFLICT') {
        this.metrics.reservationsTotal.inc({ outcome: 'idempotency_conflict' });
        throw new DomainException({
          status: HttpStatus.CONFLICT,
          code: ERROR_CODES.IDEMPOTENCY_KEY_CONFLICT,
          message: 'Idempotency-Key was already used with a different reservation payload.',
        });
      }
      this.metrics.reservationsTotal.inc({ outcome: 'not_found' });
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Product not found for store.',
      });
    }

    updateLogContext({ reservation_id: outcome.reservationId, user_id: userId });
    this.metrics.reservationsTotal.inc({ outcome: outcome.replayed ? 'replayed' : 'created' });
    if (outcome.replayed) {
      res.setHeader(HTTP_HEADERS.IDEMPOTENCY_REPLAYED, 'true');
      res.status(HttpStatus.OK);
    } else {
      res.status(HttpStatus.CREATED);
    }
    return {
      reservation_id: outcome.reservationId,
      expires_at: outcome.expiresAt.toISOString(),
    };
  }

  @Get('/internal/inventory/invariants')
  async checkInvariants(@Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string) {
    this.assertInternalAuth(internalToken);
    const report = await this.repo.verifyInvariants();
    this.metrics.oversellCount.set(report.oversellCount);
    return report;
  }

  @Get('/internal/inventory/:storeId/:productId')
  async getStock(
    @Param('storeId') storeId: string,
    @Param('productId') productId: string,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const item = await this.repo.getStock(storeId, productId);
    if (!item) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Inventory item not found.',
      });
    }
    return item;
  }

  @Put('/internal/inventory/:storeId/:productId')
  async upsertStock(
    @Param('storeId') storeId: string,
    @Param('productId') productId: string,
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const body = this.parseBody(UpsertStockBodySchema, rawBody);
    const { correlationId, traceId } = this.getTrace();
    try {
      return await this.repo.upsertStock({
        storeId,
        productId,
        productName: body.product_name,
        description: body.description,
        pricePaise: body.price_paise,
        currency: body.currency,
        totalQty: body.total_qty,
        isFlashSale: body.is_flash_sale,
        reason: body.reason,
        correlationId,
        traceId,
      });
    } catch (err) {
      throw new DomainException({
        status: HttpStatus.CONFLICT,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: err instanceof Error ? err.message : 'Stock update rejected.',
      });
    }
  }

  @Post('/internal/inventory/eval-reset')
  async evalReset(
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const body = this.parseBody(EvalResetBodySchema, rawBody);
    const { correlationId, traceId } = this.getTrace();
    return this.repo.evalResetStock({
      storeId: body.store_id,
      productId: body.product_id,
      stock: body.stock,
      correlationId,
      traceId,
    });
  }

  @Get('/internal/reservations/:id')
  async getReservation(
    @Param('id') id: string,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    if (!UuidParamSchema.safeParse(id).success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'Invalid reservation ID format.',
      });
    }
    const { correlationId, traceId } = this.getTrace();
    const record = await this.repo.getReservationWithLazyExpiry(id, correlationId, traceId);
    if (!record) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: 'Reservation not found.',
      });
    }
    return record;
  }

  @Post('/internal/reservations/:id/confirm')
  async confirmReservation(
    @Param('id') id: string,
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    if (!UuidParamSchema.safeParse(id).success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'Invalid reservation ID format.',
      });
    }
    const body = this.parseBody(ConfirmBodySchema, rawBody);
    const { correlationId, traceId } = this.getTrace();
    const outcome = await this.repo.confirmReservation({
      reservationId: id,
      orderId: body.order_id,
      correlationId,
      traceId,
    });
    if (!outcome.ok) {
      if (outcome.reason === 'NOT_FOUND') {
        throw new DomainException({
          status: HttpStatus.NOT_FOUND,
          code: ERROR_CODES.NOT_FOUND,
          message: 'Reservation not found.',
        });
      }
      const code =
        outcome.reason === 'EXPIRED'
          ? ERROR_CODES.RESERVATION_EXPIRED
          : ERROR_CODES.RESERVATION_NOT_ACTIVE;
      if (outcome.reason === 'EXPIRED') this.metrics.expiredTotal.inc();
      throw new DomainException({
        status: HttpStatus.CONFLICT,
        code,
        message: `Reservation cannot be confirmed (${outcome.reason}).`,
      });
    }
    if (!outcome.alreadyConfirmed) this.metrics.confirmedTotal.inc();
    return {
      status: outcome.reservation.status,
      reservation_id: outcome.reservation.id,
      order_id: outcome.reservation.order_id,
      already_confirmed: outcome.alreadyConfirmed,
    };
  }

  @Post('/internal/reservations/:id/release')
  async releaseReservation(
    @Param('id') id: string,
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    if (!UuidParamSchema.safeParse(id).success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: 'Invalid reservation ID format.',
      });
    }
    const body = this.parseBody(ReleaseBodySchema, rawBody);
    const { correlationId, traceId } = this.getTrace();
    const outcome = await this.repo.releaseReservation({
      reservationId: id,
      reason: body.reason,
      orderId: body.order_id ?? null,
      correlationId,
      traceId,
    });
    if (!outcome.ok) {
      throw new DomainException({
        status: outcome.reason === 'NOT_FOUND' ? HttpStatus.NOT_FOUND : HttpStatus.CONFLICT,
        code:
          outcome.reason === 'NOT_FOUND'
            ? ERROR_CODES.NOT_FOUND
            : ERROR_CODES.RESERVATION_NOT_ACTIVE,
        message: `Reservation cannot be released (${outcome.reason}).`,
      });
    }
    if (!outcome.alreadyTerminal) this.metrics.releasedTotal.inc();
    return {
      status: outcome.reservation.status,
      reservation_id: outcome.reservation.id,
      already_terminal: outcome.alreadyTerminal,
    };
  }

  // --- Bonus 1: Nearest-store fulfilment ---

  @Put('/internal/stores/:storeId/location')
  async upsertStoreLocation(
    @Param('storeId') storeId: string,
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) internalToken?: string,
  ) {
    this.assertInternalAuth(internalToken);
    const body = this.parseBody(StoreLocationBodySchema, rawBody);
    return this.bonus.upsertStoreLocation({
      storeId,
      storeName: body.store_name,
      latitude: body.latitude,
      longitude: body.longitude,
      isActive: body.is_active,
    });
  }

  @Get('/api/inventory/nearest')
  async findNearestStores(
    @Query('product_id') productId: string | undefined,
    @Query('lat') latRaw: string | undefined,
    @Query('lng') lngRaw: string | undefined,
    @Query('qty') qtyRaw: string | undefined,
    @Query('max_distance_km') maxDistRaw: string | undefined,
  ) {
    const parsed = z
      .object({
        product_id: z.string().min(1).max(64),
        lat: z.coerce.number().min(-90).max(90),
        lng: z.coerce.number().min(-180).max(180),
        qty: z.coerce.number().int().min(1).max(this.settings.maxReservationQty).default(1),
        max_distance_km: z.coerce.number().positive().max(500).default(50),
      })
      .safeParse({
        product_id: productId,
        lat: latRaw,
        lng: lngRaw,
        qty: qtyRaw,
        max_distance_km: maxDistRaw,
      });

    if (!parsed.success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: parsed.error.issues.map((i) => `${i.path.join('.')}: ${i.message}`).join('; '),
      });
    }

    const stores = await this.bonus.findNearestStoresWithStock({
      productId: parsed.data.product_id,
      latitude: parsed.data.lat,
      longitude: parsed.data.lng,
      qty: parsed.data.qty,
      maxDistanceKm: parsed.data.max_distance_km,
    });
    return { product_id: parsed.data.product_id, qty: parsed.data.qty, stores };
  }

  @Post('/api/cart/reserve/nearest')
  async reserveNearest(
    @Body() rawBody: unknown,
    @Headers(HTTP_HEADERS.USER_ID) userIdHeader: string | undefined,
    @Headers(HTTP_HEADERS.IDEMPOTENCY_KEY) idempotencyKey: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ) {
    const body = this.parseBody(ReserveNearestBodySchema, rawBody);
    if (body.qty > this.settings.maxReservationQty) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: `qty exceeds maximum allowed per reservation (${this.settings.maxReservationQty}).`,
      });
    }
    const userId = userIdHeader?.trim() || 'anonymous';
    const { correlationId, traceId } = this.getTrace();

    const outcome = await this.bonus.reserveFromNearestStore({
      productId: body.product_id,
      latitude: body.lat,
      longitude: body.lng,
      qty: body.qty,
      userId,
      ttlSeconds: this.settings.reservationTtlSeconds,
      idempotencyKey: idempotencyKey?.trim() || undefined,
      maxDistanceKm: body.max_distance_km,
      correlationId,
      traceId,
    });

    if (!outcome.ok) {
      if (outcome.reason === 'IDEMPOTENCY_CONFLICT') {
        throw new DomainException({
          status: HttpStatus.CONFLICT,
          code: ERROR_CODES.IDEMPOTENCY_KEY_CONFLICT,
          message: 'Idempotency-Key was already used with a different reservation payload.',
        });
      }
      this.metrics.soldOutTotal.inc();
      throw new DomainException({
        status: HttpStatus.CONFLICT,
        code: ERROR_CODES.SOLD_OUT,
        message: 'No nearby store has sufficient stock available.',
        details: { attempted_stores: outcome.attemptedStores },
      });
    }

    updateLogContext({ reservation_id: outcome.reservationId, user_id: userId });
    this.metrics.reservationsTotal.inc({ outcome: outcome.replayed ? 'replayed' : 'created' });
    if (outcome.replayed) {
      res.setHeader(HTTP_HEADERS.IDEMPOTENCY_REPLAYED, 'true');
      res.status(HttpStatus.OK);
    } else {
      res.status(HttpStatus.CREATED);
    }
    return {
      reservation_id: outcome.reservationId,
      store_id: outcome.storeId,
      store_name: outcome.storeName,
      distance_km: outcome.distanceKm,
      attempted_stores: outcome.attemptedStores,
      expires_at: outcome.expiresAt.toISOString(),
    };
  }

  // --- Bonus 2: Restock suggestions from sales velocity ---

  @Get('/api/inventory/restock-suggestions')
  async getRestockSuggestions(
    @Query('store_id') storeId?: string,
    @Query('window_minutes') windowRaw?: string,
    @Query('lead_time_hours') leadRaw?: string,
    @Query('target_cover_hours') coverRaw?: string,
  ) {
    const parsed = z
      .object({
        store_id: z.string().min(1).max(64).optional(),
        window_minutes: z.coerce.number().int().min(1).max(10080).default(60),
        lead_time_hours: z.coerce.number().positive().max(168).default(2),
        target_cover_hours: z.coerce.number().positive().max(336).default(6),
      })
      .safeParse({
        store_id: storeId || undefined,
        window_minutes: windowRaw,
        lead_time_hours: leadRaw,
        target_cover_hours: coverRaw,
      });

    if (!parsed.success) {
      throw new DomainException({
        status: HttpStatus.BAD_REQUEST,
        code: ERROR_CODES.VALIDATION_ERROR,
        message: parsed.error.issues.map((i) => `${i.path.join('.')}: ${i.message}`).join('; '),
      });
    }

    const suggestions = await this.bonus.getRestockSuggestions({
      storeId: parsed.data.store_id,
      windowMinutes: parsed.data.window_minutes,
      leadTimeHours: parsed.data.lead_time_hours,
      targetCoverHours: parsed.data.target_cover_hours,
    });
    return {
      generated_at: new Date().toISOString(),
      window_minutes: parsed.data.window_minutes,
      lead_time_hours: parsed.data.lead_time_hours,
      target_cover_hours: parsed.data.target_cover_hours,
      suggestions,
    };
  }
}
