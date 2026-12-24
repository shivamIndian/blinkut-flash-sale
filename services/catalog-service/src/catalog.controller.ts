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
} from '@nestjs/common';
import { ERROR_CODES, HTTP_HEADERS, type EventEnvelope } from '@blinkut/contracts';
import { DomainException } from '@blinkut/observability';
import { safeEqualString } from '@blinkut/security';
import { SequenceGapError } from '@blinkut/messaging';
import type { CatalogRepository } from './catalog.repository';
import type { CatalogCache, CatalogCacheMetrics } from './catalog.cache';

export const CATALOG_REPO = Symbol('CATALOG_REPO');
export const CATALOG_CACHE = Symbol('CATALOG_CACHE');
export const CATALOG_METRICS = Symbol('CATALOG_METRICS');
export const CATALOG_INTERNAL_TOKEN = Symbol('CATALOG_INTERNAL_TOKEN');

@Controller()
export class CatalogController {
  constructor(
    @Inject(CATALOG_REPO) private readonly repo: CatalogRepository,
    @Inject(CATALOG_CACHE) private readonly cache: CatalogCache,
    @Inject(CATALOG_METRICS) private readonly metrics: CatalogCacheMetrics,
    @Inject(CATALOG_INTERNAL_TOKEN) private readonly internalToken: string,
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

  /**
   * Served strictly from Redis cache / catalog_db. Zero runtime dependency on Inventory Service or Redpanda.
   */
  @Get('/api/stores/:storeId/products')
  async getStoreProducts(@Param('storeId') storeId: string) {
    const { data, servedFrom } = await this.cache.getOrLoad(storeId, () =>
      this.repo.getStoreProducts(storeId),
    );
    if (!data) {
      throw new DomainException({
        status: HttpStatus.NOT_FOUND,
        code: ERROR_CODES.NOT_FOUND,
        message: `Store ${storeId} not found in catalog read model.`,
      });
    }
    return {
      store_id: storeId,
      products: data.products,
      served_from: servedFrom,
      read_model_stale_ms: data.maxStaleMs,
    };
  }

  @Post('/internal/events/inventory')
  @HttpCode(HttpStatus.OK)
  async applyInventoryEvent(
    @Body() envelope: EventEnvelope,
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) token?: string,
  ) {
    this.assertInternalAuth(token);
    try {
      const result = await this.repo.applyInventoryEvent(envelope, {
        topic: 'inventory.events',
        partition: 0,
        offset: '0',
        key: envelope.aggregate_id,
      });
      if (result.applied && result.storeId) {
        await this.cache.invalidateStore(result.storeId);
      }
      return result;
    } catch (err) {
      if (err instanceof SequenceGapError) {
        this.metrics.gapTotal.inc();
        throw new DomainException({
          status: HttpStatus.CONFLICT,
          code: 'SEQUENCE_GAP',
          message: err.message,
        });
      }
      throw err;
    }
  }

  @Post('/internal/catalog/rebuild')
  @HttpCode(HttpStatus.OK)
  async rebuild(
    @Body() body: { events: EventEnvelope[] },
    @Headers(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN) token?: string,
  ) {
    this.assertInternalAuth(token);
    const result = await this.repo.rebuildFromEvents(body.events ?? []);
    for (const storeId of result.stores) {
      await this.cache.invalidateStore(storeId);
    }
    return result;
  }
}
