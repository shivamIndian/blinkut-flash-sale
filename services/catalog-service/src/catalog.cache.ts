import { Counter, type Registry } from '@blinkut/observability';
import type { CatalogProductDto } from './catalog.repository';

export interface CacheClient {
  get(key: string): Promise<string | null>;
  set(key: string, value: string, mode: 'EX', ttlSec: number): Promise<unknown>;
  del(key: string): Promise<unknown>;
}

export class CatalogCacheMetrics {
  public readonly hitsTotal: Counter;
  public readonly missesTotal: Counter;
  public readonly errorsTotal: Counter;
  public readonly invalidationsTotal: Counter;
  public readonly gapTotal: Counter;

  constructor(registry: Registry) {
    this.hitsTotal = new Counter({
      name: 'catalog_cache_hits_total',
      help: 'Total Redis catalog cache hits',
      registers: [registry],
    });
    this.missesTotal = new Counter({
      name: 'catalog_cache_misses_total',
      help: 'Total Redis catalog cache misses',
      registers: [registry],
    });
    this.errorsTotal = new Counter({
      name: 'catalog_cache_errors_total',
      help: 'Total Redis catalog cache errors (fell back to catalog_db)',
      registers: [registry],
    });
    this.invalidationsTotal = new Counter({
      name: 'catalog_cache_invalidations_total',
      help: 'Total event-driven catalog cache invalidations',
      registers: [registry],
    });
    this.gapTotal = new Counter({
      name: 'catalog_projection_gap_total',
      help: 'Total detected sequence gaps in inventory.events projection',
      registers: [registry],
    });
  }
}

export interface CachedStorePayload {
  products: CatalogProductDto[];
  maxStaleMs: number;
}

/**
 * Redis cache-aside with jittered TTL, in-process singleflight coalescing,
 * event-driven invalidation, and graceful fallback to catalog_db if Redis fails.
 */
export class CatalogCache {
  private readonly inFlight = new Map<string, Promise<CachedStorePayload | null>>();

  constructor(
    private readonly redis: CacheClient | null,
    private readonly ttlSec: number,
    private readonly metrics: CatalogCacheMetrics,
  ) {}

  private key(storeId: string): string {
    return `catalog:store:${storeId}:products`;
  }

  private jitteredTtl(): number {
    const jitter = Math.floor(Math.random() * 6);
    return Math.max(1, this.ttlSec + jitter);
  }

  async getOrLoad(
    storeId: string,
    loader: () => Promise<CachedStorePayload | null>,
  ): Promise<{ data: CachedStorePayload | null; servedFrom: 'redis' | 'catalog_db' }> {
    const cacheKey = this.key(storeId);
    if (this.redis) {
      try {
        const hit = await this.redis.get(cacheKey);
        if (hit) {
          this.metrics.hitsTotal.inc();
          return { data: JSON.parse(hit) as CachedStorePayload, servedFrom: 'redis' };
        }
        this.metrics.missesTotal.inc();
      } catch {
        this.metrics.errorsTotal.inc();
      }
    }

    // Singleflight coalescing prevents cache stampedes on cold-cache hot SKUs
    let pending = this.inFlight.get(cacheKey);
    if (!pending) {
      pending = (async () => {
        const loaded = await loader();
        if (loaded && this.redis) {
          try {
            await this.redis.set(cacheKey, JSON.stringify(loaded), 'EX', this.jitteredTtl());
          } catch {
            this.metrics.errorsTotal.inc();
          }
        }
        return loaded;
      })().finally(() => {
        this.inFlight.delete(cacheKey);
      });
      this.inFlight.set(cacheKey, pending);
    }

    const data = await pending;
    return { data, servedFrom: 'catalog_db' };
  }

  async invalidateStore(storeId: string): Promise<void> {
    if (!this.redis) return;
    try {
      await this.redis.del(this.key(storeId));
      this.metrics.invalidationsTotal.inc();
    } catch {
      this.metrics.errorsTotal.inc();
    }
  }
}
