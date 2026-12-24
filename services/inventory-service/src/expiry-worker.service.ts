import type { OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import type { Logger } from '@blinkut/observability';
import type { InventoryRepository } from './inventory.repository';
import type { InventoryMetrics } from './inventory.metrics';

export class ExpiryWorkerService implements OnModuleInit, OnModuleDestroy {
  private timer: NodeJS.Timeout | undefined;
  private running = false;

  constructor(
    private readonly repo: InventoryRepository,
    private readonly metrics: InventoryMetrics,
    private readonly logger: Logger,
    private readonly intervalMs: number,
  ) {}

  onModuleInit(): void {
    this.timer = setInterval(() => {
      void this.tick();
    }, this.intervalMs);
    this.timer.unref?.();
  }

  onModuleDestroy(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = undefined;
    }
  }

  async tick(): Promise<number> {
    if (this.running) return 0;
    this.running = true;
    try {
      const expired = await this.repo.expireBatch(100);
      if (expired > 0) {
        this.metrics.expiredTotal.inc(expired);
        this.logger.info({ expired_count: expired }, 'reservations_expired');
      }
      return expired;
    } catch (err) {
      this.logger.error({ err }, 'expiry_worker_failed');
      return 0;
    } finally {
      this.running = false;
    }
  }
}
