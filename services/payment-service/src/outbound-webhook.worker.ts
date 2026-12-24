import type { OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { HTTP_HEADERS } from '@blinkut/contracts';
import type { Logger } from '@blinkut/observability';
import { signWebhookPayload } from '@blinkut/security';
import type { PaymentRepository } from './payment.repository';

export class OutboundWebhookWorker implements OnModuleInit, OnModuleDestroy {
  private timer: NodeJS.Timeout | undefined;
  private running = false;

  constructor(
    private readonly repo: PaymentRepository,
    private readonly logger: Logger,
    private readonly callbackUrl: string,
    private readonly webhookSecret: string,
    private readonly intervalMs = 150,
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
    let delivered = 0;
    try {
      const jobs = await this.repo.claimDueOutboundWebhooks(20);
      for (const job of jobs) {
        const rawBody = Buffer.from(JSON.stringify(job.payload), 'utf8');
        const signature = signWebhookPayload(rawBody, this.webhookSecret);
        try {
          const res = await fetch(this.callbackUrl, {
            method: 'POST',
            headers: {
              'content-type': 'application/json',
              [HTTP_HEADERS.WEBHOOK_SIGNATURE]: signature,
            },
            body: rawBody,
            signal: AbortSignal.timeout(5_000),
          });
          if (res.ok) {
            await this.repo.markOutboundWebhookSent(job.id, res.status);
            delivered++;
          } else {
            await this.repo.markOutboundWebhookFailed(
              job.id,
              job.attempts,
              job.max_attempts,
              res.status,
              `Webhook HTTP ${res.status}`,
            );
          }
        } catch (err) {
          await this.repo.markOutboundWebhookFailed(
            job.id,
            job.attempts,
            job.max_attempts,
            null,
            err instanceof Error ? err.message : String(err),
          );
          this.logger.warn({ err, job_id: job.id }, 'outbound_webhook_delivery_failed');
        }
      }
    } finally {
      this.running = false;
    }
    return delivered;
  }
}
