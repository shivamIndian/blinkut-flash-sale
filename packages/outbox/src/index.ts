import { randomUUID } from 'node:crypto';
import type { EventEnvelope } from '@blinkut/contracts';
import type { Pool, PoolClient } from 'pg';

export interface OutboxInsertInput<TPayload = Record<string, unknown>> {
  eventId?: string;
  topic: string;
  partitionKey: string;
  aggregateType: EventEnvelope['aggregate_type'];
  aggregateId: string;
  aggregateVersion: number | string;
  eventType: string;
  eventVersion?: number;
  producer: string;
  correlationId: string;
  traceId?: string | null;
  payload: TPayload;
}

export async function insertOutboxEvent<TPayload = Record<string, unknown>>(
  client: PoolClient,
  input: OutboxInsertInput<TPayload>,
): Promise<string> {
  const eventId = input.eventId ?? randomUUID();
  await client.query(
    `INSERT INTO outbox_events (
       event_id, topic, partition_key, aggregate_type, aggregate_id,
       aggregate_version, event_type, event_version, producer,
       correlation_id, trace_id, payload
     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)`,
    [
      eventId,
      input.topic,
      input.partitionKey,
      input.aggregateType,
      input.aggregateId,
      String(input.aggregateVersion),
      input.eventType,
      input.eventVersion ?? 1,
      input.producer,
      input.correlationId,
      input.traceId ?? null,
      JSON.stringify(input.payload),
    ],
  );
  return eventId;
}

export interface InboxEventMeta {
  eventId: string;
  consumerGroup: string;
  topic: string;
  partitionId: number;
  offset: string | number;
}

/**
 * Claims an event inside the consumer's PostgreSQL transaction.
 * Returns true if this is the first time processing eventId; false if duplicate.
 */
export async function claimProcessedEvent(
  client: PoolClient,
  meta: InboxEventMeta,
): Promise<boolean> {
  const res = await client.query<{ event_id: string }>(
    `INSERT INTO processed_events (event_id, consumer_group, topic, partition_id, msg_offset)
     VALUES ($1, $2, $3, $4, $5)
     ON CONFLICT (event_id) DO NOTHING
     RETURNING event_id`,
    [meta.eventId, meta.consumerGroup, meta.topic, meta.partitionId, String(meta.offset)],
  );
  return res.rowCount === 1;
}

export interface OutboxRow {
  seq: string;
  event_id: string;
  topic: string;
  partition_key: string;
  aggregate_type: EventEnvelope['aggregate_type'];
  aggregate_id: string;
  aggregate_version: string;
  event_type: string;
  event_version: number;
  producer: string;
  correlation_id: string;
  trace_id: string | null;
  payload: Record<string, unknown>;
  occurred_at: Date;
  next_attempt_at: Date;
  attempts: number;
}

export type OutboxPublishFn = (row: OutboxRow, envelope: EventEnvelope) => Promise<void>;

/**
 * Strictly ordered per-aggregate head-of-line outbox publisher.
 * Concurrent publisher instances serialize per aggregate_id using pg_try_advisory_xact_lock,
 * so aggregate_version N+1 is never published before version N.
 */
export async function publishNextOutboxBatch(
  pool: Pool,
  publishFn: OutboxPublishFn,
  limit = 50,
): Promise<{ published: number; failed: number }> {
  const candidates = await pool.query<{ aggregate_id: string }>(
    `SELECT DISTINCT ON (aggregate_id) aggregate_id
       FROM outbox_events
      WHERE published_at IS NULL
        AND next_attempt_at <= now()
      ORDER BY aggregate_id, seq ASC
      LIMIT $1`,
    [limit],
  );

  let published = 0;
  let failed = 0;

  for (const { aggregate_id: aggregateId } of candidates.rows) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const lockRes = await client.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_xact_lock(hashtext($1)) AS locked',
        [`outbox:${aggregateId}`],
      );
      if (!lockRes.rows[0]?.locked) {
        await client.query('ROLLBACK');
        continue;
      }

      // Fetch the absolute oldest unpublished row for this aggregate (respecting backoff)
      const headRes = await client.query<OutboxRow>(
        `SELECT seq, event_id, topic, partition_key, aggregate_type, aggregate_id,
                aggregate_version, event_type, event_version, producer,
                correlation_id, trace_id, payload, occurred_at, next_attempt_at, attempts
           FROM outbox_events
          WHERE aggregate_id = $1
            AND published_at IS NULL
          ORDER BY seq ASC
          LIMIT 1`,
        [aggregateId],
      );
      const row = headRes.rows[0];
      if (!row || row.next_attempt_at.getTime() > Date.now()) {
        await client.query('ROLLBACK');
        continue;
      }

      const envelope: EventEnvelope = {
        event_id: row.event_id,
        event_type: row.event_type,
        event_version: row.event_version,
        aggregate_type: row.aggregate_type,
        aggregate_id: row.aggregate_id,
        aggregate_version: Number(row.aggregate_version),
        occurred_at: row.occurred_at.toISOString(),
        correlation_id: row.correlation_id,
        trace_id: row.trace_id,
        producer: row.producer,
        payload: row.payload,
      };

      try {
        await publishFn(row, envelope);
        await client.query(
          'UPDATE outbox_events SET published_at = now(), last_error = NULL WHERE seq = $1',
          [row.seq],
        );
        await client.query('COMMIT');
        published++;
      } catch (err) {
        const nextAttempts = row.attempts + 1;
        const backoffSec = Math.min(30, Math.pow(2, Math.min(nextAttempts, 5)));
        const message = err instanceof Error ? err.message : String(err);
        await client.query(
          `UPDATE outbox_events
              SET attempts = $2,
                  last_error = $3,
                  next_attempt_at = now() + ($4 || ' seconds')::interval
            WHERE seq = $1`,
          [row.seq, nextAttempts, message.slice(0, 1000), backoffSec],
        );
        await client.query('COMMIT');
        failed++;
      }
    } catch {
      await client.query('ROLLBACK').catch(() => undefined);
      failed++;
    } finally {
      client.release();
    }
  }

  return { published, failed };
}

export async function getOutboxLagStats(
  pool: Pool,
): Promise<{ pendingCount: number; oldestAgeSeconds: number }> {
  const res = await pool.query<{ pending_count: string; oldest_age_sec: string | null }>(
    `SELECT COUNT(*)::text AS pending_count,
            EXTRACT(EPOCH FROM (now() - MIN(occurred_at)))::text AS oldest_age_sec
       FROM outbox_events
      WHERE published_at IS NULL`,
  );
  return {
    pendingCount: Number(res.rows[0]?.pending_count ?? '0'),
    oldestAgeSeconds: Math.max(0, Number(res.rows[0]?.oldest_age_sec ?? '0')),
  };
}
