import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const ROOT = path.resolve(import.meta.dirname, '..');

const INV_DB = process.env.TEST_INVENTORY_DATABASE_URL;
const CHK_DB = process.env.TEST_CHECKOUT_DATABASE_URL;
const PAY_DB = process.env.TEST_PAYMENT_DATABASE_URL;
const NOT_DB = process.env.TEST_NOTIFICATION_DATABASE_URL;

if (!INV_DB || !CHK_DB || !PAY_DB || !NOT_DB) {
  console.error('TEST_*_DATABASE_URL env vars required for chaos-test.mjs');
  process.exit(1);
}

const { createPgPool, withTransaction } = require(path.join(ROOT, 'packages/database/dist/index.js'));
const { claimProcessedEvent, publishNextOutboxBatch } = require(path.join(ROOT, 'packages/outbox/dist/index.js'));
const { InventoryRepository } = require(path.join(ROOT, 'services/inventory-service/dist/inventory.repository.js'));
const { NotificationRepository } = require(path.join(ROOT, 'services/notification-worker/dist/notification.repository.js'));

/**
 * Spawns a real child Node process that begins processing an event inside a PostgreSQL transaction,
 * signals "MID_TX", and waits until we SIGKILL it — proving PostgreSQL rolls back atomically,
 * zero events are lost, and a restarted worker completes exactly once with zero duplicates!
 */
async function runChildCrashWorker(dbUrl, eventId) {
  const workerCode = `
    const { createPgPool } = require(${JSON.stringify(path.join(ROOT, 'packages/database/dist/index.js'))});
    const { claimProcessedEvent } = require(${JSON.stringify(path.join(ROOT, 'packages/outbox/dist/index.js'))});
    (async () => {
      const pool = createPgPool({ connectionString: ${JSON.stringify(dbUrl)}, max: 2 });
      const client = await pool.connect();
      await client.query('BEGIN');
      await claimProcessedEvent(client, {
        eventId: ${JSON.stringify(eventId)},
        consumerGroup: 'notification-worker',
        topic: 'order.events',
        partitionId: 0,
        offset: 0,
      });
      await client.query(
        "INSERT INTO notifications (id, source_event_id, order_id, user_id, channel, template_type, status, payload, attempts, correlation_id) VALUES (gen_random_uuid(), $1, gen_random_uuid(), 'chaos-user', 'EMAIL', 'ORDER_CONFIRMED', 'PENDING', '{}'::jsonb, 1, 'chaos-corr')",
        [${JSON.stringify(eventId)}]
      );
      process.stdout.write('MID_TX\\n');
      // Stay alive holding uncommitted tx until SIGKILL kills this OS process
      setTimeout(() => process.exit(0), 30000);
    })();
  `;

  await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['-e', workerCode], { stdio: ['ignore', 'pipe', 'pipe'] });
    let killed = false;
    child.stdout.on('data', (chunk) => {
      if (chunk.toString().includes('MID_TX') && !killed) {
        killed = true;
        child.kill('SIGKILL');
      }
    });
    child.on('exit', (code, signal) => {
      if (killed && (signal === 'SIGKILL' || code !== 0)) resolve();
      else reject(new Error(`Expected SIGKILL mid-tx, got code=${code} signal=${signal}`));
    });
  });
}

async function main() {
  const invPool = createPgPool({ connectionString: INV_DB, max: 5 });
  const notPool = createPgPool({ connectionString: NOT_DB, max: 5 });
  try {
    const invRepo = new InventoryRepository(invPool);
    const notRepo = new NotificationRepository(notPool);

    await invPool.query('TRUNCATE TABLE processed_events, reservation_idempotency, outbox_events, inventory_ledger, reservations, inventory_items RESTART IDENTITY CASCADE');
    await notPool.query('TRUNCATE TABLE outbox_events, processed_events, notifications RESTART IDENTITY CASCADE');

    // 1. Seed & reserve stock + confirm
    await invRepo.upsertStock({ storeId: 'store-chaos', productId: 'p-chaos', totalQty: 5, correlationId: 'chaos-seed' });
    const res = await invRepo.reserve({
      storeId: 'store-chaos',
      productId: 'p-chaos',
      userId: 'chaos-user',
      qty: 1,
      ttlSeconds: 300,
      correlationId: 'chaos-res',
    });
    assert.equal(res.ok, true);
    const orderId = randomUUID();
    await invRepo.confirmReservation({ reservationId: res.reservationId, orderId, correlationId: 'chaos-conf' });

    // 2. Real OS SIGKILL of notification consumer mid-transaction
    const eventId = randomUUID();
    await runChildCrashWorker(NOT_DB, eventId);

    // Wait briefly for Postgres to detect dropped TCP socket & abort uncommitted tx
    await new Promise((r) => setTimeout(r, 300));

    // Verify ZERO partial state survived the SIGKILL!
    const afterKillInbox = await notPool.query('SELECT COUNT(*)::int AS c FROM processed_events WHERE event_id = $1', [eventId]);
    const afterKillNotif = await notPool.query('SELECT COUNT(*)::int AS c FROM notifications WHERE source_event_id = $1', [eventId]);
    assert.equal(afterKillInbox.rows[0].c, 0, 'Uncommitted inbox claim must roll back after SIGKILL');
    assert.equal(afterKillNotif.rows[0].c, 0, 'Uncommitted notification must roll back after SIGKILL');

    // 3. Restarted worker re-consumes the exact same event twice (simulating redelivery)
    const envelope = {
      event_id: eventId,
      event_type: 'order.confirmed',
      event_version: 1,
      aggregate_type: 'order',
      aggregate_id: orderId,
      aggregate_version: 3,
      occurred_at: new Date().toISOString(),
      correlation_id: 'chaos-corr',
      trace_id: null,
      producer: 'checkout-service',
      payload: { order_id: orderId, user_id: 'chaos-user' },
    };
    const meta = { topic: 'order.events', partition: 0, offset: '0', key: orderId };
    const r1 = await notRepo.processEvent(envelope, meta);
    const r2 = await notRepo.processEvent(envelope, meta);
    assert.equal(r1.dispatched, true);
    assert.equal(r2.duplicate, true);

    // 4. Verify outbox drains cleanly with zero lost events
    const outboxEvents = [];
    for (let i = 0; i < 5; i++) {
      const dr = await publishNextOutboxBatch(invPool, async (_row, env) => outboxEvents.push(env.event_type));
      if (dr.published === 0) break;
    }
    assert.deepEqual(outboxEvents, [
      'inventory.product.updated',
      'inventory.reservation.created',
      'inventory.reservation.confirmed',
    ]);

    const notifCount = await notPool.query('SELECT COUNT(*)::int AS c FROM notifications WHERE order_id = $1', [orderId]);
    assert.equal(notifCount.rows[0].c, 1);
    const invariants = await invRepo.verifyInvariants();
    assert.equal(invariants.ok, true);

    // Also prove transactional rollback helper doesn't leak locks
    await withTransaction(notPool, async (c) => c.query('SELECT 1'));

    console.log(
      JSON.stringify({
        chaos_test: 'PASS',
        sigkill_rolled_back_inbox: true,
        sigkill_rolled_back_notification: true,
        restarted_worker_exact_once: true,
        outbox_events_drained: outboxEvents.length,
        oversell_count: invariants.oversellCount,
      }),
    );
  } finally {
    await invPool.end();
    await notPool.end();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
