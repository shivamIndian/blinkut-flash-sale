import { createRequire } from 'node:module';
import path from 'node:path';
import fs from 'node:fs';

const require = createRequire(import.meta.url);
const ROOT = path.resolve(import.meta.dirname, '..');
const msgPath = path.join(ROOT, 'packages/messaging/dist/index.js');

if (!fs.existsSync(msgPath)) {
  console.error('Missing packages/messaging/dist/index.js. Run "pnpm build" first.');
  process.exit(1);
}

const { createKafkaClient, createIdempotentProducer } = require(msgPath);

const args = Object.fromEntries(
  process.argv.slice(2).map((a) => {
    const [k, v = 'true'] = a.replace(/^--/, '').split('=');
    return [k, v];
  }),
);

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:19092').split(',').map((b) => b.trim());
const mode = args.mode;

async function main() {
  if (mode === 'catalog-rebuild') {
    const catalogDbUrl = process.env.CATALOG_DATABASE_URL;
    if (!catalogDbUrl) throw new Error('CATALOG_DATABASE_URL is required for catalog-rebuild');

    const { createPgPool } = require(path.join(ROOT, 'packages/database/dist/index.js'));
    const pool = createPgPool({ connectionString: catalogDbUrl, max: 2 });
    try {
      await pool.query(
        'TRUNCATE TABLE projection_checkpoints, processed_events, catalog_products, catalog_stores',
      );
    } finally {
      await pool.end();
    }

    const kafka = createKafkaClient('blinkut-replay-cli', brokers);
    const admin = kafka.admin();
    await admin.connect();
    try {
      const topicOffsets = await admin.fetchTopicOffsets('inventory.events');
      await admin.setOffsets({
        groupId: 'catalog-projector',
        topic: 'inventory.events',
        partitions: topicOffsets.map((p) => ({
          partition: p.partition,
          offset: p.low,
        })),
      });
      console.log(
        JSON.stringify({
          mode,
          status: 'offsets_reset_and_projection_cleared',
          partitions: topicOffsets.map((p) => ({ partition: p.partition, reset_to: p.low })),
        }),
      );
    } finally {
      await admin.disconnect();
    }
    return;
  }

  if (mode === 'dlq-replay') {
    const dlqTopic = args.topic;
    if (!dlqTopic || !dlqTopic.endsWith('.dlq')) {
      throw new Error('Provide --topic=<source.topic.dlq> for dlq-replay');
    }
    const maxMessages = Number(args.limit ?? 100);
    const kafka = createKafkaClient('blinkut-dlq-replay-cli', brokers);
    const producer = await createIdempotentProducer(kafka);
    const consumer = kafka.consumer({ groupId: `dlq-replay-${Date.now()}` });
    await consumer.connect();
    await consumer.subscribe({ topic: dlqTopic, fromBeginning: true });

    let replayed = 0;
    await new Promise((resolve) => {
      const idleTimer = setTimeout(() => resolve(), 3000);
      consumer.run({
        autoCommit: false,
        eachMessage: async ({ message }) => {
          if (replayed >= maxMessages) return;
          const envelope = JSON.parse(message.value?.toString('utf8') ?? '{}');
          if (!envelope.original_topic || !envelope.raw_message) return;
          await producer.send({
            topic: envelope.original_topic,
            acks: -1,
            messages: [{ key: envelope.original_key ?? envelope.dlq_id, value: envelope.raw_message }],
          });
          replayed++;
          idleTimer.refresh();
        },
      });
    });

    await consumer.disconnect();
    await producer.disconnect();
    console.log(JSON.stringify({ mode, dlqTopic, replayed }));
    return;
  }

  console.error('Usage: node scripts/replay-events.mjs --mode=<catalog-rebuild|dlq-replay> [--topic=*.dlq] [--limit=100]');
  process.exit(1);
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exit(1);
});
