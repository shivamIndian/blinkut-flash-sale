import path from 'node:path';
import fs from 'node:fs';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const ROOT = path.resolve(import.meta.dirname, '..');

// Ensure built @blinkut/database exists
const dbPkgPath = path.join(ROOT, 'packages/database/dist/index.js');
if (!fs.existsSync(dbPkgPath)) {
  console.error('Missing packages/database/dist/index.js. Run "pnpm build" first.');
  process.exit(1);
}

const { createPgPool, runMigrations } = require(dbPkgPath);

const direction = process.argv[2];
if (!['up', 'down', 'status'].includes(direction)) {
  console.error('Usage: node scripts/migrate.mjs <up|down|status> [service-name]');
  process.exit(1);
}

const targetService = process.argv[3];
const services = [
  { name: 'inventory-service', envKey: 'INVENTORY_DATABASE_URL' },
  { name: 'catalog-service', envKey: 'CATALOG_DATABASE_URL' },
  { name: 'checkout-service', envKey: 'CHECKOUT_DATABASE_URL' },
  { name: 'payment-service', envKey: 'PAYMENT_DATABASE_URL' },
  { name: 'notification-worker', envKey: 'NOTIFICATION_DATABASE_URL' },
].filter((svc) => !targetService || svc.name === targetService);

if (services.length === 0) {
  console.error(`Unknown service: ${targetService}`);
  process.exit(1);
}

async function main() {
  for (const svc of services) {
    const connectionString = process.env[svc.envKey];
    if (!connectionString) {
      throw new Error(`Missing required environment variable ${svc.envKey} for ${svc.name}`);
    }
    const migrationsDir = path.join(ROOT, 'services', svc.name, 'migrations');
    const pool = createPgPool({ connectionString, max: 2 });
    try {
      const result = await runMigrations(pool, migrationsDir, direction);
      console.log(JSON.stringify({ service: svc.name, direction, ...result }));
    } finally {
      await pool.end();
    }
  }
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exit(1);
});
