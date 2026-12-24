import fs from 'node:fs';
import path from 'node:path';
import { Pool, type PoolClient } from 'pg';
import type { HealthCheckDetail } from '@blinkut/contracts';

export interface DatabaseOptions {
  connectionString: string;
  max?: number;
  idleTimeoutMillis?: number;
  connectionTimeoutMillis?: number;
}

export function createPgPool(options: DatabaseOptions): Pool {
  return new Pool({
    connectionString: options.connectionString,
    max: options.max ?? 15,
    idleTimeoutMillis: options.idleTimeoutMillis ?? 30_000,
    connectionTimeoutMillis: options.connectionTimeoutMillis ?? 5_000,
  });
}

export async function withTransaction<T>(
  pool: Pool,
  fn: (client: PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

export async function checkDatabaseHealth(pool: Pool): Promise<HealthCheckDetail> {
  const start = Date.now();
  try {
    await pool.query('SELECT 1');
    return { status: 'ok', latency_ms: Date.now() - start };
  } catch (err) {
    return {
      status: 'error',
      latency_ms: Date.now() - start,
      message: err instanceof Error ? err.message : 'Database health check failed',
    };
  }
}

export interface MigrationResult {
  applied: string[];
  reverted: string[];
  pending: string[];
}

export async function getAppliedMigrations(pool: Pool): Promise<Set<string>> {
  const check = await pool.query<{ exists: boolean }>(`
    SELECT EXISTS (
      SELECT 1 FROM information_schema.tables
       WHERE table_schema = 'public' AND table_name = 'schema_migrations'
    ) AS exists;
  `);
  if (!check.rows[0]?.exists) {
    return new Set();
  }
  const rows = await pool.query<{ version: string }>(
    'SELECT version FROM schema_migrations ORDER BY version ASC',
  );
  return new Set(rows.rows.map((r) => r.version));
}

export async function runMigrations(
  pool: Pool,
  migrationsDir: string,
  direction: 'up' | 'down' | 'status',
): Promise<MigrationResult> {
  const files = fs.readdirSync(migrationsDir).sort();
  const upFiles = files.filter((f) => f.endsWith('.up.sql'));
  const versions = upFiles.map((f) => f.replace(/\.up\.sql$/, ''));
  const appliedSet = await getAppliedMigrations(pool);

  if (direction === 'status') {
    return {
      applied: versions.filter((v) => appliedSet.has(v)),
      reverted: [],
      pending: versions.filter((v) => !appliedSet.has(v)),
    };
  }

  if (direction === 'up') {
    const applied: string[] = [];
    for (const version of versions) {
      if (appliedSet.has(version)) continue;
      const sql = fs.readFileSync(path.join(migrationsDir, `${version}.up.sql`), 'utf8');
      await pool.query(sql);
      applied.push(version);
    }
    return { applied, reverted: [], pending: [] };
  }

  // direction === 'down': revert latest applied migration only
  const latestApplied = versions.filter((v) => appliedSet.has(v)).pop();
  if (!latestApplied) {
    return { applied: [], reverted: [], pending: versions };
  }
  const downPath = path.join(migrationsDir, `${latestApplied}.down.sql`);
  if (!fs.existsSync(downPath)) {
    throw new Error(`Missing down migration for version ${latestApplied}`);
  }
  const sql = fs.readFileSync(downPath, 'utf8');
  await pool.query(sql);
  return { applied: [], reverted: [latestApplied], pending: [latestApplied] };
}
