import fs from 'node:fs';
import path from 'node:path';
import assert from 'node:assert/strict';

const ROOT = path.resolve(import.meta.dirname, '..');
const failures = [];
let checks = 0;

function check(label, fn) {
  checks++;
  try {
    fn();
  } catch (err) {
    failures.push(`${label}: ${err.message}`);
  }
}

function resolveJsonPointer(doc, pointer) {
  if (!pointer.startsWith('#/')) throw new Error(`Unsupported pointer: ${pointer}`);
  const parts = pointer.slice(2).split('/').map((p) => p.replace(/~1/g, '/').replace(/~0/g, '~'));
  let cur = doc;
  for (const part of parts) {
    if (cur == null || typeof cur !== 'object' || !(part in cur)) {
      throw new Error(`Unresolved JSON pointer: ${pointer}`);
    }
    cur = cur[part];
  }
  return cur;
}

function collectRefs(node, out = []) {
  if (Array.isArray(node)) {
    for (const item of node) collectRefs(item, out);
  } else if (node && typeof node === 'object') {
    if (typeof node.$ref === 'string') out.push(node.$ref);
    for (const val of Object.values(node)) collectRefs(val, out);
  }
  return out;
}

function readJson(relPath) {
  const full = path.join(ROOT, relPath);
  return JSON.parse(fs.readFileSync(full, 'utf8'));
}

// 1. Validate OpenAPI 3.1.0
const openapiPath = 'docs/openapi/blinkut-flash-sale.openapi.json';
const openapi = readJson(openapiPath);

check('openapi.version', () => assert.equal(openapi.openapi, '3.1.0'));
check('openapi.internal-refs', () => {
  const refs = collectRefs(openapi);
  assert.ok(refs.length > 0, 'Expected internal $ref entries');
  for (const ref of refs) {
    resolveJsonPointer(openapi, ref);
  }
});
check('openapi.mandatory-paths', () => {
  const requiredPaths = [
    '/api/stores/{storeId}/products',
    '/api/cart/reserve',
    '/api/checkout',
    '/api/orders/{id}',
    '/api/payments/webhook',
    '/api/eval/setup',
    '/api/waiting-room/join',
    '/api/waiting-room/status',
    '/api/waiting-room/release',
    '/health/live',
    '/health/ready',
  ];
  for (const p of requiredPaths) {
    assert.ok(p in openapi.paths, `Missing path ${p}`);
  }
});
check('openapi.eval-contracts', () => {
  const reserveReq = openapi.components.schemas.ReserveRequest;
  assert.deepEqual(reserveReq.required, ['store_id', 'product_id', 'qty']);
  const reserveRes = openapi.components.schemas.ReserveResponse;
  assert.ok(reserveRes.required.includes('reservation_id'));
  const reserveOp = openapi.paths['/api/cart/reserve'].post;
  assert.ok('201' in reserveOp.responses && '409' in reserveOp.responses && '429' in reserveOp.responses);
  assert.ok('Retry-After' in reserveOp.responses['429'].headers);

  const checkoutReq = openapi.components.schemas.CheckoutRequest;
  assert.deepEqual(checkoutReq.required, ['reservation_id']);
  const orderRes = openapi.components.schemas.OrderResponse;
  assert.ok(orderRes.required.includes('id') && orderRes.required.includes('status'));
  const checkoutParams = openapi.paths['/api/checkout'].post.parameters.map((p) =>
    p.$ref ? resolveJsonPointer(openapi, p.$ref).name : p.name,
  );
  assert.ok(checkoutParams.includes('Idempotency-Key'));

  const setupReq = openapi.components.schemas.EvalSetupRequest;
  assert.deepEqual(setupReq.required, ['store_id', 'product_id', 'stock', 'users']);
  const setupRes = openapi.components.schemas.EvalSetupResponse;
  assert.ok(setupRes.required.includes('users'));
  const evalUser = openapi.components.schemas.EvalUser;
  assert.deepEqual(evalUser.required, ['id', 'token']);

  const webhookOp = openapi.paths['/api/payments/webhook'].post;
  assert.ok(JSON.stringify(webhookOp.security).includes('webhookSignature'));
  assert.ok('401' in webhookOp.responses && '200' in webhookOp.responses);
});

// 2. Validate AsyncAPI 3.0.0
const asyncapiPath = 'docs/asyncapi/blinkut-flash-sale.asyncapi.json';
const asyncapiFullDir = path.dirname(path.join(ROOT, asyncapiPath));
const asyncapi = readJson(asyncapiPath);

check('asyncapi.version', () => assert.equal(asyncapi.asyncapi, '3.0.0'));
check('asyncapi.refs', () => {
  const refs = collectRefs(asyncapi);
  assert.ok(refs.length > 0);
  for (const ref of refs) {
    if (ref.startsWith('#/')) {
      resolveJsonPointer(asyncapi, ref);
    } else {
      const target = path.resolve(asyncapiFullDir, ref);
      assert.ok(fs.existsSync(target), `Missing referenced schema file: ${ref}`);
    }
  }
});

// 3. Validate all event JSON Schemas
const schemaDir = path.join(ROOT, 'docs/schemas/events');
const schemaFiles = fs.readdirSync(schemaDir).filter((f) => f.endsWith('.schema.json')).sort();
check('schemas.count', () => assert.equal(schemaFiles.length, 18));

const envelopeSchema = JSON.parse(fs.readFileSync(path.join(schemaDir, 'event-envelope.schema.json'), 'utf8'));

for (const file of schemaFiles) {
  const full = path.join(schemaDir, file);
  const schema = JSON.parse(fs.readFileSync(full, 'utf8'));
  check(`schema.${file}.meta`, () => {
    assert.equal(schema.$schema, 'https://json-schema.org/draft/2020-12/schema');
    assert.ok(typeof schema.$id === 'string' && schema.$id.length > 0);
    for (const ref of collectRefs(schema)) {
      if (ref.startsWith('./')) {
        assert.ok(fs.existsSync(path.resolve(schemaDir, ref)), `Missing ref ${ref}`);
      }
    }
  });
  if (file !== 'event-envelope.schema.json' && file !== 'dlq.envelope.v1.schema.json') {
    check(`schema.${file}.envelope-and-payload`, () => {
      assert.ok(Array.isArray(schema.allOf) && schema.allOf.length === 2);
      const ext = schema.allOf[1];
      assert.ok(ext.properties.event_type?.const, 'Missing event_type const');
      assert.equal(ext.properties.event_version?.const, 1);
      assert.ok(ext.properties.aggregate_type?.const, 'Missing aggregate_type const');
      assert.ok(ext.properties.producer?.const, 'Missing producer const');
      const payload = ext.properties.payload;
      assert.equal(payload.type, 'object');
      assert.equal(payload.additionalProperties, false, 'Payload must reject extra props');
      assert.ok(Array.isArray(payload.required) && payload.required.length > 0);
      for (const req of payload.required) {
        assert.ok(req in payload.properties, `Required payload field ${req} missing from properties`);
      }
      // Verify all envelope required fields remain documented
      assert.ok(envelopeSchema.required.includes('event_id'));
      assert.ok(envelopeSchema.required.includes('correlation_id'));
      assert.ok(envelopeSchema.required.includes('aggregate_version'));
    });
  }
}

// 4. Validate PostgreSQL migrations (syntax hygiene, pairing, constraints, DB isolation)
const servicesWithDb = [
  { name: 'inventory-service', db: 'inventory_db', mustContain: ['chk_inventory_conservation', 'available_qty >= 0', 'idx_reservations_active_expiry', 'uq_reservations_confirmed_order_id', 'inventory_ledger', 'uq_inv_outbox_aggregate_version'] },
  { name: 'catalog-service', db: 'catalog_db', mustContain: ['chk_catalog_conservation', 'is_sold_out', 'processed_events', 'projection_checkpoints'] },
  { name: 'checkout-service', db: 'checkout_db', mustContain: ['uq_orders_user_idempotency_key', 'order_state_transitions', 'uq_idempotency_scope', 'uq_chk_outbox_aggregate_version', 'processed_events'] },
  { name: 'payment-service', db: 'payment_db', mustContain: ['payment_idempotency_key', 'uq_payment_refund_type', 'webhook_deliveries', 'outbound_webhook_jobs', 'uq_pay_outbox_aggregate_version'] },
  { name: 'notification-worker', db: 'notification_db', mustContain: ['uq_notifications_order_template_channel', 'uq_notifications_source_event_channel', 'processed_events', 'uq_notif_outbox_aggregate_version'] },
];

const allDbNames = servicesWithDb.map((s) => s.db);

function checkBalancedSql(sql) {
  let depth = 0;
  let inSingle = false;
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i];
    const next = sql[i + 1];
    if (!inSingle && ch === '-' && next === '-') {
      while (i < sql.length && sql[i] !== '\n') i++;
      continue;
    }
    if (ch === "'") {
      if (inSingle && next === "'") {
        i++;
        continue;
      }
      inSingle = !inSingle;
      continue;
    }
    if (!inSingle) {
      if (ch === '(') depth++;
      if (ch === ')') depth--;
      if (depth < 0) throw new Error(`Unmatched ')' at offset ${i}`);
    }
  }
  if (inSingle) throw new Error('Unclosed single quote literal');
  if (depth !== 0) throw new Error(`Unbalanced parentheses (final depth ${depth})`);
}

for (const svc of servicesWithDb) {
  const upPath = path.join(ROOT, `services/${svc.name}/migrations/001_initial_schema.up.sql`);
  const downPath = path.join(ROOT, `services/${svc.name}/migrations/001_initial_schema.down.sql`);
  check(`sql.${svc.name}.exists`, () => {
    assert.ok(fs.existsSync(upPath), 'Missing up migration');
    assert.ok(fs.existsSync(downPath), 'Missing down migration');
  });
  const upSql = fs.readFileSync(upPath, 'utf8');
  const downSql = fs.readFileSync(downPath, 'utf8');

  check(`sql.${svc.name}.balance-and-tx`, () => {
    checkBalancedSql(upSql);
    checkBalancedSql(downSql);
    assert.ok(upSql.includes('BEGIN;') && upSql.includes('COMMIT;'));
    assert.ok(downSql.includes('BEGIN;') && downSql.includes('COMMIT;'));
  });

  check(`sql.${svc.name}.required-constraints`, () => {
    for (const token of svc.mustContain) {
      assert.ok(upSql.includes(token), `Missing expected constraint/object: ${token}`);
    }
  });

  check(`sql.${svc.name}.down-drops-all-created-tables`, () => {
    const created = [...upSql.matchAll(/CREATE TABLE\s+([a-z_]+)/gi)].map((m) => m[1]);
    assert.ok(created.length > 0);
    for (const tbl of created) {
      assert.ok(new RegExp(`DROP TABLE IF EXISTS\\s+${tbl}\\b`, 'i').test(downSql), `Down migration does not drop ${tbl}`);
    }
  });

  check(`sql.${svc.name}.db-isolation`, () => {
    const codeOnly = upSql.replace(/--.*$/gm, '');
    for (const otherDb of allDbNames) {
      if (otherDb !== svc.db) {
        assert.ok(!codeOnly.includes(otherDb), `Cross-DB reference to ${otherDb} found in ${svc.name}`);
      }
    }
  });
}

check('init.script.exists', () => {
  const initScript = fs.readFileSync(path.join(ROOT, 'infra/postgres/init/00-init-databases.sh'), 'utf8');
  for (const db of allDbNames) {
    assert.ok(initScript.includes(db), `Init script missing ${db}`);
  }
  assert.ok(!/PASSWORD\s+'[^']+'/i.test(initScript), 'Hardcoded password detected in init script');
});

// 5. Cross-check AsyncAPI messages match event schema filenames
check('asyncapi.all-event-schemas-referenced', () => {
  const raw = JSON.stringify(asyncapi);
  for (const file of schemaFiles) {
    if (file === 'event-envelope.schema.json') continue;
    assert.ok(raw.includes(file), `Schema ${file} not referenced by AsyncAPI`);
  }
});

console.log(`Contract validation completed: ${checks} checks run, ${failures.length} failed.`);
if (failures.length > 0) {
  for (const f of failures) console.error(`FAIL: ${f}`);
  process.exit(1);
}
console.log('ALL STAGE 2 CONTRACT, SCHEMA, OPENAPI, ASYNCAPI, AND SQL CHECKS PASSED.');
