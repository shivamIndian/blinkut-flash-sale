/**
 * Repeatable controlled incident demonstration for Blinkut Flash Sale.
 * Against a live deployment, it queries the real AI Ops MCP server endpoint after seeding/triggering
 * controlled checkout failures.
 *
 * Usage:
 *   BASE_URL=http://localhost:3000 AI_OPS_URL=http://localhost:3006 node scripts/simulate-incident.mjs
 */
const BASE_URL = (process.env.BASE_URL ?? 'http://localhost:3000').replace(/\/$/, '');
const AI_OPS_URL = (process.env.AI_OPS_URL ?? 'http://localhost:3006').replace(/\/$/, '');
const QUESTION = process.argv[2] ?? 'Why did checkout errors spike at 20:03?';

async function main() {
  console.log(`1. Triggering controlled bad-signature & invalid-checkout burst against ${BASE_URL} ...`);
  let failedCalls = 0;
  for (let i = 0; i < 5; i++) {
    try {
      const resp = await fetch(`${BASE_URL}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-signature': `t=${Math.floor(Date.now() / 1000)},v1=${'0'.repeat(64)}`,
          'x-correlation-id': `incident-demo-${i}`,
        },
        body: JSON.stringify({ event_id: `demo_${i}` }),
        signal: AbortSignal.timeout(3000),
      });
      if (!resp.ok) failedCalls++;
    } catch {
      failedCalls++;
    }
  }
  console.log(`   Controlled failure requests sent; non-2xx responses: ${failedCalls}/5.`);

  console.log(`2. Calling AI Ops MCP diagnose_incident at ${AI_OPS_URL}/tools/diagnose_incident ...`);
  const diagResp = await fetch(`${AI_OPS_URL}/tools/diagnose_incident`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ question: QUESTION }),
    signal: AbortSignal.timeout(10000),
  });
  const diagnosis = await diagResp.json();
  console.log(JSON.stringify(diagnosis, null, 2));
}

main().catch((err) => {
  console.error(err instanceof Error ? err.message : err);
  process.exit(1);
});
