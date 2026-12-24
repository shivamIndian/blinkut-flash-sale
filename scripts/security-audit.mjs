import fs from 'node:fs';
import path from 'node:path';

const ROOT = path.resolve(import.meta.dirname, '..');
const findings = [];
let checks = 0;

function walk(dir, out = []) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (['node_modules', 'dist', '.git', 'coverage'].includes(entry.name)) continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) walk(full, out);
    else if (/\.(ts|js|mjs|sh)$/.test(entry.name)) out.push(full);
  }
  return out;
}

const sourceFiles = [
  ...walk(path.join(ROOT, 'packages')),
  ...walk(path.join(ROOT, 'services')),
  ...walk(path.join(ROOT, 'infra')),
  ...walk(path.join(ROOT, 'scripts')),
].filter((f) => !f.includes(`${path.sep}test${path.sep}`) && !f.endsWith('security-audit.mjs'));

function assertCheck(name, ok, detail) {
  checks++;
  if (!ok) findings.push({ severity: 'CRITICAL', check: name, detail });
}

for (const file of sourceFiles) {
  const rel = path.relative(ROOT, file);
  const content = fs.readFileSync(file, 'utf8');

  // 1. No JS eval() / new Function() (allow redis.eval calls and interface method declaration)
  assertCheck(
    `no-eval:${rel}`,
    !/(?<![.\w])eval\s*\((?!\s*script\s*:)|new\s+Function\s*\(/.test(content),
    'Unsafe dynamic code execution detected',
  );

  // 2. No hardcoded webhook test secret in production src/ files
  if (rel.includes(`${path.sep}src${path.sep}`)) {
    assertCheck(
      `no-hardcoded-webhook-secret:${rel}`,
      !content.includes('whsec_aiopen_r2_test'),
      'Hardcoded evaluation webhook secret found in production src/',
    );
    assertCheck(
      `no-json-stringify-hmac:${rel}`,
      !/createHmac[\s\S]{0,120}JSON\.stringify/.test(content),
      'Potential HMAC over re-serialized JSON detected',
    );
    // Reject obvious template-literal SQL injection on user values
    assertCheck(
      `no-sql-concat:${rel}`,
      !/\.query\s*\(\s*`[^`]*\$\{(?!idx)/.test(content),
      'Potential non-parameterized SQL string interpolation detected',
    );
  }
}

// 3. Verify critical security controls in core files
const gatewayMain = fs.readFileSync(path.join(ROOT, 'services/api-gateway/src/main.ts'), 'utf8');
assertCheck('gateway-helmet', gatewayMain.includes('helmet()'), 'Missing Helmet middleware');
assertCheck('gateway-cors', gatewayMain.includes('enableCors'), 'Missing CORS config');
assertCheck('gateway-rawbody', gatewayMain.includes('rawBody: true'), 'Missing rawBody: true on api-gateway');
assertCheck('gateway-shutdown', gatewayMain.includes('enableShutdownHooks()'), 'Missing graceful shutdown hooks');

const payMain = fs.readFileSync(path.join(ROOT, 'services/payment-service/src/main.ts'), 'utf8');
assertCheck('payment-rawbody', payMain.includes('rawBody: true'), 'Missing rawBody: true on payment-service');

const secPkg = fs.readFileSync(path.join(ROOT, 'packages/security/src/index.ts'), 'utf8');
assertCheck('timing-safe-equal', secPkg.includes('timingSafeEqual'), 'Missing constant-time comparison');

const cfgPkg = fs.readFileSync(path.join(ROOT, 'packages/config/src/index.ts'), 'utf8');
assertCheck(
  'eval-default-false',
  cfgPkg.includes(".default('false')") && cfgPkg.includes('EVAL_MODE_ENABLED: boolString'),
  'EVAL_MODE_ENABLED must fail closed to false',
);

const obsPkg = fs.readFileSync(path.join(ROOT, 'packages/observability/src/index.ts'), 'utf8');
assertCheck('log-redaction', obsPkg.includes("censor: '[REDACTED]'"), 'Missing Pino secret redaction');

const envExample = fs.readFileSync(path.join(ROOT, '.env.example'), 'utf8');
assertCheck(
  'env-example-eval-false',
  /^EVAL_MODE_ENABLED=false$/m.test(envExample),
  '.env.example must keep EVAL_MODE_ENABLED=false',
);

console.log(JSON.stringify({ checks, findings_count: findings.length, findings }, null, 2));
if (findings.length > 0) process.exit(1);
console.log('SECURITY AUDIT PASSED.');
