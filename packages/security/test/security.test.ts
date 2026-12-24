import {
  safeEqualString,
  signJwt,
  signWebhookPayload,
  verifyJwt,
  verifyWebhookSignature,
} from '../src';

describe('@blinkut/security', () => {
  const jwtSecret = 'unit-test-jwt-secret-value-123456';
  const webhookSecret = 'whsec_unit_test_secret';

  describe('JWT HS256', () => {
    it('signs and verifies a valid token', () => {
      const token = signJwt({ sub: 'eval-user-1', role: 'user' }, jwtSecret, 300, 1_700_000_000);
      const payload = verifyJwt(token, jwtSecret, 1_700_000_100);
      expect(payload.sub).toBe('eval-user-1');
      expect(payload.role).toBe('user');
    });

    it('rejects expired tokens', () => {
      const token = signJwt({ sub: 'eval-user-1' }, jwtSecret, 60, 1_700_000_000);
      expect(() => verifyJwt(token, jwtSecret, 1_700_000_060)).toThrow('expired');
    });

    it('rejects tampered tokens or wrong secret', () => {
      const token = signJwt({ sub: 'eval-user-1' }, jwtSecret, 300, 1_700_000_000);
      expect(() => verifyJwt(token, 'different-secret-value-12345678', 1_700_000_010)).toThrow(
        'Invalid JWT signature',
      );
    });

    it('rejects alg=none header spoofing', () => {
      const hdr = Buffer.from(JSON.stringify({ alg: 'none', typ: 'JWT' })).toString('base64url');
      const body = Buffer.from(JSON.stringify({ sub: 'admin', exp: 9_999_999_999 })).toString(
        'base64url',
      );
      expect(() => verifyJwt(`${hdr}.${body}.sig`, jwtSecret, 1_700_000_000)).toThrow(
        'Unsupported JWT algorithm',
      );
    });
  });

  describe('Webhook HMAC-SHA256 verification', () => {
    it('verifies exact raw bytes including unusual whitespace', () => {
      const rawBody = Buffer.from('{\n  "event_id":  "evt_1",\n  "order_id": "ord_1"\n}', 'utf8');
      const nowSec = 1_700_000_000;
      const sig = signWebhookPayload(rawBody, webhookSecret, nowSec);

      const ok = verifyWebhookSignature({
        rawBody,
        signatureHeader: sig,
        secret: webhookSecret,
        replayWindowSec: 300,
        nowSec: nowSec + 5,
      });
      expect(ok.valid).toBe(true);
      expect(ok.timestamp).toBe(nowSec);

      // Re-serialized JSON must NOT pass signature check
      const reserialized = Buffer.from(
        JSON.stringify(JSON.parse(rawBody.toString('utf8'))),
        'utf8',
      );
      const bad = verifyWebhookSignature({
        rawBody: reserialized,
        signatureHeader: sig,
        secret: webhookSecret,
        replayWindowSec: 300,
        nowSec: nowSec + 5,
      });
      expect(bad.valid).toBe(false);
    });

    it('rejects expired and far-future timestamps', () => {
      const rawBody = Buffer.from('{"a":1}', 'utf8');
      const nowSec = 1_700_000_000;
      const oldSig = signWebhookPayload(rawBody, webhookSecret, nowSec - 301);
      expect(
        verifyWebhookSignature({
          rawBody,
          signatureHeader: oldSig,
          secret: webhookSecret,
          replayWindowSec: 300,
          nowSec,
        }).valid,
      ).toBe(false);

      const futureSig = signWebhookPayload(rawBody, webhookSecret, nowSec + 120);
      expect(
        verifyWebhookSignature({
          rawBody,
          signatureHeader: futureSig,
          secret: webhookSecret,
          replayWindowSec: 300,
          nowSec,
        }).valid,
      ).toBe(false);
    });

    it('rejects malformed or missing signatures safely', () => {
      const rawBody = Buffer.from('{}', 'utf8');
      expect(
        verifyWebhookSignature({
          rawBody,
          signatureHeader: undefined,
          secret: webhookSecret,
          replayWindowSec: 300,
        }).valid,
      ).toBe(false);
      expect(
        verifyWebhookSignature({
          rawBody,
          signatureHeader: 't=abc,v1=nothex',
          secret: webhookSecret,
          replayWindowSec: 300,
        }).valid,
      ).toBe(false);
    });
  });

  it('safeEqualString compares equal and mismatched lengths without throwing', () => {
    expect(safeEqualString('abc', 'abc')).toBe(true);
    expect(safeEqualString('abc', 'ab')).toBe(false);
    expect(safeEqualString('abc', 'abd')).toBe(false);
  });
});
