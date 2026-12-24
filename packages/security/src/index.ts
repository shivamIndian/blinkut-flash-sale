import { createHmac, timingSafeEqual } from 'node:crypto';
import {
  type CanActivate,
  type ExecutionContext,
  Injectable,
  NotFoundException,
  UnauthorizedException,
} from '@nestjs/common';
import type { Request } from 'express';
import { HTTP_HEADERS } from '@blinkut/contracts';

export interface JwtPayload {
  sub: string;
  role?: string;
  iat: number;
  exp: number;
}

function base64UrlEncode(input: Buffer | string): string {
  return Buffer.from(input)
    .toString('base64')
    .replace(/=/g, '')
    .replace(/\+/g, '-')
    .replace(/\//g, '_');
}

function base64UrlDecode(input: string): Buffer {
  const padded = input.replace(/-/g, '+').replace(/_/g, '/');
  const padLen = (4 - (padded.length % 4)) % 4;
  return Buffer.from(padded + '='.repeat(padLen), 'base64');
}

export function safeEqualString(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  if (bufA.length !== bufB.length) return false;
  return timingSafeEqual(bufA, bufB);
}

export function signJwt(
  payload: Omit<JwtPayload, 'iat' | 'exp'>,
  secret: string,
  expiresInSec: number,
  nowSec: number = Math.floor(Date.now() / 1000),
): string {
  const header = base64UrlEncode(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
  const fullPayload: JwtPayload = { ...payload, iat: nowSec, exp: nowSec + expiresInSec };
  const body = base64UrlEncode(JSON.stringify(fullPayload));
  const signingInput = `${header}.${body}`;
  const sig = base64UrlEncode(createHmac('sha256', secret).update(signingInput).digest());
  return `${signingInput}.${sig}`;
}

export function verifyJwt(
  token: string,
  secret: string,
  nowSec: number = Math.floor(Date.now() / 1000),
): JwtPayload {
  const parts = token.split('.');
  if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) {
    throw new Error('Malformed JWT');
  }
  const [headerB64, payloadB64, sigB64] = parts;
  const header = JSON.parse(base64UrlDecode(headerB64).toString('utf8')) as { alg?: string };
  if (header.alg !== 'HS256') {
    throw new Error('Unsupported JWT algorithm');
  }
  const expectedSig = base64UrlEncode(
    createHmac('sha256', secret).update(`${headerB64}.${payloadB64}`).digest(),
  );
  if (!safeEqualString(sigB64, expectedSig)) {
    throw new Error('Invalid JWT signature');
  }
  const payload = JSON.parse(base64UrlDecode(payloadB64).toString('utf8')) as Partial<JwtPayload>;
  if (typeof payload.sub !== 'string' || typeof payload.exp !== 'number') {
    throw new Error('Invalid JWT claims');
  }
  if (payload.exp <= nowSec) {
    throw new Error('JWT expired');
  }
  return payload as JwtPayload;
}

export function signWebhookPayload(
  rawBody: Buffer,
  secret: string,
  timestampSec: number = Math.floor(Date.now() / 1000),
): string {
  const message = Buffer.concat([Buffer.from(`${timestampSec}.`, 'utf8'), rawBody]);
  const digest = createHmac('sha256', secret).update(message).digest('hex');
  return `t=${timestampSec},v1=${digest}`;
}

export interface WebhookVerificationResult {
  valid: boolean;
  timestamp?: number;
  reason?: string;
}

export function verifyWebhookSignature(options: {
  rawBody: Buffer;
  signatureHeader: string | undefined;
  secret: string;
  replayWindowSec: number;
  maxFutureSkewSec?: number;
  nowSec?: number;
}): WebhookVerificationResult {
  const { rawBody, signatureHeader, secret, replayWindowSec } = options;
  const maxFutureSkewSec = options.maxFutureSkewSec ?? 60;
  const nowSec = options.nowSec ?? Math.floor(Date.now() / 1000);

  if (!signatureHeader) {
    return { valid: false, reason: 'Missing X-Signature header' };
  }

  let timestampStr: string | undefined;
  let sigHex: string | undefined;
  for (const part of signatureHeader.split(',')) {
    const [k, v] = part.trim().split('=');
    if (k === 't') timestampStr = v;
    else if (k === 'v1') sigHex = v;
  }

  if (
    !timestampStr ||
    !sigHex ||
    !/^\d+$/.test(timestampStr) ||
    !/^[0-9a-fA-F]{64}$/.test(sigHex)
  ) {
    return { valid: false, reason: 'Malformed X-Signature header' };
  }

  const timestamp = Number(timestampStr);
  if (!Number.isSafeInteger(timestamp)) {
    return { valid: false, reason: 'Invalid signature timestamp' };
  }
  if (nowSec - timestamp > replayWindowSec) {
    return { valid: false, reason: 'Webhook signature timestamp expired' };
  }
  if (timestamp - nowSec > maxFutureSkewSec) {
    return { valid: false, reason: 'Webhook signature timestamp too far in the future' };
  }

  const message = Buffer.concat([Buffer.from(`${timestampStr}.`, 'utf8'), rawBody]);
  const expectedBuf = createHmac('sha256', secret).update(message).digest();
  const providedBuf = Buffer.from(sigHex, 'hex');

  if (expectedBuf.length !== providedBuf.length || !timingSafeEqual(expectedBuf, providedBuf)) {
    return { valid: false, reason: 'Invalid webhook HMAC signature' };
  }

  return { valid: true, timestamp };
}

export interface AuthenticatedRequest extends Request {
  user?: JwtPayload;
}

export function createJwtAuthGuard(secret: string): CanActivate {
  @Injectable()
  class JwtAuthGuardImpl implements CanActivate {
    canActivate(context: ExecutionContext): boolean {
      const req = context.switchToHttp().getRequest<AuthenticatedRequest>();
      const authHeader = req.header('authorization');
      if (!authHeader || !authHeader.startsWith('Bearer ')) {
        throw new UnauthorizedException('Missing Bearer token');
      }
      const token = authHeader.slice('Bearer '.length).trim();
      try {
        req.user = verifyJwt(token, secret);
        return true;
      } catch (err) {
        throw new UnauthorizedException(err instanceof Error ? err.message : 'Invalid token');
      }
    }
  }
  return new JwtAuthGuardImpl();
}

export function createInternalServiceGuard(expectedToken: string): CanActivate {
  @Injectable()
  class InternalServiceGuardImpl implements CanActivate {
    canActivate(context: ExecutionContext): boolean {
      const req = context.switchToHttp().getRequest<Request>();
      const provided = req.header(HTTP_HEADERS.INTERNAL_SERVICE_TOKEN);
      if (!provided || !safeEqualString(provided, expectedToken)) {
        throw new UnauthorizedException('Invalid internal service token');
      }
      return true;
    }
  }
  return new InternalServiceGuardImpl();
}

export function createEvalModeGuard(enabled: boolean, evalSecret: string = ''): CanActivate {
  @Injectable()
  class EvalModeGuardImpl implements CanActivate {
    canActivate(context: ExecutionContext): boolean {
      if (!enabled) {
        throw new NotFoundException('Not Found');
      }
      if (evalSecret.length > 0) {
        const req = context.switchToHttp().getRequest<Request>();
        const provided = req.header(HTTP_HEADERS.EVAL_SECRET);
        if (!provided || !safeEqualString(provided, evalSecret)) {
          throw new UnauthorizedException('Invalid evaluation setup secret');
        }
      }
      return true;
    }
  }
  return new EvalModeGuardImpl();
}
