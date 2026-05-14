/**
 * Stateless shard-iterator tokens.
 *
 * The whole point: an opaque iterator handed back to a client must be
 * usable on any cluster node, not just the one that issued it. The
 * pre-cluster design held a `Map<id, ShardIterator>` per node — issuing
 * `iter-7` on node A meant node B had no way to honor a GetRecords call
 * for that id. Stateless tokens fix this: every node can verify and
 * decode the token without coordinating state.
 *
 * Token format: `<base64url(JSON(payload))>.<base64url(HMAC-SHA256)>`.
 *   - JSON keeps the wire format human-readable for debugging.
 *   - HMAC binds the payload — any tamper invalidates it. We use a
 *     timing-safe compare so attackers can't probe valid signatures
 *     byte-by-byte.
 *   - base64url because shard iterators flow as URL-safe strings in
 *     AWS responses + can appear in HTTP headers / query strings.
 *
 * Expiry: AWS GetShardIterator tokens are valid for 15 minutes (see
 * `ShardIteratorManager.EXPIRY_MS`). The expiry is part of the payload
 * and checked at decode time, NOT at HMAC time — an expired-but-otherwise-
 * valid token still verifies its signature; decode just refuses to
 * return the payload. This keeps `getIterator` semantics aligned with
 * the legacy in-memory map (expired ids returned undefined).
 */
import * as crypto from 'crypto';

export interface IteratorPayload {
  /** Table name the iterator points at. */
  t: string;
  /** Shard id within that table's stream. */
  s: string;
  /** 0-indexed cursor into the shard's ChangeFeed. */
  p: number;
  /** Absolute expiry time in ms-since-epoch. */
  e: number;
  /**
   * Issue time in ms-since-epoch. Carried for debuggability + potential
   * future drift checks. Not load-bearing — decode ignores it.
   */
  c: number;
}

/**
 * Encode a payload as a signed token. The secret should be a Buffer of
 * at least 16 bytes (HMAC-SHA256 truncates internally if shorter, but
 * weaker security). Returns a URL-safe ASCII string.
 */
export function encodeIteratorToken(payload: IteratorPayload, secret: Buffer): string {
  const body = Buffer.from(JSON.stringify(payload), 'utf8');
  const sig = crypto.createHmac('sha256', secret).update(body).digest();
  return `${b64url(body)}.${b64url(sig)}`;
}

/**
 * Decode + verify a token. Returns the payload on success, or `null` for
 * any of: malformed shape, bad signature, expired token. The unified
 * null return matches the legacy `getIterator(id) → undefined` contract.
 */
export function decodeIteratorToken(token: string, secret: Buffer, nowMs: number = Date.now()): IteratorPayload | null {
  const dot = token.lastIndexOf('.');
  if (dot < 0) return null;
  const bodyB64 = token.slice(0, dot);
  const sigB64 = token.slice(dot + 1);
  let body: Buffer;
  let sig: Buffer;
  try {
    body = b64urlDecode(bodyB64);
    sig = b64urlDecode(sigB64);
  } catch {
    return null;
  }
  const expected = crypto.createHmac('sha256', secret).update(body).digest();
  if (expected.length !== sig.length) return null;
  if (!crypto.timingSafeEqual(expected, sig)) return null;
  let parsed: IteratorPayload;
  try {
    parsed = JSON.parse(body.toString('utf8')) as IteratorPayload;
  } catch {
    return null;
  }
  // Minimal shape check — guards against signed-but-malformed payloads
  // (e.g. a typo in a future field rename).
  if (
    typeof parsed.t !== 'string' ||
    typeof parsed.s !== 'string' ||
    typeof parsed.p !== 'number' ||
    typeof parsed.e !== 'number'
  ) {
    return null;
  }
  if (parsed.e <= nowMs) return null;
  return parsed;
}

/**
 * Derive a deterministic cluster-shared secret from a stable cluster
 * identifier. The intended input is the sorted-then-joined cluster node
 * id list — every node computes the same hash, so tokens issued on any
 * node verify on any other node without explicit key distribution.
 *
 * For standalone deployments (no cluster) callers should pass a process
 * lifecycle-scoped random buffer via `crypto.randomBytes(32)` instead.
 */
export function deriveClusterIteratorSecret(clusterIdentity: string): Buffer {
  return crypto.createHash('sha256').update(`mns-iter-v1|${clusterIdentity}`).digest();
}

function b64url(b: Buffer): string {
  return b.toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function b64urlDecode(s: string): Buffer {
  const pad = s.length % 4 === 0 ? '' : '='.repeat(4 - (s.length % 4));
  return Buffer.from(s.replace(/-/g, '+').replace(/_/g, '/') + pad, 'base64');
}
