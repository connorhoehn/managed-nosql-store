import * as crypto from 'crypto';

/**
 * Timing-safe string comparison for shared secrets. Both sides are hashed
 * with SHA-256 first, so the comparison always runs over 32 bytes whatever
 * the input lengths and leaks neither the secret's length nor a matching
 * prefix. (The previous version zero-padded the shorter string, which made
 * "x" and "x\0" compare equal.) Returns false when either argument is empty.
 */
export function safeCompare(a: string, b: string): boolean {
  if (!a || !b) return false;
  const aHash = crypto.createHash('sha256').update(a, 'utf8').digest();
  const bHash = crypto.createHash('sha256').update(b, 'utf8').digest();
  return crypto.timingSafeEqual(aHash, bHash);
}
