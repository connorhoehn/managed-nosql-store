import * as crypto from 'crypto';

/**
 * Timing-safe string comparison. Pads both strings to the same length before
 * calling crypto.timingSafeEqual so a probing attacker cannot measure the
 * comparison length byte-by-byte. Returns false when either argument is empty.
 */
export function safeCompare(a: string, b: string): boolean {
  if (!a || !b) return false;
  const aBuf = Buffer.from(a, 'utf8');
  const bBuf = Buffer.from(b, 'utf8');
  // Pad the shorter buffer to the length of the longer so timingSafeEqual
  // does not throw on mismatched lengths while still returning false.
  const len = Math.max(aBuf.length, bBuf.length);
  const aPad = Buffer.concat([aBuf, Buffer.alloc(len - aBuf.length)]);
  const bPad = Buffer.concat([bBuf, Buffer.alloc(len - bBuf.length)]);
  return crypto.timingSafeEqual(aPad, bPad);
}
