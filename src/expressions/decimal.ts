import type { AttributeValue } from '../types';
import { ValidationException } from '../errors';

const NUMBER_GRAMMAR = /^([+-]?)(\d+\.?\d*|\.\d+)(?:[eE]([+-]?\d+))?$/;
const MAX_SIGNIFICANT_DIGITS = 38;
/** DynamoDB's range is 1E-130 to 9.99...E+125 (and the same, negated). */
const MAX_EXPONENT = 125;
const MIN_EXPONENT = -130;

/** value = (sign) d.ddd x 10^exponent. `digits` is '' for zero. */
interface Decimal {
  negative: boolean;
  /** Significant digits, without leading or trailing zeros. */
  digits: string;
  /** Power of ten of the first digit. */
  exponent: number;
}

function parseNumber(s: string): Decimal | undefined {
  const m = NUMBER_GRAMMAR.exec(s);
  if (!m) return undefined;
  const [intPart, fracPart = ''] = m[2].split('.');
  const all = intPart + fracPart;
  const stripped = all.replace(/^0+/, '');
  const digits = stripped.replace(/0+$/, '');
  if (digits === '') return { negative: false, digits: '', exponent: 0 };
  const leadingZeros = all.length - stripped.length;
  return {
    negative: m[1] === '-',
    digits,
    exponent: intPart.length - 1 - leadingZeros + Number(m[3] ?? 0),
  };
}

function formatNumber({ negative, digits, exponent }: Decimal): string {
  if (digits === '') return '0';
  const sign = negative ? '-' : '';
  if (exponent < 0) return `${sign}0.${'0'.repeat(-exponent - 1)}${digits}`;
  const intLen = exponent + 1;
  if (digits.length <= intLen) return sign + digits.padEnd(intLen, '0');
  return `${sign}${digits.slice(0, intLen)}.${digits.slice(intLen)}`;
}

function inRange(d: Decimal): boolean {
  return d.digits === '' || (d.exponent <= MAX_EXPONENT && d.exponent >= MIN_EXPONENT);
}

/**
 * Check a number received from a client against DynamoDB's rules and return
 * its one canonical spelling: no exponent, no leading or trailing zeros, no
 * "-0". Two strings for the same number normalise to the same string.
 */
export function normalizeNumber(s: string): string {
  const d = parseNumber(s);
  if (!d) {
    throw new ValidationException(`The parameter cannot be converted to a numeric value: ${s}`);
  }
  if (d.digits.length > MAX_SIGNIFICANT_DIGITS) {
    throw new ValidationException('Attempting to store more than 38 significant digits in a Number');
  }
  if (!inRange(d)) {
    throw new ValidationException(
      d.exponent > MAX_EXPONENT
        ? 'Number overflow. Attempting to store a number with magnitude larger than supported range'
        : 'Number underflow. Attempting to store a number with magnitude smaller than supported range',
    );
  }
  return formatNumber(d);
}

/**
 * Canonical spelling of a number that is already stored. Never throws: up to
 * 0.13.4 anything JavaScript's Number() accepts was stored as sent ("0x10",
 * " 5 ", "", or more than 38 digits), and those items must stay readable.
 */
export function canonicalNumber(s: string): string {
  const d = parseNumber(s);
  // Out of range: leave it as it is rather than expand a huge exponent.
  if (d) return inRange(d) ? formatNumber(d) : s;
  const n = Number(s);
  if (!Number.isFinite(n)) return s;
  const viaNumber = parseNumber(String(n));
  return viaNumber && inRange(viaNumber) ? formatNumber(viaNumber) : s;
}

let legacyNumbers = false;

/**
 * Run `fn` with the number handling of 0.13.4 and earlier: numbers are the
 * strings that were sent. Raft log entries written by those versions must
 * apply the way they did then, or a replica that replays the log would differ
 * from one that restored a snapshot. `fn` must be synchronous.
 */
export function withLegacyNumbers<T>(legacy: boolean, fn: () => T): T {
  const previous = legacyNumbers;
  legacyNumbers = legacy;
  try {
    return fn();
  } finally {
    legacyNumbers = previous;
  }
}

/** True inside {@link withLegacyNumbers}. */
export function usingLegacyNumbers(): boolean {
  return legacyNumbers;
}

/**
 * Copy of `v` with every number, at any depth, in canonical spelling. Pass
 * {@link normalizeNumber} as `spell` to reject invalid numbers instead.
 */
export function canonicalAttribute(
  v: AttributeValue,
  spell: (s: string) => string = canonicalNumber,
): AttributeValue {
  if ('N' in v) return { N: spell(v.N) };
  if ('NS' in v) return { NS: v.NS.map(spell) };
  if ('L' in v) return { L: v.L.map(x => canonicalAttribute(x, spell)) };
  if ('M' in v) {
    return { M: Object.fromEntries(Object.entries(v.M).map(([k, x]) => [k, canonicalAttribute(x, spell)])) };
  }
  return v;
}

/** Equality of two values, where 1 and 1.0 are the same number. */
export function attributesEqual(a: AttributeValue, b: AttributeValue): boolean {
  if (JSON.stringify(a) === JSON.stringify(b)) return true;
  if (legacyNumbers || !('N' in a || 'NS' in a || 'L' in a || 'M' in a)) return false;
  return JSON.stringify(canonicalAttribute(a)) === JSON.stringify(canonicalAttribute(b));
}

/**
 * Split a stored number into digit strings for comparison and arithmetic.
 */
export function splitDecimal(s: string): { negative: boolean; intPart: string; fracPart: string } {
  s = legacyNumbers ? s.trim() : canonicalNumber(s).trim();
  let negative = false;
  if (s.startsWith('-')) { negative = true; s = s.slice(1); }
  else if (s.startsWith('+')) { s = s.slice(1); }
  const [intRaw, fracRaw] = s.split('.');
  // Drop leading zeros of the integer part and trailing zeros of the fraction
  const intPart = (intRaw || '0').replace(/^0+/, '') || '0';
  const fracPart = (fracRaw || '').replace(/0+$/, '');
  return { negative, intPart, fracPart };
}

/**
 * Decimal string comparison for DynamoDB N-type attributes.
 *
 * DynamoDB supports up to 38 significant digits in N-type values,
 * which exceeds JavaScript's 53-bit float mantissa (~15-17 decimal digits).
 * Using parseFloat() for comparison causes precision loss on large numbers.
 *
 * This function compares two decimal number strings without floating point,
 * handling signs, leading zeros, decimal points, up to 38+ significant digits.
 */
export function compareDecimalStrings(aStr: string, bStr: string): number {
  const a = splitDecimal(aStr);
  const b = splitDecimal(bStr);

  // Handle zeros: -0 == 0
  const aIsZero = a.intPart === '0' && a.fracPart === '';
  const bIsZero = b.intPart === '0' && b.fracPart === '';
  if (aIsZero && bIsZero) return 0;

  // Different signs
  if (a.negative && !b.negative) return aIsZero ? 0 : -1;
  if (!a.negative && b.negative) return bIsZero ? 0 : 1;

  // Same sign — compare magnitudes
  const cmpMag = (): number => {
    // Compare integer part lengths (more digits = larger magnitude)
    if (a.intPart.length !== b.intPart.length) {
      return a.intPart.length < b.intPart.length ? -1 : 1;
    }
    // Same length integer parts — compare lexicographically
    if (a.intPart !== b.intPart) {
      return a.intPart < b.intPart ? -1 : 1;
    }
    // Integer parts equal — compare fractional parts digit by digit
    const maxFrac = Math.max(a.fracPart.length, b.fracPart.length);
    const af = a.fracPart.padEnd(maxFrac, '0');
    const bf = b.fracPart.padEnd(maxFrac, '0');
    if (af < bf) return -1;
    if (af > bf) return 1;
    return 0;
  };

  const mag = cmpMag();
  // If both negative, flip the magnitude comparison
  return a.negative ? -mag : mag;
}
