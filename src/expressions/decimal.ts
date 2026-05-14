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
  const parseNum = (s: string) => {
    s = s.trim();
    let negative = false;
    if (s.startsWith('-')) { negative = true; s = s.slice(1); }
    else if (s.startsWith('+')) { s = s.slice(1); }
    // Split on decimal point
    let [intPart, fracPart] = s.split('.');
    intPart = intPart || '0';
    fracPart = fracPart || '';
    // Remove leading zeros from integer part
    intPart = intPart.replace(/^0+/, '') || '0';
    // Remove trailing zeros from fractional part
    fracPart = fracPart.replace(/0+$/, '');
    return { negative, intPart, fracPart };
  };

  const a = parseNum(aStr);
  const b = parseNum(bStr);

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
