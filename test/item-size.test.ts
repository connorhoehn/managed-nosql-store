import { describe, it, expect } from 'vitest';
import {
  calculateItemSizeBytes,
  calculateAttributeValueSizeBytes,
} from '../src/capacity';
import { Item, AttributeValue } from '../src/types';

describe('calculateAttributeValueSizeBytes', () => {
  describe('String (S)', () => {
    it('calculates ASCII string size', () => {
      expect(calculateAttributeValueSizeBytes({ S: 'hello' })).toBe(5);
    });

    it('calculates empty string size', () => {
      expect(calculateAttributeValueSizeBytes({ S: '' })).toBe(0);
    });

    it('calculates multi-byte UTF-8 string size', () => {
      // "café" = 5 bytes in UTF-8 (e with accent is 2 bytes)
      expect(calculateAttributeValueSizeBytes({ S: 'café' })).toBe(5);
      // Chinese character is 3 bytes in UTF-8
      expect(calculateAttributeValueSizeBytes({ S: '世' })).toBe(3);
    });
  });

  describe('Number (N)', () => {
    it('calculates single digit number size', () => {
      // "5" -> 1 sig digit -> ceil(1/2) + 1 = 2
      expect(calculateAttributeValueSizeBytes({ N: '5' })).toBe(2);
    });

    it('calculates multi-digit number size', () => {
      // "12345" -> 5 sig digits -> ceil(5/2) + 1 = 4
      expect(calculateAttributeValueSizeBytes({ N: '12345' })).toBe(4);
    });

    it('calculates decimal number size', () => {
      // "123.45" -> "12345" -> 5 sig digits -> ceil(5/2) + 1 = 4
      expect(calculateAttributeValueSizeBytes({ N: '123.45' })).toBe(4);
    });

    it('calculates negative number size', () => {
      // "-42" -> "42" -> 2 sig digits -> ceil(2/2) + 1 = 2
      expect(calculateAttributeValueSizeBytes({ N: '-42' })).toBe(2);
    });

    it('handles leading zeros', () => {
      // "007" -> "7" -> 1 sig digit -> ceil(1/2) + 1 = 2
      expect(calculateAttributeValueSizeBytes({ N: '007' })).toBe(2);
    });

    it('handles zero', () => {
      // "0" -> stripped to "" -> 0 length -> defaults to 1 sig digit -> ceil(1/2) + 1 = 2
      expect(calculateAttributeValueSizeBytes({ N: '0' })).toBe(2);
    });
  });

  describe('Binary (B)', () => {
    it('calculates binary size from Uint8Array', () => {
      const data = new Uint8Array([1, 2, 3, 4, 5]);
      expect(calculateAttributeValueSizeBytes({ B: data })).toBe(5);
    });

    it('handles empty binary', () => {
      const data = new Uint8Array(0);
      expect(calculateAttributeValueSizeBytes({ B: data })).toBe(0);
    });

    it('handles large binary', () => {
      const data = new Uint8Array(1024);
      expect(calculateAttributeValueSizeBytes({ B: data })).toBe(1024);
    });
  });

  describe('Boolean (BOOL)', () => {
    it('returns 1 byte for true', () => {
      expect(calculateAttributeValueSizeBytes({ BOOL: true })).toBe(1);
    });

    it('returns 1 byte for false', () => {
      expect(calculateAttributeValueSizeBytes({ BOOL: false })).toBe(1);
    });
  });

  describe('Null (NULL)', () => {
    it('returns 1 byte', () => {
      expect(calculateAttributeValueSizeBytes({ NULL: true })).toBe(1);
    });
  });

  describe('List (L)', () => {
    it('calculates empty list size', () => {
      // 3 bytes overhead, no elements
      expect(calculateAttributeValueSizeBytes({ L: [] })).toBe(3);
    });

    it('calculates list with string elements', () => {
      // 3 bytes overhead + (5 bytes "hello" + 1 type) + (5 bytes "world" + 1 type)
      expect(calculateAttributeValueSizeBytes({ L: [{ S: 'hello' }, { S: 'world' }] })).toBe(3 + 6 + 6);
    });

    it('calculates nested list size', () => {
      // Outer: 3 bytes overhead + (inner list size + 1 type)
      // Inner: 3 bytes overhead + (1 byte BOOL + 1 type)
      const inner: AttributeValue = { L: [{ BOOL: true }] };
      const outer: AttributeValue = { L: [inner] };
      expect(calculateAttributeValueSizeBytes(outer)).toBe(3 + (3 + 2) + 1);
    });
  });

  describe('Map (M)', () => {
    it('calculates empty map size', () => {
      // 3 bytes overhead, no entries
      expect(calculateAttributeValueSizeBytes({ M: {} })).toBe(3);
    });

    it('calculates map with entries', () => {
      // 3 bytes overhead + ("age" 3 bytes + 2 bytes number + 1 type)
      expect(calculateAttributeValueSizeBytes({ M: { age: { N: '5' } } })).toBe(3 + 3 + 2 + 1);
    });

    it('calculates nested map size', () => {
      const nested: AttributeValue = {
        M: {
          inner: { M: { x: { S: 'y' } } },
        },
      };
      // outer: 3 overhead + "inner" (5 bytes) + inner_val + 1 type
      // inner_val: 3 overhead + "x" (1 byte) + "y" (1 byte) + 1 type
      expect(calculateAttributeValueSizeBytes(nested)).toBe(3 + 5 + (3 + 1 + 1 + 1) + 1);
    });
  });

  describe('String Set (SS)', () => {
    it('calculates string set size', () => {
      // "a" (1 byte + 1) + "bb" (2 bytes + 1) + "ccc" (3 bytes + 1)
      expect(calculateAttributeValueSizeBytes({ SS: ['a', 'bb', 'ccc'] })).toBe(2 + 3 + 4);
    });

    it('handles empty string set', () => {
      expect(calculateAttributeValueSizeBytes({ SS: [] })).toBe(0);
    });
  });

  describe('Number Set (NS)', () => {
    it('calculates number set size', () => {
      // "1" -> 2 bytes + 1, "22" -> 2 bytes + 1, "333" -> 3 bytes + 1
      // "1": 1 sig digit -> ceil(1/2)+1 = 2, + 1 = 3
      // "22": 2 sig digits -> ceil(2/2)+1 = 2, + 1 = 3
      // "333": 3 sig digits -> ceil(3/2)+1 = 3, + 1 = 4
      expect(calculateAttributeValueSizeBytes({ NS: ['1', '22', '333'] })).toBe(3 + 3 + 4);
    });
  });

  describe('Binary Set (BS)', () => {
    it('calculates binary set size', () => {
      const b1 = new Uint8Array([1, 2]);
      const b2 = new Uint8Array([3, 4, 5]);
      // 2 bytes + 1 + 3 bytes + 1 = 7
      expect(calculateAttributeValueSizeBytes({ BS: [b1, b2] })).toBe(7);
    });
  });
});

describe('calculateItemSizeBytes', () => {
  it('returns 0 for undefined items', () => {
    expect(calculateItemSizeBytes(undefined)).toBe(0);
  });

  it('returns 0 for empty items', () => {
    expect(calculateItemSizeBytes({})).toBe(0);
  });

  it('calculates size of a simple item with string attribute', () => {
    // "userId" = 6 bytes name, "abc" = 3 bytes value
    const item: Item = { userId: { S: 'abc' } };
    expect(calculateItemSizeBytes(item)).toBe(6 + 3);
  });

  it('calculates size of an item with multiple attributes', () => {
    const item: Item = {
      pk: { S: 'user123' },     // "pk" (2) + "user123" (7) = 9
      age: { N: '25' },         // "age" (3) + 25 (2 sig -> ceil(2/2)+1=2) = 5
      active: { BOOL: true },   // "active" (6) + 1 = 7
    };
    expect(calculateItemSizeBytes(item)).toBe(9 + 5 + 7);
  });

  it('calculates size of item with binary data', () => {
    const data = new Uint8Array(100);
    // "pk" (2) + "x" (1) = 3, "data" (4) + 100 bytes = 104
    const item: Item = { pk: { S: 'x' }, data: { B: data } };
    expect(calculateItemSizeBytes(item)).toBe(3 + 104);
  });

  it('calculates size of item with null', () => {
    // "pk" (2) + "a" (1) = 3, "empty" (5) + 1 = 6
    const item: Item = { pk: { S: 'a' }, empty: { NULL: true } };
    expect(calculateItemSizeBytes(item)).toBe(3 + 6);
  });

  it('calculates size of item with nested map and list', () => {
    const item: Item = {
      id: { S: 'x' },          // "id" (2) + "x" (1) = 3
      meta: {                   // "meta" (4) + map value
        M: {
          tags: {               // "tags" (4) + list value + 1 type
            L: [
              { S: 'a' },      // 1 byte + 1 type = 2
              { S: 'b' },      // 1 byte + 1 type = 2
            ],
          },
        },
      },
    };
    // list value: 3 overhead + 2 + 2 = 7
    // map value: 3 overhead + ("tags" 4 + list 7 + 1 type) = 3 + 12 = 15
    // total: 3 + (4 + 15) = 22
    expect(calculateItemSizeBytes(item)).toBe(22);
  });

  it('calculates size of item with sets', () => {
    const item: Item = {
      pk: { S: 'k' },                    // "pk" (2) + "k" (1) = 3
      colors: { SS: ['red', 'blue'] },   // "colors" (6) + ("red" 3+1 + "blue" 4+1) = 6 + 9 = 15
    };
    expect(calculateItemSizeBytes(item)).toBe(3 + 15);
  });

  it('handles multi-byte UTF-8 attribute names', () => {
    // Japanese attribute name "名前" = 6 bytes in UTF-8
    const item: Item = { '名前': { S: 'test' } };
    expect(calculateItemSizeBytes(item)).toBe(6 + 4);
  });
});
