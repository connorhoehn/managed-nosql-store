/**
 * PartiQL v2 parser grammar coverage.
 *
 * Runs with PARTIQL_V2_PARSER=1.  The v2 parser is a strict superset of
 * v1, so all v1 test cases must continue to pass.  This file additionally
 * covers:
 *
 *   - OR in WHERE
 *   - NOT in WHERE
 *   - Parenthesized sub-expressions (both grouping and nested)
 *   - OR with BETWEEN
 *   - OR that forces a full-scan instead of a point-read
 *   - RETURNING ALL OLD / ALL NEW on UPDATE
 *   - RETURNING ALL OLD on DELETE
 *   - RETURNING ALL NEW on DELETE is rejected
 *   - INSERT VALUE ? with an M-type parameter
 *
 * A subset of representative v1 cases is re-run here to prove v2 is a
 * strict superset and that the flag does not regress existing behaviour.
 */
import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { executeStatement } from '../src/operations/partiql';

// ── Enable v2 for the whole test module ──────────────────────────────────────

let originalFlag: string | undefined;

beforeAll(() => {
  originalFlag = process.env.PARTIQL_V2_PARSER;
  process.env.PARTIQL_V2_PARSER = '1';
});

afterAll(() => {
  if (originalFlag === undefined) {
    delete process.env.PARTIQL_V2_PARSER;
  } else {
    process.env.PARTIQL_V2_PARSER = originalFlag;
  }
});

// ── Shared store setup ────────────────────────────────────────────────────────

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();

  // Primary table used by most tests.
  await createTable(store, {
    tableName: 'records',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  await putItem(store, {
    tableName: 'records',
    item: { pk: { S: 'p1' }, sk: { S: 'a' }, n: { N: '1' }, status: { S: 'active' } },
  });
  await putItem(store, {
    tableName: 'records',
    item: { pk: { S: 'p1' }, sk: { S: 'b' }, n: { N: '5' }, status: { S: 'shipped' } },
  });
  await putItem(store, {
    tableName: 'records',
    item: { pk: { S: 'p1' }, sk: { S: 'c' }, n: { N: '10' }, status: { S: 'shipped' } },
  });
  await putItem(store, {
    tableName: 'records',
    item: {
      pk: { S: 'p1' }, sk: { S: 'd' }, n: { N: '20' }, status: { S: 'cancelled' },
      optional: { S: 'present' },
    },
  });
  // Second partition — needed for cross-partition OR scan tests.
  await putItem(store, {
    tableName: 'records',
    item: { pk: { S: 'p2' }, sk: { S: 'x' }, n: { N: '3' }, status: { S: 'active' } },
  });
  await putItem(store, {
    tableName: 'records',
    item: { pk: { S: 'p2' }, sk: { S: 'y' }, n: { N: '8' }, status: { S: 'shipped' } },
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ── V1 parity: representative v1 cases re-run under v2 ───────────────────────
// ─────────────────────────────────────────────────────────────────────────────

describe('v2 parses all v1 constructs unchanged', () => {
  it('point read (pk + sk equality)', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND sk = 'a'`,
    });
    expect(out.Items).toHaveLength(1);
    expect(out.Items![0].status?.S).toBe('active');
  });

  it('hash-key-only query', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1'`,
    });
    expect(out.Items).toHaveLength(4);
  });

  it('comparison operator <', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n < 10`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b']);
  });

  it('BETWEEN x AND y', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND n BETWEEN 5 AND 15`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });

  it('IN with multiple values', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND status IN ('active', 'cancelled')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'd']);
  });

  it('BEGINS_WITH function', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND BEGINS_WITH(status, 'ship')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });

  it('attribute_exists', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND attribute_exists(optional)`,
    });
    expect(out.Items?.map(i => i.sk?.S)).toEqual(['d']);
  });

  it('attribute_not_exists', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND attribute_not_exists(optional)`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b', 'c']);
  });

  it('parameterized query', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = ? AND n BETWEEN ? AND ?`,
      Parameters: [{ S: 'p1' }, { N: '5' }, { N: '15' }],
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['b', 'c']);
  });

  it('UPDATE SET', () => {
    executeStatement(store, {
      Statement: `UPDATE "records" SET status = 'archived' WHERE pk = 'p1' AND sk = 'd'`,
    });
    const item = store.get('records', { pk: { S: 'p1' }, sk: { S: 'd' } });
    expect(item?.status?.S).toBe('archived');
  });

  it('UPDATE REMOVE', () => {
    executeStatement(store, {
      Statement: `UPDATE "records" REMOVE optional WHERE pk = 'p1' AND sk = 'd'`,
    });
    const item = store.get('records', { pk: { S: 'p1' }, sk: { S: 'd' } });
    expect(item?.optional).toBeUndefined();
    expect(item?.status?.S).toBe('cancelled');
  });

  it('DELETE', () => {
    executeStatement(store, {
      Statement: `DELETE FROM "records" WHERE pk = 'p1' AND sk = 'a'`,
    });
    const item = store.get('records', { pk: { S: 'p1' }, sk: { S: 'a' } });
    expect(item).toBeUndefined();
  });

  it('INSERT with inline literal', () => {
    executeStatement(store, {
      Statement: `INSERT INTO "records" VALUE {'pk': 'p1', 'sk': 'z', 'status': 'new'}`,
    });
    const item = store.get('records', { pk: { S: 'p1' }, sk: { S: 'z' } });
    expect(item?.status?.S).toBe('new');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ── New v2 features ───────────────────────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

describe('v2: OR in WHERE', () => {
  it('pk = p1 AND (status = active OR status = shipped)', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND (status = 'active' OR status = 'shipped')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b', 'c']);
  });

  it('status = active OR status = cancelled (no outer pk filter — full scan)', () => {
    // No hash-key filter — must scan both partitions.
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE status = 'active' OR status = 'cancelled'`,
    });
    const sks = out.Items?.map(i => i.sk?.S).sort();
    expect(sks).toEqual(['a', 'd', 'x']); // p1:a (active), p1:d (cancelled), p2:x (active)
  });

  it('OR binds looser than AND: a=1 AND b=2 OR c=3', () => {
    // Parsed as (a=1 AND b=2) OR (c=3).
    // pk=p1 AND sk=a => first branch matches item 'a'.
    // sk=b => second branch matches items with sk='b' anywhere.
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND sk = 'a' OR sk = 'b'`,
    });
    // Should include p1:a (via first branch) and p1:b, p2:... no sk=b on p2
    const sks = out.Items?.map(i => i.sk?.S).sort();
    expect(sks).toContain('a');
    expect(sks).toContain('b');
  });
});

describe('v2: NOT in WHERE', () => {
  it('pk = p1 AND NOT status = cancelled', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND NOT status = 'cancelled'`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b', 'c']);
  });

  it('pk = p1 AND NOT (status = shipped)', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND NOT (status = 'shipped')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'd']);
  });
});

describe('v2: nested parentheses', () => {
  it('(a AND b) OR (c AND d)', () => {
    // (pk=p1 AND sk=a) OR (pk=p1 AND sk=d)
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE (pk = 'p1' AND sk = 'a') OR (pk = 'p1' AND sk = 'd')`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'd']);
  });

  it('deeply nested parens: ((pk = p1 AND n > 5))', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE ((pk = 'p1' AND n > 5))`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['c', 'd']);
  });
});

describe('v2: OR with BETWEEN', () => {
  it('pk = p1 AND (n BETWEEN 1 AND 5 OR n BETWEEN 10 AND 15)', () => {
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' AND (n BETWEEN 1 AND 5 OR n BETWEEN 10 AND 15)`,
    });
    expect(out.Items?.map(i => i.sk?.S).sort()).toEqual(['a', 'b', 'c']);
  });
});

describe('v2: OR forces scan', () => {
  it("pk = 'p1' OR pk = 'p2' — scan-and-filter, not two point reads", () => {
    // The WHERE has an OR at root level — no point-read shortcut.
    // Both partitions should be returned.
    const out = executeStatement(store, {
      Statement: `SELECT * FROM "records" WHERE pk = 'p1' OR pk = 'p2'`,
    });
    const pks = [...new Set(out.Items?.map(i => i.pk?.S))].sort();
    expect(pks).toEqual(['p1', 'p2']);
    // All 6 seeded items must be returned.
    expect(out.Items).toHaveLength(6);
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ── RETURNING clause ─────────────────────────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

describe('v2: RETURNING on UPDATE', () => {
  it('RETURNING ALL OLD returns the pre-update image', () => {
    const out = executeStatement(store, {
      Statement: `UPDATE "records" SET status = 'archived' WHERE pk = 'p1' AND sk = 'a' RETURNING ALL OLD`,
    });
    expect(out.Items).toHaveLength(1);
    expect(out.Items![0].status?.S).toBe('active'); // old value
  });

  it('RETURNING ALL NEW returns the post-update image', () => {
    const out = executeStatement(store, {
      Statement: `UPDATE "records" SET status = 'archived' WHERE pk = 'p1' AND sk = 'a' RETURNING ALL NEW`,
    });
    expect(out.Items).toHaveLength(1);
    expect(out.Items![0].status?.S).toBe('archived'); // new value
  });

  it('no RETURNING returns no Items', () => {
    const out = executeStatement(store, {
      Statement: `UPDATE "records" SET status = 'archived' WHERE pk = 'p1' AND sk = 'a'`,
    });
    expect(out.Items).toBeUndefined();
  });
});

describe('v2: RETURNING on DELETE', () => {
  it('RETURNING ALL OLD returns the deleted item', () => {
    const out = executeStatement(store, {
      Statement: `DELETE FROM "records" WHERE pk = 'p1' AND sk = 'a' RETURNING ALL OLD`,
    });
    expect(out.Items).toHaveLength(1);
    expect(out.Items![0].status?.S).toBe('active');
    // Item is actually gone now.
    expect(store.get('records', { pk: { S: 'p1' }, sk: { S: 'a' } })).toBeUndefined();
  });

  it('RETURNING ALL NEW on DELETE rejects with ValidationException', () => {
    expect(() =>
      executeStatement(store, {
        Statement: `DELETE FROM "records" WHERE pk = 'p1' AND sk = 'a' RETURNING ALL NEW`,
      }),
    ).toThrow('DELETE statements can only RETURN ALL OLD');
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// ── INSERT VALUE ? with M-type parameter ─────────────────────────────────────
// ─────────────────────────────────────────────────────────────────────────────

describe('v2: INSERT VALUE ? with M-type parameter', () => {
  it('inserts a full item from an M-type parameter', () => {
    executeStatement(store, {
      Statement: `INSERT INTO "records" VALUE ?`,
      Parameters: [
        {
          M: {
            pk: { S: 'p9' },
            sk: { S: 'z' },
            status: { S: 'paraminserted' },
          },
        },
      ],
    });
    const item = store.get('records', { pk: { S: 'p9' }, sk: { S: 'z' } });
    expect(item).toBeDefined();
    expect(item?.status?.S).toBe('paraminserted');
  });

  it('rejects non-M parameters for INSERT VALUE ?', () => {
    expect(() =>
      executeStatement(store, {
        Statement: `INSERT INTO "records" VALUE ?`,
        Parameters: [{ S: 'not-a-map' }],
      }),
    ).toThrow('INSERT VALUE ? parameter must be of type M (map)');
  });
});
