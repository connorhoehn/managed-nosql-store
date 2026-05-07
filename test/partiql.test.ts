import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { executeStatement, batchExecuteStatement, executeTransaction } from '../src/operations/partiql';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
  createTable(store, {
    tableName: 'users',
    hashKey: { name: 'userId', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  putItem(store, {
    tableName: 'users',
    item: {
      userId: { S: 'u1' },
      sk: { S: 'profile' },
      name: { S: 'Alice' },
      age: { N: '30' },
    },
  });
  putItem(store, {
    tableName: 'users',
    item: {
      userId: { S: 'u1' },
      sk: { S: 'settings' },
      theme: { S: 'dark' },
    },
  });
  putItem(store, {
    tableName: 'users',
    item: {
      userId: { S: 'u2' },
      sk: { S: 'profile' },
      name: { S: 'Bob' },
      age: { N: '25' },
    },
  });
});

describe('PartiQL - ExecuteStatement', () => {
  describe('SELECT', () => {
    it('selects all columns from a point read', () => {
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'u1' AND sk = 'profile'`,
      });
      expect(out.Items).toHaveLength(1);
      expect(out.Items![0]['name']).toEqual({ S: 'Alice' });
      expect(out.Items![0]['age']).toEqual({ N: '30' });
    });

    it('selects specific columns', () => {
      const out = executeStatement(store, {
        Statement: `SELECT name FROM "users" WHERE userId = 'u1' AND sk = 'profile'`,
      });
      expect(out.Items).toHaveLength(1);
      expect(out.Items![0]['name']).toEqual({ S: 'Alice' });
      expect(out.Items![0]).not.toHaveProperty('age');
    });

    it('selects with hash key only (query)', () => {
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'u1'`,
      });
      expect(out.Items).toHaveLength(2);
    });

    it('returns empty for non-existent item', () => {
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'missing' AND sk = 'profile'`,
      });
      expect(out.Items).toHaveLength(0);
    });

    it('supports parameterized queries', () => {
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = ? AND sk = ?`,
        Parameters: [{ S: 'u1' }, { S: 'profile' }],
      });
      expect(out.Items).toHaveLength(1);
      expect(out.Items![0]['name']).toEqual({ S: 'Alice' });
    });

    it('selects with numeric value', () => {
      createTable(store, {
        tableName: 'nums',
        hashKey: { name: 'id', type: 'N' },
      });
      putItem(store, {
        tableName: 'nums',
        item: { id: { N: '42' }, val: { S: 'hello' } },
      });
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "nums" WHERE id = 42`,
      });
      expect(out.Items).toHaveLength(1);
      expect(out.Items![0]['val']).toEqual({ S: 'hello' });
    });
  });

  describe('INSERT', () => {
    it('inserts a new item', () => {
      executeStatement(store, {
        Statement: `INSERT INTO "users" value {'userId': 'u3', 'sk': 'profile', 'name': 'Charlie'}`,
      });
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'u3' AND sk = 'profile'`,
      });
      expect(out.Items).toHaveLength(1);
      expect(out.Items![0]['name']).toEqual({ S: 'Charlie' });
    });

    it('inserts with numeric values', () => {
      executeStatement(store, {
        Statement: `INSERT INTO "users" value {'userId': 'u4', 'sk': 'profile', 'age': 99}`,
      });
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'u4' AND sk = 'profile'`,
      });
      expect(out.Items).toHaveLength(1);
      expect(out.Items![0]['age']).toEqual({ N: '99' });
    });
  });

  describe('UPDATE', () => {
    it('updates an existing item', () => {
      executeStatement(store, {
        Statement: `UPDATE "users" SET name='Updated' WHERE userId='u1' AND sk='profile'`,
      });
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'u1' AND sk = 'profile'`,
      });
      expect(out.Items![0]['name']).toEqual({ S: 'Updated' });
    });

    it('updates multiple attributes', () => {
      executeStatement(store, {
        Statement: `UPDATE "users" SET name='NewName', age=40 WHERE userId='u2' AND sk='profile'`,
      });
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'u2' AND sk = 'profile'`,
      });
      expect(out.Items![0]['name']).toEqual({ S: 'NewName' });
      expect(out.Items![0]['age']).toEqual({ N: '40' });
    });
  });

  describe('DELETE', () => {
    it('deletes an existing item', () => {
      executeStatement(store, {
        Statement: `DELETE FROM "users" WHERE userId='u2' AND sk='profile'`,
      });
      const out = executeStatement(store, {
        Statement: `SELECT * FROM "users" WHERE userId = 'u2' AND sk = 'profile'`,
      });
      expect(out.Items).toHaveLength(0);
    });
  });
});

describe('PartiQL - BatchExecuteStatement', () => {
  it('executes multiple statements', () => {
    const out = batchExecuteStatement(store, {
      Statements: [
        { Statement: `SELECT * FROM "users" WHERE userId = 'u1' AND sk = 'profile'` },
        { Statement: `SELECT * FROM "users" WHERE userId = 'u2' AND sk = 'profile'` },
      ],
    });
    expect(out.Responses).toHaveLength(2);
    expect(out.Responses[0].Item!['name']).toEqual({ S: 'Alice' });
    expect(out.Responses[1].Item!['name']).toEqual({ S: 'Bob' });
  });

  it('reports errors for invalid statements', () => {
    const out = batchExecuteStatement(store, {
      Statements: [
        { Statement: `SELECT * FROM "nonexistent" WHERE id = 'x'` },
      ],
    });
    expect(out.Responses).toHaveLength(1);
    expect(out.Responses[0].Error).toBeDefined();
    expect(out.Responses[0].Error!.Code).toBe('ResourceNotFoundException');
  });
});

describe('PartiQL - ExecuteTransaction', () => {
  it('executes transactional statements', () => {
    const out = executeTransaction(store, {
      TransactStatements: [
        { Statement: `INSERT INTO "users" value {'userId': 'u5', 'sk': 'profile', 'name': 'Eve'}` },
        { Statement: `UPDATE "users" SET name='AliceUpdated' WHERE userId='u1' AND sk='profile'` },
      ],
    });
    expect(out.Responses).toHaveLength(2);

    // Verify the insert
    const check1 = executeStatement(store, {
      Statement: `SELECT * FROM "users" WHERE userId = 'u5' AND sk = 'profile'`,
    });
    expect(check1.Items).toHaveLength(1);
    expect(check1.Items![0]['name']).toEqual({ S: 'Eve' });

    // Verify the update
    const check2 = executeStatement(store, {
      Statement: `SELECT * FROM "users" WHERE userId = 'u1' AND sk = 'profile'`,
    });
    expect(check2.Items![0]['name']).toEqual({ S: 'AliceUpdated' });
  });
});
