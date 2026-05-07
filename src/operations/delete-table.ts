import { ItemStore } from '../store/ItemStore';
import { TableSchema } from '../types';

export interface DeleteTableInput {
  tableName: string;
}

export interface DeleteTableOutput {
  tableDescription: TableSchema & { tableStatus: 'DELETING' };
}

export function deleteTable(store: ItemStore, input: DeleteTableInput): DeleteTableOutput {
  const schema = store.describeTable(input.tableName);
  store.dropTags(input.tableName);
  store.deleteTable(input.tableName);
  return {
    tableDescription: { ...schema, tableStatus: 'DELETING' },
  };
}
