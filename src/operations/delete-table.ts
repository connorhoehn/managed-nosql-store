import { ItemStore } from '../store/ItemStore';

export interface DeleteTableInput {
  tableName: string;
}

export function deleteTable(store: ItemStore, input: DeleteTableInput): void {
  store.deleteTable(input.tableName);
}
