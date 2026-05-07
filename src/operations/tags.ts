/**
 * DynamoDB resource tagging operations: TagResource, UntagResource,
 * ListTagsOfResource.
 */
import { ItemStore } from '../store/ItemStore';
import { ValidationException, ResourceNotFoundException } from '../errors';

const MAX_TAGS_PER_TABLE = 50;
const TAG_KEY_MAX_LEN = 128;
const TAG_VALUE_MAX_LEN = 256;
const LIST_TAGS_PAGE_SIZE = 10;

export function parseTableArn(arn: unknown): string {
  if (typeof arn !== 'string' || arn.length === 0) {
    throw new ValidationException('ResourceArn must be a non-empty string');
  }
  const parts = arn.split(':');
  if (parts.length !== 6) {
    throw new ValidationException(
      `ResourceArn "${arn}" is not a valid DynamoDB table ARN`,
    );
  }
  const [scheme, partition, service, , , resource] = parts;
  if (scheme !== 'arn' || partition !== 'aws' || service !== 'dynamodb') {
    throw new ValidationException(
      `ResourceArn "${arn}" is not a valid DynamoDB table ARN`,
    );
  }
  if (!resource.startsWith('table/')) {
    throw new ValidationException(
      `ResourceArn "${arn}" must reference a table resource (got "${resource}")`,
    );
  }
  const tableName = resource.slice('table/'.length);
  if (tableName.length === 0 || tableName.includes('/')) {
    throw new ValidationException(
      `ResourceArn "${arn}" must be of the form arn:aws:dynamodb:<region>:<account>:table/<TableName>`,
    );
  }
  return tableName;
}

function validateTagKey(key: unknown, idx: number): asserts key is string {
  if (typeof key !== 'string') {
    throw new ValidationException(`Tags[${idx}].Key must be a string`);
  }
  if (key.length === 0) {
    throw new ValidationException(`Tags[${idx}].Key cannot be empty`);
  }
  if (key.length > TAG_KEY_MAX_LEN) {
    throw new ValidationException(
      `Tags[${idx}].Key length (${key.length}) exceeds maximum of ${TAG_KEY_MAX_LEN}`,
    );
  }
}

function validateTagValue(value: unknown, idx: number): asserts value is string {
  if (typeof value !== 'string') {
    throw new ValidationException(`Tags[${idx}].Value must be a string`);
  }
  if (value.length > TAG_VALUE_MAX_LEN) {
    throw new ValidationException(
      `Tags[${idx}].Value length (${value.length}) exceeds maximum of ${TAG_VALUE_MAX_LEN}`,
    );
  }
}

export function tagResource(
  store: ItemStore,
  body: Record<string, unknown>,
): object {
  const tableName = parseTableArn((body as any).ResourceArn);
  const tags = (body as any).Tags;
  if (!Array.isArray(tags)) {
    throw new ValidationException('Tags must be an array of {Key, Value} objects');
  }

  const normalized: Array<[string, string]> = [];
  for (let i = 0; i < tags.length; i++) {
    const t = tags[i];
    if (!t || typeof t !== 'object' || Array.isArray(t)) {
      throw new ValidationException(`Tags[${i}] must be an object with Key and Value`);
    }
    validateTagKey((t as any).Key, i);
    validateTagValue((t as any).Value, i);
    normalized.push([(t as any).Key, (t as any).Value]);
  }

  const existing = store.listTags(tableName);
  const existingKeys = new Set(existing.map(([k]) => k));
  const incomingKeys = new Set(normalized.map(([k]) => k));
  let netNew = 0;
  for (const k of incomingKeys) {
    if (!existingKeys.has(k)) netNew++;
  }
  if (existing.length + netNew > MAX_TAGS_PER_TABLE) {
    throw new ValidationException(
      `Tag count (${existing.length + netNew}) exceeds the maximum of ${MAX_TAGS_PER_TABLE} tags per resource`,
    );
  }

  for (const [k, v] of normalized) {
    store.addTag(tableName, k, v);
  }
  return {};
}

export function untagResource(
  store: ItemStore,
  body: Record<string, unknown>,
): object {
  const tableName = parseTableArn((body as any).ResourceArn);
  const tagKeys = (body as any).TagKeys;
  if (!Array.isArray(tagKeys)) {
    throw new ValidationException('TagKeys must be an array of strings');
  }
  for (let i = 0; i < tagKeys.length; i++) {
    const k = tagKeys[i];
    if (typeof k !== 'string') {
      throw new ValidationException(`TagKeys[${i}] must be a string`);
    }
    if (k.length === 0) {
      throw new ValidationException(`TagKeys[${i}] cannot be empty`);
    }
    if (k.length > TAG_KEY_MAX_LEN) {
      throw new ValidationException(
        `TagKeys[${i}] length (${k.length}) exceeds maximum of ${TAG_KEY_MAX_LEN}`,
      );
    }
  }
  // Trigger ResourceNotFoundException early if the table is gone.
  store.listTags(tableName);
  for (const k of tagKeys) {
    store.removeTag(tableName, k as string);
  }
  return {};
}

export function listTagsOfResource(
  store: ItemStore,
  body: Record<string, unknown>,
): object {
  const tableName = parseTableArn((body as any).ResourceArn);
  const allTags = store.listTags(tableName);

  let offset = 0;
  const rawToken = (body as any).NextToken;
  if (rawToken !== undefined && rawToken !== null) {
    if (typeof rawToken !== 'string') {
      throw new ValidationException('NextToken must be a string');
    }
    const parsed = Number(rawToken);
    if (!Number.isInteger(parsed) || parsed < 0 || parsed >= allTags.length) {
      throw new ValidationException(`NextToken "${rawToken}" is not a valid pagination cursor`);
    }
    offset = parsed;
  }

  const slice = allTags.slice(offset, offset + LIST_TAGS_PAGE_SIZE);
  const resp: Record<string, unknown> = {
    Tags: slice.map(([Key, Value]) => ({ Key, Value })),
  };
  const next = offset + slice.length;
  if (next < allTags.length) {
    resp.NextToken = String(next);
  }
  return resp;
}

export const TAG_LIMITS = {
  MAX_TAGS_PER_TABLE,
  TAG_KEY_MAX_LEN,
  TAG_VALUE_MAX_LEN,
  LIST_TAGS_PAGE_SIZE,
};

export { ResourceNotFoundException };
