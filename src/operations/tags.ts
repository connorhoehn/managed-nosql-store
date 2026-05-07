/**
 * DynamoDB resource tagging operations: TagResource, UntagResource,
 * ListTagsOfResource.
 *
 * Tags are per-table metadata addressed via a fully-qualified ARN of the form:
 *
 *     arn:aws:dynamodb:<region>:<account-id>:table/<TableName>
 *
 * For this local implementation we accept any well-formed table ARN and key
 * off the trailing `table/<name>` segment. We deliberately do NOT validate
 * region or account-id (the `local` / `000000000000` placeholders are emitted
 * by us, but real-world IaC tools such as Terraform and CDK build ARNs from
 * configurable inputs and we want to remain permissive).
 *
 * DDB tagging spec, enforced here as `ValidationException`:
 *   - max 50 tags per resource
 *   - tag key: 1..128 unicode chars (cannot be empty)
 *   - tag value: 0..256 unicode chars (empty allowed per DDB; we follow that)
 *   - keys are unique per resource (write-overwrites)
 *   - `ListTagsOfResource` paginates at 10 tags/page (DDB default)
 */
import { ItemStore } from '../store/ItemStore';
import { ValidationException, ResourceNotFoundException } from '../errors';

const MAX_TAGS_PER_TABLE = 50;
const TAG_KEY_MAX_LEN = 128;
const TAG_VALUE_MAX_LEN = 256;
const LIST_TAGS_PAGE_SIZE = 10;

/**
 * Parse a DDB table ARN and return the table name. Throws
 * `ValidationException` for any deviation from the documented shape.
 *
 * Accepted shape: `arn:aws:dynamodb:<region>:<account>:table/<name>`. We
 * intentionally tolerate any region or 12-digit account placeholder; the
 * critical bit is that the resource segment is `table/<name>`. Sub-resources
 * (e.g. `.../stream/...`, `.../index/...`) are rejected because TagResource
 * applies to the table only.
 */
export function parseTableArn(arn: unknown): string {
  if (typeof arn !== 'string' || arn.length === 0) {
    throw new ValidationException('ResourceArn must be a non-empty string');
  }
  // Format: arn:aws:dynamodb:<region>:<account>:table/<name>
  // Split on `:` — exactly 6 segments, the last of which is `table/<name>`.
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
    // Sub-resources (`table/foo/stream/...`) and bare `table/` are rejected;
    // tags apply to the table itself only.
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

/**
 * TagResource — add or overwrite tags on a table. Returns `{}` on success
 * (DDB does not return the updated tag set; callers must call
 * `ListTagsOfResource` to read back).
 */
export function tagResource(
  store: ItemStore,
  body: Record<string, unknown>,
): object {
  const tableName = parseTableArn((body as any).ResourceArn);
  const tags = (body as any).Tags;
  if (!Array.isArray(tags)) {
    throw new ValidationException('Tags must be an array of {Key, Value} objects');
  }

  // Pre-flight: validate every entry BEFORE mutating the store. DDB's wire
  // contract is all-or-nothing within a single TagResource call, so a bad
  // entry at index 5 must not leave entries 0..4 applied.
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

  // Verify the table exists before counting against the cap. `listTags`
  // throws `ResourceNotFoundException` if not — bubble it through.
  const existing = store.listTags(tableName);
  const existingKeys = new Set(existing.map(([k]) => k));
  // Count how many net-new keys this call would add. Overwrites of existing
  // keys do not count against the 50-tag cap.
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

/**
 * UntagResource — remove tags by key. Unknown keys are silently ignored
 * (matches DDB behaviour). Returns `{}`.
 */
export function untagResource(
  store: ItemStore,
  body: Record<string, unknown>,
): object {
  const tableName = parseTableArn((body as any).ResourceArn);
  const tagKeys = (body as any).TagKeys;
  if (!Array.isArray(tagKeys)) {
    throw new ValidationException('TagKeys must be an array of strings');
  }
  // Validate shape pre-mutation, like TagResource.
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

/**
 * ListTagsOfResource — return up to 10 tags/page; pagination via opaque
 * `NextToken` (we use the offset as a string for simplicity — clients are
 * expected to round-trip the token verbatim).
 */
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
      // DDB returns an opaque token; an invalid one is a ValidationException.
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

// Exported for tests that want to assert the upper bounds without
// duplicating magic numbers.
export const TAG_LIMITS = {
  MAX_TAGS_PER_TABLE,
  TAG_KEY_MAX_LEN,
  TAG_VALUE_MAX_LEN,
  LIST_TAGS_PAGE_SIZE,
};

// Re-export error types so tests don't need their own import.
export { ResourceNotFoundException };
