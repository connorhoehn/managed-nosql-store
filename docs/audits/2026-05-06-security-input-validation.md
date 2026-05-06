# Security & Input Validation Audit — 2026-05-06

**Scope.** Pre-v0.1.0 read-only audit of the HTTP layer, expression parsers,
operations layer, streams, transactions, and cluster RPCs against the AWS
DynamoDB wire-protocol contract that drop-in clients (`amazon/dynamodb-local`
replacements) will exercise.

**Threat model.** Local-network or co-tenant clients sending crafted
DynamoDB JSON (`X-Amz-Json-1.0`) requests; cluster peers connected via TCP.
Authentication is out of scope for v0.1.0 (no SigV4, no peer mTLS) but
**graceful degradation** under malicious input is in scope: malformed
input must yield a `4xx` `ValidationException` / `SerializationException`,
**never** an unhandled exception, OOM, infinite loop, or prototype
pollution.

**Reference behavior.** AWS DDB documents these hard limits:

| Limit                                | Value                |
| ------------------------------------ | -------------------- |
| TableName regex                      | `[a-zA-Z0-9_.-]{3,255}` |
| Attribute name length                | 64 KB (UTF-8 bytes)  |
| ExpressionAttributeNames per request | 100                  |
| Expression string length             | 4 KB                 |
| Document path nesting                | 32 levels            |
| Item size                            | 400 KB               |
| BatchWriteItem requests              | 25                   |
| BatchGetItem keys                    | 100                  |
| TransactWriteItems items             | 100                  |
| TransactWriteItems payload           | 4 MB                 |
| Query/Scan `Limit`                   | positive 32-bit int  |
| GetRecords `Limit`                   | 1 ≤ N ≤ 1000         |
| HTTP request size                    | 1 MB (DDB API GW cap)|

---

## Findings summary

| Severity | Count |
| -------- | ----- |
| Critical | 2     |
| High     | 6     |
| Medium   | 7     |
| Low      | 4     |
| Info     | 3     |
| **Total**| **22**|

---

## CRITICAL

### C-1 — No request body size limit; trivial OOM via single POST

- **Where.** `src/server/HttpServer.ts:134-137`, `src/cluster/raft/RaftClusterServer.ts:185-188`
- **Issue.** Both servers accumulate the entire request body into a single JS
  string (`raw += chunk`) with **no upper bound** and no `Content-Length`
  rejection. A single client can send a multi-GB POST and force the Node
  process to allocate until V8 aborts (or until the OOM killer fires).
  `BackpressureController` only gates concurrency — it does not cap per-request
  bytes. The throttle releases only on `req.end`/`res.close`, so a slow attacker
  can also tie up admission slots indefinitely (slow-loris).
- **Impact.** Single-request DoS. With default `BACKPRESSURE_MAX_INFLIGHT=1024`
  and no body cap, a coordinated peer can pin gigabytes of heap.
- **Fix.** Enforce a configurable max body size (DDB's documented cap is 1 MB;
  16 MB is a safe upper bound for clients streaming the largest possible
  `BatchWriteItem`). Compare `Content-Length` header up-front; on `data`
  events also accumulate `received += chunk.length` and abort the connection
  with `413 Payload Too Large` past the limit. Add a header-and-body
  read timeout (suggest 10 s) so slow-loris cannot occupy slots forever.
- **DDB ref.** AWS DDB rejects requests > 1 MB at the API gateway with
  `413`/`InvalidPayload` before the service ever sees them.

### C-2 — Inter-node Raft TCP transport is unauthenticated and unencrypted

- **Where.** `src/cluster/raft/RaftNetworkTransport.ts:59-67`,
  `src/cluster/raft/RaftClusterServer.ts:107-112`
- **Issue.** `buildTcpTransportConfig` constructs a plain `tcp` adapter with
  no `tls`, `mTLS`, shared-secret, or token field. Any host that can reach
  `CLUSTER_PORT` (default `9000`, bound to `0.0.0.0` by default in
  `httpHost ?? '0.0.0.0'` and the docs) can:
  - Inject `AppendEntries` to mutate the state machine.
  - Initiate `RequestVote` to seize leadership and reorder/erase log entries.
  - Read `InstallSnapshot` to exfiltrate the entire dataset.
  No code path in `src/cluster/**` references `auth`, `secret`, `token`, `tls`,
  or `mTLS` (verified via grep). The trust assumption is implicit and
  undocumented in user-facing docs.
- **Impact.** Full data confidentiality and integrity loss in any deployment
  where cluster peers cross a trust boundary (cloud VPC + bastion, K8s pod
  network without NetworkPolicy, multi-tenant clusters).
- **Fix.** Document loudly in README that v0.1.0 requires the cluster network
  to be a fully trusted L2/L3 segment (not just "private"). Add an
  `ANNOUNCE_BIND=127.0.0.1` example. Track follow-up to add mTLS via
  distributed-core's transport hooks (or a sidecar proxy like spire/linkerd)
  before any non-trusted-network deployment is supported.
- **DDB ref.** N/A — DynamoDB is a managed service; clients never see the
  inter-node fabric. This is a managed-store-specific risk.

---

## HIGH

### H-1 — No expression length limit; quadratic regex sinks

- **Where.** `src/expressions/condition.ts:6-41` (tokenize),
  `src/expressions/update.ts:33-47, 88-100`,
  `src/expressions/key-condition.ts:88` (`/^([^\s<>=!]+)\s*(=|<>|<=|>=|<|>)\s*(:[\w]+)$/`)
- **Issue.** No expression has a length cap. `tokenize` is `O(n)` but
  `applyUpdateExpression`'s `addMatch = raw.match(/^(.+?)\s*\+\s*(.+)$/)` and
  `subMatch = raw.match(/^(.+?)\s*-\s*(.+)$/)` use lazy + greedy quantifiers
  on attacker-controlled text. The lazy-then-greedy pattern with overlapping
  alternatives is a known ReDoS shape (catastrophic backtracking on inputs
  like `aaaa…aaaa+` and `aaaa…aaaa-`).
  An attacker can submit a 10 MB `UpdateExpression` (no body cap, see C-1)
  full of `+` / `-` characters and pin a CPU core for seconds-to-minutes.
- **Impact.** Single request consumes 100 % CPU; the event loop is blocked,
  so unrelated requests time out. Combined with C-1, scales linearly.
- **Fix.** Reject any expression > 4 KB up-front (DDB hard limit).
  Replace the `+` / `-` regexes with a single-pass character scan that finds
  the first top-level operator outside parens.
- **DDB ref.** DDB enforces 4 KB expression length; longer expressions get
  `ValidationException: Expression length exceeded`.

### H-2 — Recursive descent parser has no depth limit (stack overflow)

- **Where.** `src/expressions/condition.ts:87-101` (`parseOr`/`parseAnd`/`parseNot`)
- **Issue.** `parseNot` recurses on itself for unary `NOT`, and `parsePrimary`
  recurses into `parseOr` on `(`. With no depth bound, an expression like
  `((((((... 10000x ...))))))` blows the JS stack. `parseNot` (`return
  !this.parseNot()`) means `NOT NOT NOT … NOT x` is similarly unbounded.
  V8's default stack is ~10–15 K frames — easily reachable inside a 4 KB
  string, and trivially reachable with no length cap.
- **Impact.** `RangeError: Maximum call stack size exceeded` propagates as
  a 500 `InternalServerError` (`mapError` default branch in
  `src/server/handlers.ts:38`), which leaks the stack trace via `String(err)`
  and does **not** drain the throttle on the early-throw path before
  `release()` (the `try/finally` does cover this, but adjacent code in
  `applyTransactUpdate` / `transactWriteItems` does not).
- **Fix.** Track recursion depth in the parser, throw `ValidationException`
  past 32 levels (DDB limit). Cap `(` depth in `tokenize` similarly.
- **DDB ref.** DDB returns `ValidationException: Document path level exceeds
  maximum: 32`.

### H-3 — Prototype-pollution sink in expression placeholder/name resolution

- **Where.** `src/expressions/condition.ts:43-46, 48-52`,
  `src/expressions/update.ts:4-13`, `src/operations/get-item.ts:33-43`,
  `src/operations/query.ts:142-152`, `src/operations/scan.ts:96-106`,
  `src/operations/transact.ts:192-202`
- **Issue.** `resolveName` and `resolveValue` do raw bracket-lookups on
  attacker-controlled `ExpressionAttributeNames` / `ExpressionAttributeValues`
  objects: `ctx.expressionAttributeNames?.[name]`. If a client sends
  `{ "ExpressionAttributeNames": { "__proto__": "constructor" } }` and a
  later expression resolves `#__proto__`, the lookup returns the prototype
  chain. More dangerous: `getAttrByPath` in `condition.ts:54-62` and the
  `projectItem` helpers do `item[parts[0]]` and `result[resolved] = ...` on
  an `Item` that is `{ ...item }` — a `__proto__` attribute name flows
  through `applyUpdateExpression` (`item[attrName] = …`) and lands as an
  `Object.prototype` mutation if the underlying object is not a null-prototype
  map.
  Items are stored as plain `{}` objects (`SyncKV` uses `Map` for the outer
  shell but values are plain objects), so `item['__proto__'] = { N: '1' }`
  in `applySet` (`src/expressions/update.ts:67`) reassigns the prototype.
- **Impact.** Cross-request global pollution. After one malicious `UpdateItem`,
  every JS object in the process inherits the poisoned property. Subsequent
  `condition_exists(#x)` and `if_not_exists` checks lie about reality;
  AuthN/AuthZ checks elsewhere become exploitable.
- **Fix.** Reject attribute names matching `__proto__|prototype|constructor`
  in both `ExpressionAttributeNames` validation and in raw attribute paths.
  Use `Object.create(null)` for `Item` and `result` allocations in
  expression evaluators / projection helpers, or `Map`. Use
  `Object.hasOwn(obj, key)` before reads.
- **DDB ref.** DDB's attribute names are arbitrary UTF-8 but the wire format
  validates them server-side; DDB has no JS prototype concept, so this is a
  Node-port-specific bug.

### H-4 — `JSON.parse` has no max-depth / max-keys protection

- **Where.** `src/server/HttpServer.ts:142-143`,
  `src/cluster/raft/RaftClusterServer.ts:193-194`
- **Issue.** Native `JSON.parse` is recursive in V8 and accepts arbitrarily
  nested JSON. An attacker submits `{"a":{"a":{"a":...}}}` 50 K levels deep
  and crashes the parser with a `RangeError`, or submits an object with 10 M
  keys and pins memory. Combined with C-1, the body itself is unbounded.
- **Impact.** DoS by parser-level crash → `SerializationException` 400 (good)
  **or** by giant flat object → OOM (bad).
- **Fix.** After enforcing C-1's body size cap, also cap parsed JSON depth
  (DDB limit is 32 nested attribute levels — apply same to incoming JSON).
  Use a streaming parser (`stream-json`, `JSONStream`) or post-validate with
  a depth-walking visitor before handing to dispatch.
- **DDB ref.** DDB rejects nesting > 32 with
  `ValidationException: NESTED_ATTRIBUTE_LIMIT_EXCEEDED`.

### H-5 — `TableName` is never validated against DDB regex; never type-checked

- **Where.** `src/server/handlers.ts:44, 73, 84, 96, 110, 124, 142, 156,
  173, 178, 195, 211, 265, 276, 296, 341, 351`,
  `src/operations/create-table.ts:28-58`, `src/store/ItemStore.ts:165, 188`
- **Issue.** No file in `src/` enforces DDB's documented regex
  `[a-zA-Z0-9_.-]{3,255}` (verified via grep; no occurrence of the regex,
  `validateTableName`, `255`, etc.). Specifically:
  - `TableName` of `null`, `undefined`, `42`, `{}`, or a 10 MB string is
    accepted. The eventual `Map.get(undefined)` in `getTable` returns
    `undefined` → 400 `ResourceNotFoundException` (acceptable degrade) —
    but a `TableName` of `__proto__` may hit `Map`/object pollution sinks
    elsewhere.
  - `CreateTable` with `KeySchema=[]` throws `TypeError: Cannot read
    properties of undefined (reading 'AttributeName')` at `handlers.ts:46`
    → 500 `InternalServerError` (should be 400 `ValidationException`).
  - `CreateTable` with `KeySchema=null` throws `TypeError: Cannot read
    properties of null (reading 'find')` → 500.
- **Impact.** 500-class noise in metrics; harder client error handling;
  potential for confusion-attack chains.
- **Fix.** Add `validateTableName(name: unknown): asserts name is string`
  invoked at the top of every handler. Validate `KeySchema` is a non-empty
  array with at least one `HASH` entry before destructuring.
- **DDB ref.** Returns `ValidationException: Member must satisfy regular
  expression pattern: [a-zA-Z0-9_.-]+`.

### H-6 — TransactWriteItems 4 MB payload limit not enforced

- **Where.** `src/operations/transact.ts:54-62`
- **Issue.** Item count cap (100) is enforced; total payload size is not.
  HANDOFF flagged this. With C-1 absent, a single `TransactWriteItems` with
  100 items × 400 KB each is 40 MB and is happily processed in two phases
  (each phase iterates twice, doubling allocation pressure).
- **Impact.** Memory amplification (transient `~5x` of payload during the
  two-phase commit copy in `applyTransactUpdate`); request latency spikes.
- **Fix.** Sum `JSON.stringify(item).length` for each `Put`/`Update`/`Delete`
  request and reject past 4 MB with
  `ValidationException: Transaction request cannot include multiple
  operations on one item` shape, specifically
  `Transaction request size exceeds the maximum allowed size of 4194304`.
- **DDB ref.** AWS doc:
  *"The aggregate size of the items in the transaction cannot exceed 4 MB."*

### H-7 — `GetRecords` `Limit` is not validated; iterator may underflow position math

- **Where.** `src/operations/streams.ts:55-75`, `src/streams/StreamManager.ts:188-232`,
  `src/streams/ShardIteratorManager.ts:102-106`
- **Issue.**
  1. `Limit ?? 1000` is passed straight to `Math.min(_bufferLength, startIdx + limit)`.
     A negative `Limit` (`-1`) yields `end < startIdx`, the for-loop
     simply skips — but a `NaN` (e.g. `Limit: "abc"`) yields
     `Math.min(N, NaN) = NaN`, the loop condition `i < NaN` is false →
     0 records returned even if records exist (silent data loss for a
     misbehaving client). A massive `Limit` (`Number.MAX_SAFE_INTEGER`)
     causes `recordsToReturn` allocation up to buffer length (bounded) but
     a `BigInt`-ish JSON number could throw.
  2. `sequenceToPosition(sequenceNumber)` calls `parseInt(sequenceNumber, 10)`
     with no validation. `parseInt(undefined)` → `NaN`; `position = NaN` is
     stored on the iterator, and downstream `feed._indexOfSeqAtLeast(NaN)`
     behavior is undefined.
  3. `getShardIterator` rejects unknown `ShardIteratorType` (good) but does
     not validate `StreamArn`/`ShardId` types — `null` will pass through to
     `streams.get(null)` which returns `undefined` → ResourceNotFoundException
     (acceptable degrade), but `streamArn` of `{}` becomes `[object Object]`
     in error messages (info disclosure of internal stringification).
  4. Bare `ShardIterator` of arbitrary string is fine (it just misses the
     `Map`), but the error string includes the raw iterator —
     `ValidationException: 'Iterator expired or invalid'` is fine.
- **Impact.** Silent zero-result responses, confusing clients into infinite
  polling loops; `NaN` propagation pollutes downstream math.
- **Fix.** Validate `Limit` is a positive integer between 1 and 1000.
  Validate `SequenceNumber` matches `^\d{1,21}$` before `parseInt`.
  Type-check `StreamArn`/`ShardId` are non-empty strings.
- **DDB ref.** DDB Streams `GetRecords` rejects out-of-range `Limit` with
  `ValidationException: Limit must be between 1 and 1000`.

---

## MEDIUM

### M-1 — `X-Amz-Target` array-header crash

- **Where.** `src/server/HttpServer.ts:109-114`,
  `src/cluster/raft/RaftClusterServer.ts:165-170`
- **Issue.** `req.headers['x-amz-target'] as string | undefined` lies — Node
  returns a `string[]` if the client sends the header twice. The cast does
  not coerce. `target.split('.')` on an array throws `TypeError: target.split
  is not a function` → 500 `InternalServerError`.
- **Fix.** Coerce `Array.isArray(t) ? t[0] : t`, or reject with 400.
- **DDB ref.** DDB's API gateway treats duplicate headers as a 400 `MissingAction`/`InvalidAction`.

### M-2 — Unknown `X-Amz-Target` is acquired-then-released; metrics miss the op

- **Where.** `src/server/HttpServer.ts:120-132, 160-169`
- **Issue.** When `target` is unknown (e.g. `DynamoDB_20120810.RubyOnRails`),
  `tryAcquire` runs (consumes a slot), the body is read (no size cap, see
  C-1), `dispatch` returns 400 `UnknownOperationException`, but
  `TARGET_TO_OP[target]` is `undefined` so the request is invisible to
  `LocalMetrics`. An attacker can spam unknown targets to exhaust admission
  slots without showing up in dashboards.
- **Fix.** Reject unknown targets at header-parse time (before
  `tryAcquire`); record an `unknown_target` counter.

### M-3 — `JSON.parse` errors swallow the cause; client sees no detail

- **Where.** `src/server/HttpServer.ts:144-148`, `src/cluster/raft/RaftClusterServer.ts:195-199`
- **Issue.** Bare `catch {}` discards the parse error. Clients debugging
  sigv4 / wire-format mistakes get a generic 400 with no detail. Compare
  DDB's `SerializationException: Unexpected character (',') ... at line 1
  column 17`.
- **Fix.** Catch `err` and include `err.message` (sanitized) in the
  response message field.

### M-4 — `condition.ts` always-undefined check on `<>` operator parsing

- **Where.** `src/expressions/condition.ts:26-29`
- **Issue.** The condition `if (/[<>!]/.test(expr[i]) || (expr[i] === '<'
  && expr[i + 1] === '>'))` — the second clause is unreachable because the
  first already matches `<`. Functionally equivalent to `/[<>!]/.test(...)`.
  Not a security bug but indicates the regex ordering was guessed; review
  for similar mistakes elsewhere.
- **Fix.** Simplify and add unit tests for `<>`, `<=`, `>=`.

### M-5 — `applyUpdateExpression` regex matches across SET clauses

- **Where.** `src/expressions/update.ts:73, 80, 88, 94`
- **Issue.** The arithmetic / `if_not_exists` / `list_append` regexes are
  applied to the value half of each SET assignment after `splitOnCommas`.
  But `splitOnCommas` only respects `()` depth — quoted strings, set/list
  literals (`{ "S": "a,b" }`) cannot appear as raw expression literals
  (DDB requires `:placeholders`), so this is currently safe — but adding
  literal value support later would break it silently. Worth a comment
  pinning the assumption.

### M-6 — Negative `Limit` accepted in Query / Scan

- **Where.** `src/operations/query.ts:98-102`, `src/operations/scan.ts:78-82`
- **Issue.** `if (limit !== undefined && candidates.length > limit)` —
  `Limit: -1` is `undefined !== undefined` true and
  `candidates.length > -1` true → `slice(0, -1)` returns all but the last
  element (silent data loss). `Limit: 0` returns 0 items but no
  `LastEvaluatedKey` → infinite-loop client.
- **Fix.** Validate `Limit` is a positive integer ≤ 1 MB / item-size at the
  handler boundary.
- **DDB ref.** `ValidationException: 1 validation error detected: Value 'X'
  at 'limit' failed to satisfy constraint: Member must have value greater
  than or equal to 1`.

### M-7 — Dashboard route serves arbitrary HTML via path traversal in
candidate list

- **Where.** `src/server/HttpServer.ts:185-200`
- **Issue.** `path.join(__dirname, '../../ops/dashboard.html')` — the
  candidates are static, so this is currently safe. But `serveDashboard` is
  on the `GET /dashboard` path with no auth and reads from the filesystem
  synchronously; a future refactor that derives the path from `req.url` would
  be a directory-traversal sink. Worth a comment + a unit test asserting
  only the two known paths are accepted.

---

## LOW

### L-1 — `mapError` 500 default leaks stack via `String(err)`

- **Where.** `src/server/handlers.ts:38`
- **Issue.** Unknown errors return `message: String(err)` — for a thrown
  `Error`, this is `"Error: <stack>"` only when `err.toString()` is custom,
  but most thrown values become `[object Object]` or `RangeError: Maximum
  call stack size exceeded` with no stack. Still, leaking `RangeError`
  internal detail is mild info disclosure.
- **Fix.** Log the full error server-side; return generic
  `"Internal server error"` to client.

### L-2 — `clientRequestToken` accepted but ignored without validation

- **Where.** `src/operations/transact.ts:51, 259`
- **Issue.** Token is accepted as `any`, never validated for length (DDB
  caps at 36 chars). Silent acceptance allows clients to rely on
  idempotency that doesn't exist.
- **Fix.** Validate format and at least log a warning that idempotency is
  not implemented.

### L-3 — `enabledFlag.toLowerCase()` on `BACKPRESSURE_ENABLED` crashes if value
is non-string

- **Where.** `src/server/RequestThrottle.ts:55-58`
- **Issue.** Reading `process.env.X` always yields `string | undefined`, so
  this is currently safe. Note for future-proofing only.

### L-4 — Cluster `httpHost` defaults to `0.0.0.0`

- **Where.** `src/cluster/raft/RaftClusterServer.ts:87`
- **Issue.** Standalone `HttpServer` defaults to `127.0.0.1` (good); the
  cluster variant binds publicly by default. Combined with C-2's
  unauthenticated TCP, this is a defense-in-depth gap on misconfigured
  hosts.
- **Fix.** Default to `127.0.0.1` and require explicit opt-in for
  `0.0.0.0`. Add a startup log: `WARN: HTTP API listening on 0.0.0.0
  without authentication`.

---

## INFO

### I-1 — Item size limit enforced (good)

- **Where.** `src/operations/put-item.ts:35-42`
- **Notes.** 400 KB cap matches DDB. Validated for both sync and async
  paths. Confirmed test `E1` references it.

### I-2 — Batch operation count limits enforced (good)

- **Where.** `src/operations/batch.ts:32-36, 79-83`,
  `src/operations/transact.ts:58-62`
- **Notes.** 100 / 25 / 100 caps for BatchGetItem, BatchWriteItem,
  TransactWriteItems are present and match DDB.

### I-3 — `RequestThrottle` correctly drains body on rejection

- **Where.** `src/server/HttpServer.ts:130`
- **Notes.** `req.resume()` on the rejection path is the correct Node
  idiom to allow socket reuse without buffering the rejected body. Good.

---

## Recommended fix order

1. **C-1** (body size cap + read timeout) — single patch, blocks the worst
   DoS and is a prereq for honest enforcement of H-1, H-4, H-6.
2. **H-3** (prototype pollution) — small change with broad impact;
   `Object.create(null)` for items + denylist.
3. **H-1, H-2, H-4** (expression length + parser depth + JSON depth) —
   one validation pass before dispatch.
4. **H-5** (TableName + KeySchema validation) — eliminates the 500-class
   noise in metrics.
5. **H-6, H-7, M-6** (transaction payload + GetRecords/Query/Scan Limit
   validation) — straightforward boundary checks.
6. **C-2** (cluster transport trust) — at minimum, document the trust
   assumption in the README before tagging v0.1.0.
7. Remaining medium / low items as polish.
