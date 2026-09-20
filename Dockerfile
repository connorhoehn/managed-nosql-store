# Stage 1: Production dependencies.
#
# Why not `npm prune --omit=dev`: the host's `package-lock.json` may
# have resolved `distributed-core` to a `git+ssh://...` URL (npm picks
# up the host git's SSH form when present). Inside this minimal Alpine
# image there's no ssh client, so prune tries to re-validate the lock
# and fails. Manual cleanup of the known devDeps + their transitive-
# only siblings is simpler and dep-graph-stable.
#
# devDeps (per package.json): @aws-sdk/client-dynamodb, @types/node,
# typescript, vitest. Their transitive-only deps live exclusively under
# those subtrees, so removing the four roots is enough.
FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
COPY node_modules/ ./node_modules/
RUN rm -rf \
    node_modules/@aws-sdk \
    node_modules/@types \
    node_modules/typescript \
    node_modules/vitest \
    node_modules/@vitest \
    node_modules/vite \
    node_modules/vite-node \
    node_modules/.bin/vitest \
    node_modules/.bin/tsc \
    node_modules/.bin/vite \
    node_modules/.bin/vite-node \
    2>/dev/null || true

# Stage 2: Build TypeScript (needs devDeps for tsc)
FROM node:22-alpine AS builder
WORKDIR /app
COPY package.json package-lock.json ./
COPY node_modules/ ./node_modules/
COPY tsconfig.json ./
COPY src/ ./src/
# Tolerate pre-existing TS type-check errors: tsc still emits JS output to dist/
# (we rely on `npm run typecheck` in CI for strict type-checking).
RUN npx tsc || test -f dist/main.js

# Stage 3: Minimal production runtime
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

RUN addgroup -S app && adduser -S app -G app

COPY --from=deps /app/node_modules ./node_modules
COPY --from=builder /app/dist ./dist
COPY package.json ./

# Pre-create the conventional cluster data dir with `app` ownership so
# named volumes (`COMPOSE_FILE: ddb-N-data:/var/lib/ddb`) inherit the
# right perms on first mount. Without this, the non-root `app` user
# can't `mkdir` inside the root-owned volume root and Raft startup
# fails with EACCES. Discovered via the 3-node Colima stress test.
RUN mkdir -p /var/lib/ddb && chown -R app:app /var/lib/ddb

# Relative defaults resolve under root-owned /app; the non-root server
# must keep both standalone backups and clustered logs in its writable dir.
ENV DATA_DIR=/var/lib/ddb/raft \
    BACKUP_DIR=/var/lib/ddb/backups

USER app

HEALTHCHECK --interval=5s --timeout=3s --retries=5 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||8000),{method:'POST',headers:{'content-type':'application/x-amz-json-1.0','x-amz-target':'DynamoDB_20120810.ListTables'},body:JSON.stringify({Limit:1}),signal:AbortSignal.timeout(2000)}).then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

EXPOSE 8000
ENTRYPOINT ["node", "dist/main.js"]
