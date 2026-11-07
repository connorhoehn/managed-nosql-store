# syntax=docker/dockerfile:1
# Build with --ssh default for the locked private distributed-core dependency.
# Install Linux dependencies inside the image; never copy host node_modules.
FROM node:22-alpine AS dependencies
RUN apk add --no-cache git openssh-client python3 make g++ \
    && mkdir -p -m 0700 /root/.ssh \
    && ssh-keyscan github.com >> /root/.ssh/known_hosts
ENV GIT_SSH_COMMAND="ssh -o ControlMaster=auto -o ControlPath=/tmp/gh-%r@%h:%p -o ControlPersist=600"
WORKDIR /app
COPY package.json package-lock.json ./
RUN --mount=type=ssh npm ci --no-audit --no-fund

FROM dependencies AS builder
COPY tsconfig.json ./
COPY src/ ./src/
RUN npm run build

FROM dependencies AS production-dependencies
RUN --mount=type=ssh npm prune --omit=dev --ignore-scripts --no-audit --no-fund

# Stage 3: Minimal production runtime
FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production

RUN addgroup -S app && adduser -S app -G app

COPY --from=production-dependencies /app/node_modules ./node_modules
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

# The server defaults to 127.0.0.1, which a published container port cannot
# reach. Inside the container bind every interface; decide who can reach it
# where the port is published (the compose examples publish on 127.0.0.1).
ENV HOST=0.0.0.0

USER app

HEALTHCHECK --interval=5s --timeout=3s --retries=5 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||8000),{method:'POST',headers:{'content-type':'application/x-amz-json-1.0','x-amz-target':'DynamoDB_20120810.ListTables'},body:JSON.stringify({Limit:1}),signal:AbortSignal.timeout(2000)}).then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

EXPOSE 8000
ENTRYPOINT ["node", "dist/main.js"]
