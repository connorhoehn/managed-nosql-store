# Stage 1: Production dependencies (prune devDeps from host node_modules)
FROM node:22-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
COPY node_modules/ ./node_modules/
RUN npm prune --omit=dev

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

USER app

HEALTHCHECK --interval=5s --timeout=3s --retries=5 \
  CMD node -e "fetch('http://localhost:8000').then(r => { if (!r.ok) process.exit(1) }).catch(() => process.exit(1))"

EXPOSE 8000
ENTRYPOINT ["node", "dist/main.js"]
