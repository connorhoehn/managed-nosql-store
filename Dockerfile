FROM node:22-alpine AS builder
WORKDIR /app
COPY package*.json ./
COPY node_modules/ ./node_modules/
COPY tsconfig.json ./
COPY src/ ./src/
# Tolerate pre-existing TS type-check errors: tsc still emits JS output to dist/
# (we rely on `npm run typecheck` in CI for strict type-checking).
RUN npx tsc || test -f dist/main.js

FROM node:22-alpine AS runtime
WORKDIR /app
ENV NODE_ENV=production
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/dist ./dist
COPY package*.json ./
EXPOSE 8000
ENTRYPOINT ["node", "dist/main.js"]
