# syntax=docker/dockerfile:1
# Build from repository root: docker build -f services/api-gateway/Dockerfile .

FROM node:22-alpine AS deps
WORKDIR /repo
COPY packages/shared ./packages/shared
COPY services/api-gateway ./services/api-gateway
WORKDIR /repo/services/api-gateway
RUN npm ci

FROM node:22-alpine AS build
WORKDIR /repo
COPY packages/shared ./packages/shared
COPY --from=deps /repo/services/api-gateway/node_modules ./services/api-gateway/node_modules
COPY services/api-gateway ./services/api-gateway
WORKDIR /repo/services/api-gateway
RUN npm run build

FROM node:22-alpine AS production
RUN apk add --no-cache wget
WORKDIR /repo
COPY packages/shared ./packages/shared
COPY services/api-gateway/package.json services/api-gateway/package-lock.json* ./services/api-gateway/
COPY services/api-gateway/prisma ./services/api-gateway/prisma/
WORKDIR /repo/services/api-gateway
RUN npm ci --omit=dev \
  && npm install prisma@^6.7.0 --no-save \
  && npx prisma generate \
  && npm cache clean --force
COPY --from=build /repo/services/api-gateway/dist ./dist
COPY --from=build /repo/services/api-gateway/openapi ./openapi
EXPOSE 3000
USER node
CMD ["sh", "-c", "npx prisma migrate deploy && node dist/server.js"]
