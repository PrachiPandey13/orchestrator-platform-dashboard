# syntax=docker/dockerfile:1
# Build from repository root: docker build -f services/scheduler-service/Dockerfile .

FROM node:22-alpine AS deps
WORKDIR /repo
COPY packages/shared ./packages/shared
COPY services/api-gateway/prisma ./services/api-gateway/prisma
COPY services/scheduler-service ./services/scheduler-service
WORKDIR /repo/services/scheduler-service
RUN npm ci

FROM node:22-alpine AS build
WORKDIR /repo
COPY packages/shared ./packages/shared
COPY services/api-gateway/prisma ./services/api-gateway/prisma
COPY --from=deps /repo/services/scheduler-service/node_modules ./services/scheduler-service/node_modules
COPY services/scheduler-service ./services/scheduler-service
WORKDIR /repo/services/scheduler-service
RUN npm run build

FROM node:22-alpine AS production
RUN apk add --no-cache wget
WORKDIR /repo
COPY packages/shared/package.json ./packages/shared/
COPY --from=build /repo/packages/shared/dist ./packages/shared/dist
WORKDIR /repo/services/scheduler-service
COPY services/scheduler-service/package.json ./
COPY services/scheduler-service/package-lock.json* ./
COPY services/api-gateway/prisma ../api-gateway/prisma/
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /repo/services/scheduler-service/dist ./dist
COPY --from=build /repo/services/scheduler-service/node_modules/.prisma ./node_modules/.prisma
COPY --from=build /repo/services/scheduler-service/node_modules/@prisma/client ./node_modules/@prisma/client
COPY --from=build /repo/services/scheduler-service/openapi ./openapi
USER node
EXPOSE 3001
CMD ["node", "dist/server.js"]
