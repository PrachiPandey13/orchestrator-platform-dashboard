# syntax=docker/dockerfile:1
# Build from repository root: docker build -f services/worker-service/Dockerfile .

FROM node:22-alpine AS deps
WORKDIR /repo
COPY packages/shared ./packages/shared
COPY services/worker-service ./services/worker-service
WORKDIR /repo/services/worker-service
RUN npm ci

FROM node:22-alpine AS build
WORKDIR /repo
COPY packages/shared ./packages/shared
COPY --from=deps /repo/services/worker-service/node_modules ./services/worker-service/node_modules
COPY services/worker-service ./services/worker-service
WORKDIR /repo/services/worker-service
RUN npm run build

FROM node:22-alpine AS production
RUN apk add --no-cache wget
WORKDIR /repo
COPY packages/shared/package.json ./packages/shared/
COPY --from=build /repo/packages/shared/dist ./packages/shared/dist
WORKDIR /repo/services/worker-service
COPY services/worker-service/package.json ./
COPY services/worker-service/package-lock.json* ./
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /repo/services/worker-service/dist ./dist
USER node
EXPOSE 9090
ENV HEALTH_HOST=0.0.0.0
ENV HEALTH_PORT=9090
CMD ["node", "dist/main.js"]
