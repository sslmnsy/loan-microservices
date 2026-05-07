FROM node:18-alpine AS builder
WORKDIR /app

COPY services/api-gateway/package*.json ./
RUN npm install

COPY services/api-gateway/ .
RUN npm run build

# ── Runtime ──────────────────────────────────────────────────────
FROM node:18-alpine
WORKDIR /app

COPY services/api-gateway/package*.json ./
RUN npm install --only=production

COPY --from=builder /app/dist ./dist

CMD ["node", "dist/main.js"]