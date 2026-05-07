FROM node:18-alpine
WORKDIR /app

COPY services/loan-core/package*.json ./
# Install including @nestjs/platform-express which NestJS requires for HTTP
RUN npm install && npm install @nestjs/platform-express@^10.0.0 --legacy-peer-deps

COPY services/loan-core/ .
RUN npm run build

EXPOSE 3000
CMD ["node", "dist/main.js"]