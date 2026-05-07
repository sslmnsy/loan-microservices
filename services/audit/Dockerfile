FROM node:18-alpine
WORKDIR /app

COPY services/audit/package*.json ./
RUN npm install

COPY services/audit/ .
RUN npm run build

CMD ["node", "dist/main.js"]
