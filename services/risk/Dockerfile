FROM node:18-alpine
WORKDIR /app

COPY services/risk/package*.json ./
RUN npm install

COPY libs/ ./libs/
COPY services/risk/ ./

RUN npm run build

CMD ["node", "dist/main.js"]