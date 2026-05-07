FROM node:18-alpine
WORKDIR /app

COPY services/credit/package*.json ./
RUN npm install

COPY libs/ ./libs/
COPY services/credit/ ./

RUN npm run build

CMD ["node", "dist/main.js"]