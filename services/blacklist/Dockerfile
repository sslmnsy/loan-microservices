FROM node:18-alpine
WORKDIR /app

COPY services/blacklist/package*.json ./
RUN npm install

COPY libs/ ./libs/
COPY services/blacklist/ ./

RUN npm run build

CMD ["node", "dist/main.js"]