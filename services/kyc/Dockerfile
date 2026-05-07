FROM node:18-alpine
WORKDIR /app

COPY services/kyc/package*.json ./
RUN npm install

COPY libs/ ./libs/
COPY services/kyc/ ./

RUN npm run build

CMD ["node", "dist/main.js"]