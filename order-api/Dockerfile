FROM node:20-alpine
WORKDIR /app
COPY order-api/package*.json ./
RUN npm install --omit=dev
COPY order-api/src ./src
COPY shared ./shared
CMD ["npm", "start"]
