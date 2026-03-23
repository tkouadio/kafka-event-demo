FROM node:20-alpine
WORKDIR /app
COPY payment-service/package*.json ./
RUN npm install --omit=dev
COPY payment-service/src ./src
COPY shared ./shared
CMD ["npm", "start"]
