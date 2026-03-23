FROM node:20-alpine
WORKDIR /app
COPY inventory-service/package*.json ./
RUN npm install --omit=dev
COPY inventory-service/src ./src
COPY shared ./shared
CMD ["npm", "start"]
