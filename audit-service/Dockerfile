FROM node:20-alpine
WORKDIR /app
COPY audit-service/package*.json ./
RUN npm install --omit=dev
COPY audit-service/src ./src
COPY shared ./shared
CMD ["npm", "start"]
