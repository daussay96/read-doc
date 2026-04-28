FROM node:20-alpine

WORKDIR /app

# Install deps first (layer-cached unless package.json changes)
COPY package.json .
RUN npm install --omit=dev

COPY src/ ./src/

EXPOSE 3000

CMD ["node", "src/index.js"]