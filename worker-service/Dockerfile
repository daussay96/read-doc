FROM node:20-alpine

# Tesseract.js uses a WASM build, but also needs libc & canvas deps on Alpine
RUN apk add --no-cache \
    python3 \
    make \
    g++ \
    cairo-dev \
    jpeg-dev \
    pango-dev \
    giflib-dev

WORKDIR /app

COPY package.json .
RUN npm install --omit=dev

COPY src/ ./src/

# Tesseract.js downloads language data at runtime into this dir
ENV TESSDATA_PREFIX=/tmp/tessdata

CMD ["node", "src/worker.js"]