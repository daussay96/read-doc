# OCR-PIPE 🔍

> Upload an image → it gets queued → a worker runs Tesseract OCR → you get the text back.

A fully containerised, horizontally-scalable OCR pipeline built with:

| Layer | Technology |
|---|---|
| API / Upload | Node.js + Express |
| Object storage | MinIO (S3-compatible) |
| Message queue | RabbitMQ |
| OCR engine | Tesseract.js (WASM) |
| Orchestration | Docker Compose |

---

## Architecture

```
Browser
  │  POST /upload (multipart image)
  ▼
upload-service  ──── stores image ────▶  MinIO
  │                                     (ocr-uploads bucket)
  │  publishes { jobId, objKey }
  ▼
RabbitMQ  (ocr_jobs queue)
  │
  │  consumes job
  ▼
worker-service
  │  fetches image from MinIO
  │  runs Tesseract.js
  │  saves result text to MinIO (ocr-results bucket)
  │  publishes { jobId, text }
  ▼
RabbitMQ  (ocr_results queue)
  │
  │  consumes result
  ▼
upload-service  ──── updates in-memory job store
  │
  ▼
Browser polls GET /result/:jobId  →  receives extracted text
```

---

## Quick start

```bash
# 1. Clone / enter the project
cd ocr-pipe

# 2. Start everything (builds images + starts containers)
docker-compose up --build

# 3. Open the dashboard
open http://localhost:3000

# 4. (Optional) RabbitMQ management UI
open http://localhost:15672   # login: guest / guest

# 5. (Optional) MinIO console
open http://localhost:9001    # login: minioadmin / minioadmin
```

---

## Scale workers horizontally

```bash
# Run 3 parallel OCR workers (processes 3 images simultaneously)
docker-compose up --scale worker-service=3
```

---

## API reference

```
POST /upload
  Content-Type: multipart/form-data
  Body: image=<file>
  Returns: { jobId, status: "pending" }

GET /result/:jobId
  Returns: { status, filename, text, createdAt, finishedAt }

GET /jobs
  Returns: array of all jobs (newest first)
```

---

## Project structure

```
ocr-pipe/
├── docker-compose.yml          # Orchestrates all services
├── upload-service/
│   ├── Dockerfile
│   ├── package.json
│   └── src/
│       ├── index.js            # Express app – upload, poll, serve UI
│       ├── queue.js            # RabbitMQ publish / consume helpers
│       ├── storage.js          # MinIO client helpers
│       └── public/
│           └── index.html      # Frontend dashboard (vanilla JS)
└── worker-service/
    ├── Dockerfile
    ├── package.json
    └── src/
        └── worker.js           # OCR worker – dequeue → Tesseract → publish
```

---

## Environment variables

All vars are pre-configured in `docker-compose.yml`. Override as needed:

| Variable | Default | Description |
|---|---|---|
| `RABBITMQ_URL` | `amqp://rabbitmq` | RabbitMQ connection string |
| `MINIO_ENDPOINT` | `minio` | MinIO host |
| `MINIO_PORT` | `9000` | MinIO S3 API port |
| `MINIO_ACCESS_KEY` | `minioadmin` | MinIO credentials |
| `MINIO_SECRET_KEY` | `minioadmin` | MinIO credentials |
| `BUCKET_NAME` | `ocr-uploads` | Bucket for raw images |
| `RESULT_BUCKET` | `ocr-results` | Bucket for extracted text |

---

## Extend it

- **Add a language**: Change `"eng"` in `worker.js` to `"eng+fra"` for English + French
- **Swap queue**: Replace RabbitMQ with Redis by swapping `queue.js` with `ioredis` + Bull
- **Persist jobs**: Replace the in-memory `jobs` object in `index.js` with a Redis or SQLite store
- **Add auth**: Drop an `authMiddleware` into Express routes
