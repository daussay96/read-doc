/**
 * worker-service/src/worker.js
 *
 * This is the OCR brain of the pipeline.
 *
 * Flow per message:
 *   1. Receive job   { jobId, objKey, filename }  from ocr_jobs queue
 *   2. Download the image from MinIO into a temp buffer
 *   3. Run Tesseract.js OCR on the buffer
 *   4. Save the extracted text back to MinIO (results bucket)
 *   5. Publish  { jobId, text }  to ocr_results queue
 *   6. ACK the job message → broker discards it
 */

const amqp     = require("amqplib");
const Minio    = require("minio");
const Tesseract = require("tesseract.js");
const { Readable } = require("stream");

// ─── Config from env (set by Docker Compose) ─────────────────────────────────
const RABBITMQ_URL   = process.env.RABBITMQ_URL   || "amqp://localhost";
const OCR_JOBS_Q     = "ocr_jobs";
const OCR_RESULTS_Q  = "ocr_results";
const UPLOAD_BUCKET  = process.env.BUCKET_NAME    || "ocr-uploads";
const RESULT_BUCKET  = process.env.RESULT_BUCKET  || "ocr-results";

// ─── MinIO client ─────────────────────────────────────────────────────────────
const minio = new Minio.Client({
  endPoint:  process.env.MINIO_ENDPOINT   || "localhost",
  port:      parseInt(process.env.MINIO_PORT || "9000"),
  useSSL:    false,
  accessKey: process.env.MINIO_ACCESS_KEY || "minioadmin",
  secretKey: process.env.MINIO_SECRET_KEY || "minioadmin",
});

// ─── Helpers ──────────────────────────────────────────────────────────────────

/** Download a MinIO object into a Buffer */
async function fetchImage(bucket, key) {
  const stream = await minio.getObject(bucket, key);
  return new Promise((resolve, reject) => {
    const chunks = [];
    stream.on("data",  c => chunks.push(c));
    stream.on("end",   () => resolve(Buffer.concat(chunks)));
    stream.on("error", reject);
  });
}

/** Upload text string to MinIO results bucket */
async function saveResult(jobId, text) {
  const buf = Buffer.from(text, "utf8");
  await minio.putObject(RESULT_BUCKET, `${jobId}.txt`, buf, buf.length, {
    "Content-Type": "text/plain",
  });
}

/** Run Tesseract OCR on an image buffer; returns extracted text */
async function runOCR(imageBuffer) {
  // createWorker initialises a Tesseract WASM instance
  // lang: "eng"  – swap/add languages e.g. "eng+fra" for multilingual
  const worker = await Tesseract.createWorker("eng", 1, {
    logger: m => {
      if (m.status === "recognizing text") {
        process.stdout.write(`\r  OCR progress: ${(m.progress * 100).toFixed(0)}%`);
      }
    },
  });

  const { data: { text } } = await worker.recognize(imageBuffer);
  await worker.terminate();   // free WASM memory
  process.stdout.write("\n");
  return text.trim();
}

// ─── Connect with retry (broker may not be ready on cold start) ───────────────
async function connect(retries = 10) {
  try {
    const conn = await amqp.connect(RABBITMQ_URL);
    const ch   = await conn.createChannel();
    await ch.assertQueue(OCR_JOBS_Q,    { durable: true });
    await ch.assertQueue(OCR_RESULTS_Q, { durable: true });
    console.log("✅ Worker connected to RabbitMQ");
    return ch;
  } catch (err) {
    if (retries === 0) throw err;
    console.log(`RabbitMQ not ready – retrying in 3s (${retries} left)`);
    await new Promise(r => setTimeout(r, 3000));
    return connect(retries - 1);
  }
}

// ─── Ensure result bucket exists ──────────────────────────────────────────────
async function ensureBuckets() {
  for (const b of [UPLOAD_BUCKET, RESULT_BUCKET]) {
    if (!(await minio.bucketExists(b))) {
      await minio.makeBucket(b, "us-east-1");
    }
  }
}

// ─── Main loop ────────────────────────────────────────────────────────────────
(async () => {
  await ensureBuckets();
  const ch = await connect();

  // prefetch(1) → process one job at a time per worker instance
  // Scale horizontally by running more worker containers
  ch.prefetch(1);

  console.log("🔍 Worker waiting for OCR jobs…\n");

  ch.consume(OCR_JOBS_Q, async (msg) => {
    if (!msg) return;

    const { jobId, objKey, filename } = JSON.parse(msg.content.toString());
    console.log(`\n📥 Job received: ${jobId}  (${filename})`);

    let resultPayload;

    try {
      // ── Step 1: fetch image from MinIO ──────────────────────────────────────
      console.log("  ↓ Downloading image from storage…");
      const imageBuffer = await fetchImage(UPLOAD_BUCKET, objKey);

      // ── Step 2: OCR ─────────────────────────────────────────────────────────
      console.log("  🔎 Running Tesseract OCR…");
      const text = await runOCR(imageBuffer);
      console.log(`  ✅ Extracted ${text.length} chars`);

      // ── Step 3: persist result ───────────────────────────────────────────────
      await saveResult(jobId, text);

      resultPayload = { jobId, text };
    } catch (err) {
      console.error(`  ❌ OCR failed for ${jobId}:`, err.message);
      resultPayload = { jobId, error: err.message };
    }

    // ── Step 4: publish result back to upload-service ─────────────────────────
    ch.sendToQueue(
      OCR_RESULTS_Q,
      Buffer.from(JSON.stringify(resultPayload)),
      { persistent: true }
    );
    console.log(`  📤 Result published for ${jobId}`);

    // ── Step 5: ACK – removes message from queue ──────────────────────────────
    ch.ack(msg);
  });
})();
