/**
 * upload-service/src/index.js
 *
 * Responsibilities:
 *   1. Accept multipart image uploads via POST /upload
 *   2. Push the raw file to MinIO (object storage)
 *   3. Publish a job message to RabbitMQ so a worker picks it up
 *   4. Expose GET /result/:jobId so the client can poll for OCR output
 *   5. Serve the frontend dashboard on GET /
 */

const express  = require("express");
const multer   = require("multer");
const cors     = require("cors");
const { v4: uuidv4 } = require("uuid");

const { connectQueue, publishJob, consumeResults } = require("./queue");
const { connectStorage, uploadFile, downloadText }  = require("./storage");

const app  = express();
const PORT = process.env.PORT || 3000;

// ─── In-memory job store (swap for Redis in production) ──────────────────────
// Structure: { [jobId]: { status, filename, text, createdAt } }
const jobs = {};

// ─── Multer – buffer images in RAM (max 10 MB) ────────────────────────────────
const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 10 * 1024 * 1024 },
  fileFilter: (_, file, cb) => {
    // Only allow common image types
    const ok = /image\/(jpeg|png|gif|bmp|tiff|webp)/.test(file.mimetype);
    cb(ok ? null : new Error("Only image files allowed"), ok);
  },
});

app.use(cors());
app.use(express.json());

// ─── Serve the frontend ───────────────────────────────────────────────────────
const path = require("path");
app.use(express.static(path.join(__dirname, "public")));

// ─── POST /upload ─────────────────────────────────────────────────────────────
app.post("/upload", upload.single("image"), async (req, res) => {
  if (!req.file) return res.status(400).json({ error: "No image provided" });

  const jobId    = uuidv4();                      // unique job ID
  const objKey   = `${jobId}/${req.file.originalname}`; // path inside MinIO bucket

  try {
    // Step 1 – persist image to MinIO
    await uploadFile(objKey, req.file.buffer, req.file.mimetype);

    // Step 2 – record job as pending
    jobs[jobId] = {
      status:    "pending",
      filename:  req.file.originalname,
      text:      null,
      createdAt: new Date().toISOString(),
    };

    // Step 3 – enqueue OCR job (worker will read this message)
    await publishJob({ jobId, objKey, filename: req.file.originalname });

    res.json({ jobId, status: "pending" });
  } catch (err) {
    console.error("Upload error:", err);
    res.status(500).json({ error: "Upload failed" });
  }
});

// ─── GET /result/:jobId – poll for OCR result ─────────────────────────────────
app.get("/result/:jobId", (req, res) => {
  const job = jobs[req.params.jobId];
  if (!job) return res.status(404).json({ error: "Job not found" });
  res.json(job);
});

// ─── GET /jobs – list all jobs (dashboard use) ────────────────────────────────
app.get("/jobs", (_, res) => {
  // Return newest-first
  const list = Object.entries(jobs)
    .map(([id, j]) => ({ id, ...j }))
    .sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt));
  res.json(list);
});

// ─── Bootstrap ────────────────────────────────────────────────────────────────
(async () => {
  await connectStorage();   // ensure MinIO buckets exist
  await connectQueue();     // connect to RabbitMQ

  // Listen for result messages published back by the worker
  await consumeResults((msg) => {
    const { jobId, text, error } = msg;
    if (jobs[jobId]) {
      jobs[jobId].status    = error ? "failed" : "done";
      jobs[jobId].text      = error ? null : text;
      jobs[jobId].error     = error || null;
      jobs[jobId].finishedAt = new Date().toISOString();
    }
  });

  app.listen(PORT, () => console.log(`Upload service running on :${PORT}`));
})();
