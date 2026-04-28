/**
 * upload-service/src/storage.js
 *
 * Wraps the MinIO client.
 * Creates buckets on startup if they don't exist.
 */

const Minio = require("minio");

const UPLOAD_BUCKET = process.env.BUCKET_NAME   || "ocr-uploads";
const RESULT_BUCKET = process.env.RESULT_BUCKET || "ocr-results";

// Initialise MinIO client from env vars injected by Docker Compose
const client = new Minio.Client({
  endPoint:        process.env.MINIO_ENDPOINT   || "localhost",
  port:            parseInt(process.env.MINIO_PORT || "9000"),
  useSSL:          false,
  accessKey:       process.env.MINIO_ACCESS_KEY || "minioadmin",
  secretKey:       process.env.MINIO_SECRET_KEY || "minioadmin",
});

/**
 * setExpiryPolicy(bucket, days)
 * Tells MinIO to auto-delete ALL objects in a bucket after X days.
 * MinIO runs a background check every 24 hours and cleans up expired files.
 */
async function setExpiryPolicy(bucket, days) {
  const policy = {
    Rule: [
      {
        ID: `auto-delete-after-${days}-days`,
        Status: "Enabled",
        Expiration: {
          Days: days          // delete object X days after it was uploaded
        },
        Filter: {
          Prefix: ""          // empty prefix = applies to every file in bucket
        }
      }
    ]
  };

  await client.setBucketLifecycle(bucket, policy);
  console.log(`🗑️  Auto-delete set: ${bucket} expires in ${days} day(s)`);
}

/**
 * connectStorage()
 * Ensures required buckets exist before the app starts accepting traffic.
 * Also sets expiry policies so files clean themselves up automatically.
 */
async function connectStorage() {
  for (const bucket of [UPLOAD_BUCKET, RESULT_BUCKET]) {
    const exists = await client.bucketExists(bucket);
    if (!exists) {
      await client.makeBucket(bucket, "us-east-1");
      console.log(`🪣  Created bucket: ${bucket}`);
    }
  }

  // Auto-delete policies — tweak the days to your preference
  await setExpiryPolicy(UPLOAD_BUCKET, 1);   // raw images  → delete after 1 day
  await setExpiryPolicy(RESULT_BUCKET, 7);   // OCR results → delete after 7 days

  console.log("✅ MinIO storage ready");
}

/**
 * uploadFile(key, buffer, contentType)
 * Stores a raw buffer under `key` in the uploads bucket.
 */
async function uploadFile(key, buffer, contentType) {
  await client.putObject(UPLOAD_BUCKET, key, buffer, buffer.length, {
    "Content-Type": contentType,
  });
  console.log(`📦 Stored: ${key}`);
}

/**
 * downloadText(key)
 * Reads a text result file from the results bucket.
 */
async function downloadText(key) {
  const stream = await client.getObject(RESULT_BUCKET, key);
  return new Promise((resolve, reject) => {
    let data = "";
    stream.on("data", chunk => (data += chunk));
    stream.on("end",  () => resolve(data));
    stream.on("error", reject);
  });
}

module.exports = { connectStorage, uploadFile, downloadText, setExpiryPolicy };