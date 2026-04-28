/**
 * upload-service/src/queue.js
 *
 * Thin wrapper around amqplib.
 *
 * Queues used:
 *   ocr_jobs    – upload-service publishes, worker consumes
 *   ocr_results – worker publishes, upload-service consumes
 */

const amqp = require("amqplib");

const OCR_JOBS_QUEUE    = "ocr_jobs";
const OCR_RESULTS_QUEUE = "ocr_results";

let channel; // shared channel reused for all ops

/**
 * connectQueue()
 * Establishes a connection + channel and asserts both queues.
 * Retries every 3 s if RabbitMQ isn't ready yet (race on startup).
 */
async function connectQueue(retries = 10) {
  try {
    const conn = await amqp.connect(process.env.RABBITMQ_URL || "amqp://localhost");
    channel    = await conn.createChannel();

    // durable:true → queue survives broker restart
    await channel.assertQueue(OCR_JOBS_QUEUE,    { durable: true });
    await channel.assertQueue(OCR_RESULTS_QUEUE, { durable: true });

    console.log("✅ Connected to RabbitMQ");
  } catch (err) {
    if (retries === 0) throw err;
    console.log(`RabbitMQ not ready – retrying in 3s (${retries} left)`);
    await new Promise(r => setTimeout(r, 3000));
    return connectQueue(retries - 1);
  }
}

/**
 * publishJob(payload)
 * Sends a JSON message to ocr_jobs queue.
 * persistent:true → message survives broker restart.
 */
async function publishJob(payload) {
  channel.sendToQueue(
    OCR_JOBS_QUEUE,
    Buffer.from(JSON.stringify(payload)),
    { persistent: true }
  );
  console.log(`📤 Job enqueued: ${payload.jobId}`);
}

/**
 * consumeResults(handler)
 * Subscribes to ocr_results queue.
 * handler(parsedMsg) is called for every result message.
 */
async function consumeResults(handler) {
  // prefetch(1) → fair dispatch; worker won't drown with large jobs
  channel.prefetch(1);
  channel.consume(OCR_RESULTS_QUEUE, (msg) => {
    if (!msg) return;
    const payload = JSON.parse(msg.content.toString());
    handler(payload);
    channel.ack(msg);             // acknowledge so broker removes it
  });
  console.log("👂 Listening for OCR results");
}

module.exports = { connectQueue, publishJob, consumeResults };
