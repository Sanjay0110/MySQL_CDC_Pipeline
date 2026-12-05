const { Kafka } = require('kafkajs');
const Redis = require('ioredis');

const kafka = new Kafka({
  brokers: process.env.KAFKA_BROKERS.split(',')
});

const redis = new Redis({
  host: process.env.REDIS_HOST,
  port: process.env.REDIS_PORT,
  timeout: 5000,
  retry: { maxRetries: 3, delay: 1000 }
});

const consumer = kafka.consumer({
  groupId: 'kafka-consumer-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  retry: { retries: 10 }
});

async function run() {
  // Validate required environment variables before starting
  if (!process.env.KAFKA_BROKERS || !process.env.REDIS_HOST || !process.env.DB_PASSWORD) {
    console.error('Missing required environment variables: KAFKA_BROKERS, REDIS_HOST, DB_PASSWORD');
    process.exit(1);
  }

  await consumer.connect();
  await consumer.subscribe({
    topic: 'appdb.appdb.users',
    fromBeginning: true
  });

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ message }) => {
      try {
        // Validate and parse message value
        if (!message.value || typeof message.value !== 'string') {
          console.error('Invalid or missing message value, skipping processing');
          return;
        }

        const parsed = JSON.parse(message.value);
        const payload = parsed.payload || parsed;
        const op = payload.op;
        const after = payload.after;
        const before = payload.before;

        // Validate required fields in payload
        if (!op) {
          console.error('Missing operation (op) in payload');
          return;
        }

        if (op === 'c' || op === 'u') {
          if (!after || !after.id) {
            console.error('Create or update operation requires valid after payload with id');
            return;
          }
          const key = `user:${after.id}`;
          try {
            await redis.set(key, JSON.stringify(after), 'EX', 3600);
            console.log(`SET ${key}`);
          } catch (err) {
            console.error(`Redis SET failed for key ${key}:`, {
              error: err.message,
              topic: message.topic,
              partition: message.partition,
              offset: message.offset,
              timestamp: new Date().toISOString()
            });
          }
        } else if (op === 'd') {
          if (!before || !before.id) {
            console.error('Delete operation requires valid before payload with id');
            return;
          }
          const key = `user:${before.id}`;
          try {
            await redis.del(key);
            console.log(`DEL ${key}`);
          } catch (err) {
            console.error(`Redis DEL failed for key ${key}:`, {
              error: err.message,
              topic: message.topic,
              partition: message.partition,
              offset: message.offset,
              timestamp: new Date().toISOString()
            });
          }
        } else {
          console.error('Unsupported operation type:', op);
          return;
        }
      } catch (err) {
        // Log error without exposing sensitive data
        console.error('Error processing message:', {
          error: err.message,
          topic: message.topic,
          partition: message.partition,
          offset: message.offset,
          timestamp: new Date().toISOString()
        });
      }
    }
  });
}

run().catch(console.error);