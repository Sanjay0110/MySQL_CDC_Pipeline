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

        if (!op || !after && op !== 'd') {
          console.error('Missing or invalid operation or payload data');
          return;
        }

        if (op === 'c' || op === 'u') {
          const key = `user:${after.id}`;
          try {
            await redis.set(key, JSON.stringify(after), 'EX', 3600);
            console.log(`SET ${key}`);
          } catch (err) {
            console.error(`Redis SET failed for key ${key}:`, err);
          }
        } else if (op === 'd') {
          const key = `user:${before.id}`;
          try {
            await redis.del(key);
            console.log(`DEL ${key}`);
          } catch (err) {
            console.error(`Redis DEL failed for key ${key}:`, err);
          }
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
