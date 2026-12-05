const { Kafka } = require('kafkajs');
const Redis = require('ioredis');

const kafka = new Kafka({
  brokers: process.env.KAFKA_BROKERS?.split(',') || []
});

const redis = new Redis({
  host: process.env.REDIS_HOST,
  port: process.env.REDIS_PORT,
  // Optional: Add TTL or other Redis configuration as needed
});

const consumer = kafka.consumer({
  groupId: 'kafka-consumer-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  retry: { retries: 10 }
});

async function run() {
  // Validate required environment variables before starting
  if (!process.env.KAFKA_BROKERS) {
    console.error('Missing required environment variable: KAFKA_BROKERS');
    return;
  }
  
  if (!process.env.REDIS_HOST) {
    console.error('Missing required environment variable: REDIS_HOST');
    return;
  }
  
  if (!process.env.REDIS_PORT) {
    console.error('Missing required environment variable: REDIS_PORT');
    return;
  }
  
  if (!process.env.DB_USER || !process.env.DB_PASSWORD) {
    console.error('Missing required environment variables: DB_USER, DB_PASSWORD');
    return;
  }
  
  try {
    await consumer.connect();
    await consumer.subscribe({
      topic: 'appdb.appdb.users',
      fromBeginning: true
    });

    await consumer.run({
      autoCommit: true,
      eachMessage: async ({ message }) => {
        try {
          // Validate message structure before processing
          if (!message || !message.value) {
            console.warn('Invalid or missing Kafka message payload');
            return;
          }

          const event = JSON.parse(message.value.toString());
          
          // Validate required fields in the event
          const op = event.op;
          const after = event.after;
          const before = event.before;

          if (!op || !after || !before) {
            console.warn('Missing required fields: op, after, or before in event');
            return;
          }

          // Process based on operation type
          if (op === 'c' || op === 'u') {
            const key = `user:${after.id}`;
            await redis.set(key, JSON.stringify(after));
            console.log(`SET ${key}`);
          } else if (op === 'd') {
            const key = `user:${before.id}`;
            await redis.del(key);
            console.log(`DEL ${key}`);
          } else {
            console.warn(`Unknown operation type: ${op}`);
          }
        } catch (err) {
          console.error('Error processing message:', err.message, 'Payload:', message.value?.toString());
        }
      }
    });
  } catch (err) {
    console.error('Consumer failed to start:', err.message);
  }
}

run().catch(console.error);