const { Kafka } = require('kafkajs');
const Redis = require('ioredis');

const kafka = new Kafka({
  brokers: process.env.KAFKA_BROKERS.split(',')
});

const redis = new Redis({
  host: process.env.REDIS_HOST,
  port: process.env.REDIS_PORT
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
        // Validate message value before parsing
        if (!message.value || typeof message.value !== 'string') {
          console.warn('Invalid or missing message value; skipping processing');
          return;
        }

        const event = JSON.parse(message.value.toString());
        const payload = event.payload || event;
        const op = payload.op;
        const after = payload.after;
        const before = payload.before;

        // Validate required fields
        if (!op) {
          console.warn('Missing or invalid "op" field; skipping processing');
          return;
        }

        if ((op === 'c' || op === 'u') && !after) {
          console.warn('Missing "after" field for create/update operation; skipping processing');
          return;
        }

        if (op === 'd' && !before) {
          console.warn('Missing "before" field for delete operation; skipping processing');
          return;
        }

        if (op === 'c' || op === 'u') {
          const key = `user:${after.id}`;
          await redis.set(key, JSON.stringify(after));
          console.log(`SET ${key}`);
        } else if (op === 'd') {
          const key = `user:${before.id}`;
          await redis.del(key);
          console.log(`DEL ${key}`);
        }
      } catch (err) {
        console.error('Error processing message', err);
      }
    }
  });
}

run().catch(console.error);
