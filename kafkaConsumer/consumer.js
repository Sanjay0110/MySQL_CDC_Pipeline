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
        // Validate message.value is a valid JSON string
        if (!message.value || message.value.toString().trim() === '') {
          console.error('Empty or null payload received; rejecting message');
          return;
        }

        const value = message.value.toString();
        const parsed = JSON.parse(value);
        const payload = parsed.payload || parsed;
        const op = payload.op;
        const after = payload.after;
        const before = payload.before;

        // Validate operation type
        if (!['c', 'u', 'd'].includes(op)) {
          console.error(`Unknown operation type: ${op}; rejecting message`);
          return;
        }

        if (op === 'c' || op === 'u') {
          const key = `user:${after.id}`;
          await redis.set(key, JSON.stringify(after));
          console.log(`SET ${key}`);
        } else if (op === 'd') {
          if (!before || !before.id) {
            console.error('Delete operation requires valid before data; rejecting message');
            return;
          }
          const key = `user:${before.id}`;
          await redis.del(key);
          console.log(`DEL ${key}`);
        }
      } catch (err) {
        console.error('Error processing message', err);
      }    }
  });
}

run().catch(console.error);
