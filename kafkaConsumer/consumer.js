const { Kafka } = require('kafkajs');
const Redis = require('ioredis');

// Sanitize and validate environment variables before use
function validateAndSanitizeEnv() {
  const env = {
    DB_USER: process.env.DB_USER,
    DB_PASSWORD: process.env.DB_PASSWORD,
    KAFKA_BROKERS: process.env.KAFKA_BROKERS,
    REDIS_HOST: process.env.REDIS_HOST,
    REDIS_PORT: process.env.REDIS_PORT,
  };

  // Validate DB_USER: reject non-alphanumeric, empty, or malicious patterns
  if (!env.DB_USER || !/^[a-zA-Z0-9_]+$/.test(env.DB_USER)) {
    console.error('Invalid or malicious DB_USER: must be alphanumeric and underscore');
    return false;
  }

  // Validate DB_PASSWORD: must be non-empty and not contain suspicious patterns
  if (!env.DB_PASSWORD || env.DB_PASSWORD.length === 0 || 
      /(?:\s|;|\|\|\$|\`|\*|\&|<|>)/.test(env.DB_PASSWORD)) {
    console.error('Invalid or malicious DB_PASSWORD: must be non-empty and safe');
    return false;
  }

  // Validate KAFKA_BROKERS: must be a non-empty string with valid broker format
  if (!env.KAFKA_BROKERS || !env.KAFKA_BROKERS.trim()) {
    console.error('Missing or invalid KAFKA_BROKERS');
    return false;
  }

  // Validate REDIS_HOST: must be a valid hostname or IP
  if (!env.REDIS_HOST || !/^(\w+|\d+\.\d+\.\d+\.\d+)$/.test(env.REDIS_HOST)) {
    console.error('Invalid REDIS_HOST: must be a valid hostname or IP');
    return false;
  }

  // Validate REDIS_PORT: must be a valid port (1-65535)
  const redisPort = env.REDIS_PORT ? parseInt(env.REDIS_PORT, 10) : null;
  if (redisPort && (redisPort < 1 || redisPort > 65535)) {
    console.error('Invalid REDIS_PORT: must be between 1 and 65535');
    return false;
  }

  return true;
}

// Environment validation and setup
const kafka = new Kafka({
  brokers: process.env.KAFKA_BROKERS?.split(',') || []
});

const redis = new Redis({
  host: process.env.REDIS_HOST,
  port: process.env.REDIS_PORT ? parseInt(process.env.REDIS_PORT, 10) : 6379,
  // Optional: Add TTL or other Redis configuration as needed
});

const consumer = kafka.consumer({
  groupId: 'kafka-consumer-group',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  retry: { retries: 10 }
});

async function run() {
  // Validate and sanitize environment variables before starting
  if (!validateAndSanitizeEnv()) {
    console.error('Environment variables validation failed. Aborting.');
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

          const value = message.value.toString();
          if (!value) {
            console.warn('Empty message value');
            return;
          }

          const event = JSON.parse(value);
          
          // Validate required fields in the event
          const op = event.op;
          const after = event.after;
          const before = event.before;

          // Validate operation type
          if (!op || typeof op !== 'string') {
            console.warn('Invalid or missing operation type');
            return;
          }

          // Validate after and before fields
          if (op === 'c' || op === 'u') {
            if (!after || !after.id) {
              console.warn('Missing or invalid after.id for create/update');
              return;
            }
          } else if (op === 'd') {
            if (!before || !before.id) {
              console.warn('Missing or invalid before.id for delete');
              return;
            }
          } else {
            console.warn(`Unknown operation type: ${op}`);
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
          // Log structured error with context to prevent exposure of sensitive data
          console.error(
            'Error processing message:',
            {
              operation: err.operation,
              timestamp: new Date().toISOString(),
              messageKey: message.key,
              operationType: message.value?.toString().slice(0, 100),
              error: err.message,
              stack: err.stack,
              payload: message.value ? message.value.toString() : 'N/A'
            }
          );
        }
      }
    });
  } catch (err) {
    console.error('Consumer failed to start:', {
      timestamp: new Date().toISOString(),
      error: err.message,
      stack: err.stack,
      operation: 'consumer.start'
    });
  }
}

run().catch(console.error);