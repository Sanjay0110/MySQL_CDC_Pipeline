FROM node:20-alpine

WORKDIR /app

# Install netcat for readiness check
RUN apk add --no-cache busybox-extras

COPY package*.json ./

RUN npm install --production

COPY consumer.js .

# Wait for Kafka and Redis, with pre-start environment validation
CMD ["sh", "-c", "echo 'Checking environment...'; if [ -z \"$KAFKA_BROKERS\" ] || [ -z \"$REDIS_HOST\" ] || [ -z \"$DB_PASSWORD\" ]; then echo 'Missing required environment variables: KAFKA_BROKERS, REDIS_HOST, DB_PASSWORD'; exit 1; fi; echo 'Environment valid, waiting for services...'; until nc -z kafka 9092 && nc -z redis 6379; do sleep 3; done; echo 'Services ready'; node consumer.js"]