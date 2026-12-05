FROM node:20-alpine

WORKDIR /app

# Install netcat for readiness check
RUN apk add --no-cache busybox-extras

COPY package*.json ./

RUN npm install --production

COPY consumer.js .

# Wait for Kafka before starting consumer
CMD ["sh", "-c", "echo 'Waiting for Kafka...'; until nc -z kafka 9092 && nc -z redis 6379; do sleep 3; done; echo 'Kafka and Redis are ready'; node consumer.js"]
