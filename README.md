# MySQL → Kafka → Redis CDC Pipeline

This repository demonstrates a **Change Data Capture (CDC) pipeline** using MySQL, Debezium, Kafka, and Redis. Changes in the MySQL database are streamed to Kafka and then inserted into Redis, allowing applications to access fresh data in real-time.

---

## Architecture



MySQL → Binlog → Debezium → Kafka → Kafka Consumer → Redis

- **MySQL**: Source database with binary logging enabled.
- **Debezium**: Captures MySQL changes and pushes them to Kafka topics.
- **Kafka**: Message broker for streaming events.
- **Kafka Consumer**: Reads events from Kafka and writes to Redis.
- **Redis**: Fast in-memory store for real-time reads.

---

## Why use this approach

MySQL keeps a record of every change in its binary log. Instead of constantly reading the database, we stream these changes to Kafka topics, which then update Redis. This lets production systems handle millions of updates safely and efficiently.  

**Here’s why this approach is great:**

| Feature             | Why it matters                              |
|--------------------|---------------------------------------------|
| Event history       | You can replay old data if needed           |
| No DB polling       | Saves database resources                     |
| Decoupled services  | Apps don’t need to know about Redis         |
| Horizontal scaling  | Add more consumers easily when needed       |
| Failure recovery    | Can resume from where it left off in Kafka  |
| Real-time sync      | Redis always stays up to date                |

---

## Prerequisites

- Docker: To run services inside containers
- MySQL Workbench (optional): To connect to the MySQL container and run queries visually
- Nodejs: To build and run the Kafka consumer

---

## 📁 Project Structure
- docker-compose.yml: spin up MySQL, Kafka, Debezium, Redis, builds kafka-consumer and debezium connector setup.
- debezium-config/mysql-connector.json: Debezium connector configuration.
- kafkaConsumer/consumer.js: kafka consumer (Node.js) that reads events and updates Redis.

---

## Setup and Running

### 1. Clone the repository

```bash
git clone https://github.com/Sanjay0110/MySQL_CDC_Pipeline.git
cd MySQL_CDC_Pipeline
```

### 2. Start Infrastructure

```bash
# Start all services (Zookeeper, Kafka, Debezium, Redis, builds the Kafka consumer, etc.) in detached mode and sets up the Debezium MySQL connector
docker-compose up -d

# Explanation:
# - 'up' creates and starts the containers
# - '-d' runs them in the background (detached mode)
# After this, all services will be running and ready for testing
# Wait a few seconds/minutes after running this command
```

### 3. Verify Binlog in MySQL

```sql
-- Check if binary logging is enabled and the format
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';

-- Expected Output:
-- +---------------+-------+
-- | Variable_name | Value |
-- +---------------+-------+
-- | log_bin       | ON    |
-- | binlog_format | ROW   |
-- +---------------+-------+

-- Explanation:
-- log_bin = ON       -> Binary logging is enabled
-- binlog_format = ROW -> Changes are recorded at row level (required for Debezium)
```

### 4. Check if Debezium connector is registered

```bash
curl http://localhost:8083/connectors

# Expected Success Output:
# ["mysql-connector"]
```

### 5. Create a table in MySQL and populate it with records

```sql
CREATE TABLE users (
  id INT PRIMARY KEY AUTO_INCREMENT,
  name VARCHAR(50),
  email VARCHAR(100)
);

-- Inserting rows
INSERT INTO users (id, name, email) VALUES
(1, 'Alice1',   'alice@test.com'),
(2, 'Bob2',     'bob@test.com'),
(3, 'Charlie3', 'charlie@test.com'),
(4, 'David4',   'david@test.com'),
(5, 'Eve5',     'eve@test.com');
```

### 6. Check Redis Updates

```bash
# Connect to Redis CLI inside the container
docker exec -it redis redis-cli

# List all keys
KEYS *

# Get the value of a specific key
GET users:1

# ✅ Success
# Expected output (JSON format):
# {"id":1,"name":"Sanjay","email":"sanjay@test.com"}
```

---

## ✅ Success
🚀 Congratulations! You have successfully built a real-time data pipeline that keeps Redis in sync with MySQL using Kafka and Debezium - without making any extra read queries to the database.

---

## Extending the pipeline

This same architecture can be reused to:
- Update search indexes (Elasticsearch/OpenSearch)
- Feed analytics and dashboards
- Create audit logs or compliance streams
- Sync data to data warehouses
- Trigger actions in other microservices
- Power real-time notifications and ML model inputs
