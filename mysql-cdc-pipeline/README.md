# MySQL CDC Pipeline — Polyglot Consumers (Java + Python)

## Architecture

```
MySQL 8.0  (binlog ROW)
    │
    │  binlog
    ▼
Java Spring Boot  ← Debezium Embedded Engine (no Kafka)
    │   - reads binlog directly
    │   - indexes every change into Elasticsearch
    │   - fans events out via SSE  GET /stream
    │
    ├──► Elasticsearch  (search index)
    │
    └──► SSE endpoint  :8081/stream
              │
              │  Server-Sent Events (HTTP long-poll)
              ▼
         Python FastAPI
              - subscribes to SSE stream
              - rule-based fraud scorer
              - writes score → MySQL fraud_audit table
              - REST API   :8082/audit, :8082/score
```

No Kafka, no Zookeeper, no Kafka Connect.  
Debezium runs **embedded** inside the Spring Boot JVM.

---

## Services

| Service          | Port  | Description                                    |
|------------------|-------|------------------------------------------------|
| mysql            | 3306  | Source of truth; binlog enabled                |
| java-consumer    | 8081  | Debezium engine + Elasticsearch indexer + SSE  |
| python-consumer  | 8082  | Fraud scorer, reads SSE, writes fraud_audit    |
| elasticsearch    | 9200  | Search index (orders)                          |
| kibana           | 5601  | Elasticsearch UI                               |

---

## Quick Start

```bash
# 1. Start everything
docker compose up --build

# 2. Verify Java consumer is up and tailing binlog
curl http://localhost:8081/health

# 3. Verify Python consumer is connected
curl http://localhost:8082/health

# 4. Insert a new order and watch it flow
docker exec -it mysql mysql -prootpassword ordersdb \
  -e "INSERT INTO orders (customer_id, product_id, amount, status) VALUES (99, 777, 9500.00, 'PENDING');"

# 5. Check it landed in Elasticsearch
curl "http://localhost:9200/orders/_search?pretty"

# 6. Check the fraud score was written back to MySQL
curl http://localhost:8082/audit
```

---

## Fraud Scoring Rules

| Rule                        | Score Weight |
|-----------------------------|-------------|
| amount > 5000               | +0.50       |
| amount < 0.10 (micro-fraud) | +0.40       |
| amount == 0                 | +0.60       |
| customer_id < 10 (new acct) | +0.15       |
| round amount ≥ 100          | +0.10       |

Score is capped at 1.0. Orders with score ≥ 0.50 are flagged.

---

## Key Design Decisions

**Why no Kafka?**  
Kafka solves durability + fan-out at scale. For a two-consumer setup it adds
Zookeeper, Kafka Connect, schema-registry, and a broker — five extra containers.
Debezium's embedded engine gives the same binlog CDC guarantee; SSE handles
fan-out to the Python consumer with zero extra infrastructure.

**Dual-write problem solved**  
The old anti-pattern: write to MySQL *then* call another service.  
If MySQL succeeds but the second call fails you have permanent inconsistency.

Here MySQL is always the only writer. Debezium reads the **already-committed**
binlog, so every change that reached MySQL *will* eventually reach Elasticsearch
and the fraud scorer — even after a crash.

**SSE vs polling**  
SSE is HTTP/1.1 native: one persistent connection, server pushes events.
The Python `httpx` client reconnects automatically on drop. Latency is
sub-second from MySQL commit to fraud score write.
