package com.example.cdcconsumer.service;

import com.example.cdcconsumer.model.OrderEvent;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.connect.data.Struct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Starts a Debezium Embedded Engine that tails the MySQL binlog.
 *
 * Each record is converted to an {@link OrderEvent} and dispatched to:
 *   1. {@link ElasticsearchIndexer}  – keeps the search index in sync
 *   2. {@link SseBroker}             – fans the event out to SSE subscribers
 *                                      (i.e. the Python fraud scorer)
 *
 * Offset storage uses a local file so the engine resumes from where it left
 * off across restarts.  In a real deployment you would point this at a
 * shared NFS mount or a database-backed offset store.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DebeziumEngineService {

    @Value("${debezium.mysql.host:mysql}")
    private String mysqlHost;

    @Value("${debezium.mysql.port:3306}")
    private String mysqlPort;

    @Value("${debezium.mysql.user:root}")
    private String mysqlUser;

    @Value("${debezium.mysql.password:rootpassword}")
    private String mysqlPassword;

    @Value("${debezium.mysql.database:ordersdb}")
    private String mysqlDatabase;

    @Value("${debezium.offset.storage.file:/tmp/debezium-offsets.dat}")
    private String offsetFile;

    @Value("${debezium.history.file:/tmp/debezium-history.dat}")
    private String historyFile;

    private final ElasticsearchIndexer indexer;
    private final SseBroker            sseBroker;

    private DebeziumEngine<ChangeEvent<String, String>> engine;
    private ExecutorService executor;

    @PostConstruct
    public void start() {
        // Ensure parent directories exist for offset / history files
        ensureParentDir(offsetFile);
        ensureParentDir(historyFile);

        Properties props = buildDebeziumProperties();

        engine = DebeziumEngine.create(Json.class)
                .using(props)
                .notifying(this::handleChangeEvent)
                .build();

        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "debezium-engine");
            t.setDaemon(false);
            return t;
        });

        executor.submit(engine);
        log.info("Debezium Embedded Engine started – tailing MySQL binlog at {}:{}", mysqlHost, mysqlPort);
    }

    @PreDestroy
    public void stop() {
        log.info("Shutting down Debezium engine …");
        try {
            if (engine != null) engine.close();
        } catch (IOException e) {
            log.warn("Error closing Debezium engine: {}", e.getMessage());
        }
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException ie) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        log.info("Debezium engine stopped.");
    }

    // ── Event handler ────────────────────────────────────────────────────────

    private void handleChangeEvent(ChangeEvent<String, String> record) {
        String value = record.value();
        if (value == null) {
            // Tombstone event (delete marker) – we handle the actual delete on 'd' op
            return;
        }

        try {
            OrderEvent event = parseEvent(value);
            if (event == null) return;

            log.debug("CDC event: op={} id={}", event.getOp(), event.getId());

            // 1. Index into Elasticsearch
            indexer.index(event);

            // 2. Fan out to SSE subscribers (Python consumer etc.)
            sseBroker.publish(event);

        } catch (Exception e) {
            log.error("Failed to process CDC record: {} – value snippet: {}",
                    e.getMessage(), value.length() > 200 ? value.substring(0, 200) : value);
        }
    }

    // ── JSON parsing ─────────────────────────────────────────────────────────

    /**
     * Parses a Debezium JSON change event (schemas-disabled, unwrap transform applied).
     *
     * With the ExtractNewRecordState SMT the payload is flat:
     * {
     *   "id": 1, "customer_id": 2, "amount": "99.00", "status": "PENDING",
     *   "__op": "c", "__ts_ms": 1234567890
     * }
     */
    @SuppressWarnings("unchecked")
    private OrderEvent parseEvent(String json) {
        try {
            com.fasterxml.jackson.databind.ObjectMapper mapper =
                    new com.fasterxml.jackson.databind.ObjectMapper();
            Map<String, Object> map = mapper.readValue(json, Map.class);

            // Debezium adds __ prefix when using ExtractNewRecordState with add.fields
            String op   = getString(map, "__op",  getString(map, "op", "r"));
            Long   tsMs = getLong(map, "__ts_ms", getLong(map, "ts_ms", null));

            Long   id         = getLong(map, "id", null);
            Long   customerId = getLong(map, "customer_id", null);
            Long   productId  = getLong(map, "product_id", null);
            BigDecimal amount = getBigDecimal(map, "amount");
            String status     = getString(map, "status", null);
            Instant createdAt = getInstant(map, "created_at");
            Instant updatedAt = getInstant(map, "updated_at");

            return OrderEvent.builder()
                    .op(op).tsMs(tsMs)
                    .id(id).customerId(customerId).productId(productId)
                    .amount(amount).status(status)
                    .createdAt(createdAt).updatedAt(updatedAt)
                    .build();

        } catch (Exception e) {
            log.error("JSON parse error: {}", e.getMessage());
            return null;
        }
    }

    // ── Helper extractors ────────────────────────────────────────────────────

    private String getString(Map<String, Object> m, String key, String def) {
        Object v = m.get(key);
        return v == null ? def : v.toString();
    }

    private Long getLong(Map<String, Object> m, String key, Long def) {
        Object v = m.get(key);
        if (v == null) return def;
        if (v instanceof Number n) return n.longValue();
        try { return Long.parseLong(v.toString()); } catch (NumberFormatException e) { return def; }
    }

    private BigDecimal getBigDecimal(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) return null;
        try { return new BigDecimal(v.toString()); } catch (Exception e) { return null; }
    }

    /**
     * MySQL timestamps arrive as epoch-microseconds (long) or ISO strings.
     */
    private Instant getInstant(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) return null;
        if (v instanceof Number n) {
            long epochMicros = n.longValue();
            // Debezium emits MySQL TIMESTAMP as epoch micros
            return Instant.ofEpochMilli(epochMicros / 1000);
        }
        try { return Instant.parse(v.toString()); } catch (Exception e) { return null; }
    }

    // ── Debezium configuration ───────────────────────────────────────────────

    private Properties buildDebeziumProperties() {
        Properties p = new Properties();

        // Engine identity
        p.setProperty("name", "mysql-cdc-engine");
        p.setProperty("connector.class", "io.debezium.connector.mysql.MySqlConnector");
        p.setProperty("tasks.max", "1");

        // MySQL connection
        p.setProperty("database.hostname", mysqlHost);
        p.setProperty("database.port", mysqlPort);
        p.setProperty("database.user", mysqlUser);
        p.setProperty("database.password", mysqlPassword);
        p.setProperty("database.server.id", "184055"); // must differ from MySQL server-id
        p.setProperty("topic.prefix", "orders");        // namespace – not used for Kafka here

        // Which tables to capture
        p.setProperty("database.include.list", mysqlDatabase);
        p.setProperty("table.include.list", mysqlDatabase + ".orders");

        // Offset storage – file-based
        p.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
        p.setProperty("offset.storage.file.filename", offsetFile);
        p.setProperty("offset.flush.interval.ms", "5000");

        // Schema history storage – file-based (required by MySQL connector)
        p.setProperty("schema.history.internal",
                "io.debezium.storage.file.history.FileSchemaHistory");
        p.setProperty("schema.history.internal.file.filename", historyFile);

        // Converters – plain JSON, no schema envelope
        p.setProperty("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        p.setProperty("key.converter.schemas.enabled", "false");
        p.setProperty("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        p.setProperty("value.converter.schemas.enabled", "false");

        // SMT: flatten event to just the new row values + metadata fields
        p.setProperty("transforms", "unwrap");
        p.setProperty("transforms.unwrap.type",
                "io.debezium.transforms.ExtractNewRecordState");
        p.setProperty("transforms.unwrap.drop.tombstones", "false");
        p.setProperty("transforms.unwrap.delete.handling.mode", "rewrite");
        p.setProperty("transforms.unwrap.add.fields", "op,ts_ms");

        // Snapshot: read existing rows on first start
        p.setProperty("snapshot.mode", "initial");

        return p;
    }

    private void ensureParentDir(String filePath) {
        try {
            Path parent = Path.of(filePath).getParent();
            if (parent != null) Files.createDirectories(parent);
        } catch (IOException e) {
            log.warn("Could not create directory for {}: {}", filePath, e.getMessage());
        }
    }
}
