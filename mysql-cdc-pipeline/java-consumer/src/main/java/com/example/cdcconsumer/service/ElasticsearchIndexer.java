package com.example.cdcconsumer.service;

import com.example.cdcconsumer.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Previously wrote to Elasticsearch.
 * Now a no-op stub — indexing is handled by the Python consumer
 * which owns the SQLite FTS5 database (see python-consumer/main.py).
 *
 * The Java consumer's only jobs are:
 *   1. Read the MySQL binlog via Debezium Embedded (DebeziumEngineService)
 *   2. Fan CDC events out to SSE subscribers via SseBroker
 *
 * Python picks up every event from GET /stream and:
 *   - Indexes it into SQLite FTS5  (search)
 *   - Scores it for fraud          (fraud_audit table in MySQL)
 */
@Slf4j
@Service
public class ElasticsearchIndexer {

    public void index(OrderEvent event) {
        // Indexing delegated to Python consumer / SQLite FTS5
        log.debug("CDC event logged (indexing handled by Python): op={} id={}",
                event.getOp(), event.getId());
    }
}
