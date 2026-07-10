package com.example.cdcconsumer.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents a single CDC change event for the orders table.
 * Operation types: 'c' = create, 'u' = update, 'd' = delete, 'r' = read (snapshot).
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class OrderEvent {

    /** CDC operation: c / u / d / r */
    private String op;

    /** Wall-clock time the event was captured (epoch millis) */
    private Long tsMs;

    // ── Payload fields (from the orders row) ─────────────────────────────────
    private Long   id;
    private Long   customerId;
    private Long   productId;
    private BigDecimal amount;
    private String status;
    private Instant createdAt;
    private Instant updatedAt;

    /** Human-readable label derived from op code */
    public String operationLabel() {
        return switch (op == null ? "" : op) {
            case "c" -> "INSERT";
            case "u" -> "UPDATE";
            case "d" -> "DELETE";
            case "r" -> "SNAPSHOT";
            default  -> "UNKNOWN";
        };
    }
}
