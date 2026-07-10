package com.example.cdcconsumer.service;

import com.example.cdcconsumer.model.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-process SSE broker.
 *
 * The Debezium engine calls {@link #publish(OrderEvent)} for every CDC event.
 * The Python consumer (and any other subscriber) holds a long-lived GET /stream
 * connection; this broker fans out to every connected emitter.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SseBroker {

    private final ObjectMapper objectMapper;

    /** Thread-safe list of active SSE connections */
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    /**
     * Called by the SSE endpoint controller to register a new subscriber.
     */
    public SseEmitter subscribe() {
        // Timeout = 0 → never time out server-side; client reconnects automatically
        SseEmitter emitter = new SseEmitter(0L);

        emitter.onCompletion(() -> {
            log.debug("SSE emitter completed, removing");
            emitters.remove(emitter);
        });
        emitter.onTimeout(() -> {
            log.debug("SSE emitter timed out, removing");
            emitters.remove(emitter);
            emitter.complete();
        });
        emitter.onError(ex -> {
            log.debug("SSE emitter error: {}", ex.getMessage());
            emitters.remove(emitter);
        });

        emitters.add(emitter);
        log.info("New SSE subscriber connected. Total subscribers: {}", emitters.size());
        return emitter;
    }

    /**
     * Fans out an OrderEvent to all connected SSE clients.
     */
    public void publish(OrderEvent event) {
        if (emitters.isEmpty()) {
            return; // no subscribers – skip serialization
        }

        String json;
        try {
            json = objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            log.error("Failed to serialize OrderEvent: {}", e.getMessage());
            return;
        }

        List<SseEmitter> dead = new java.util.ArrayList<>();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(
                    SseEmitter.event()
                        .name("order-change")
                        .data(json)
                );
            } catch (IOException e) {
                log.debug("Failed to send SSE event (client disconnected): {}", e.getMessage());
                dead.add(emitter);
            }
        }
        emitters.removeAll(dead);
    }

    public int subscriberCount() {
        return emitters.size();
    }
}
