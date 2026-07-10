package com.example.cdcconsumer.controller;

import com.example.cdcconsumer.service.SseBroker;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Exposes the CDC event stream as Server-Sent Events.
 *
 * GET /stream
 *   Accept: text/event-stream
 *
 * Each event is named "order-change" and carries a JSON body matching
 * the OrderEvent schema.  Clients reconnect automatically on disconnect.
 */
@RestController
@RequiredArgsConstructor
public class StreamController {

    private final SseBroker sseBroker;

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        return sseBroker.subscribe();
    }

    /** Simple liveness check */
    @GetMapping("/health")
    public String health() {
        return "{\"status\":\"UP\",\"subscribers\":" + sseBroker.subscriberCount() + "}";
    }
}
