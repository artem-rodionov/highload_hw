package ru.itmo.highload.common;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Событие, которое генерируют продюсеры и обрабатывают консьюмеры.
 *
 * <p>JSON-контракт (snake_case) зафиксирован аннотациями, чтобы значение в
 * Kafka и в dead letter topic читалось одинаково всеми компонентами.
 */
public record Event(
        @JsonProperty("event_id") UUID eventId,
        @JsonProperty("user_id") String userId,
        @JsonProperty("type") EventType type,
        @JsonProperty("seq") long seq,
        @JsonProperty("produced_at") Instant producedAt,
        @JsonProperty("payload") Map<String, Object> payload
) {
}
