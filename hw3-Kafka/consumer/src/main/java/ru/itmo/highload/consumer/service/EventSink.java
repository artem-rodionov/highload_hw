package ru.itmo.highload.consumer.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import ru.itmo.highload.common.Event;

import java.sql.Timestamp;
import java.util.Map;

@Component
public class EventSink {

    private final JdbcTemplate jdbcTemplate;

    public EventSink(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Transactional
    public boolean write(Event event, String consumerId, String topic, int partition, long offset) {
        if (isPoison(event)) {
            throw new IllegalStateException("poison event");
        }

        int inserted = jdbcTemplate.update("""
                INSERT INTO events_sink
                    (event_id, user_id, seq, type, produced_at, consumer_id, topic, partition, kafka_offset)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING
                """,
                event.eventId(),
                event.userId(),
                event.seq(),
                event.type() == null ? null : event.type().value(),
                event.producedAt() == null ? null : Timestamp.from(event.producedAt()),
                consumerId,
                topic,
                partition,
                offset);

        if (inserted == 0) {
            jdbcTemplate.update("""
                    INSERT INTO consumer_stats (consumer_id, duplicates)
                    VALUES (?, 1)
                    ON CONFLICT (consumer_id) DO UPDATE
                        SET duplicates = consumer_stats.duplicates + 1,
                            updated_at = now()
                    """, consumerId);
        }

        return inserted == 1;
    }

    private boolean isPoison(Event event) {
        Map<String, Object> payload = event.payload();
        return payload != null && Boolean.TRUE.equals(payload.get("poison"));
    }
}
