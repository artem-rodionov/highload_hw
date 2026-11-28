package ru.itmo.highload.producer.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import ru.itmo.highload.common.Event;

@Service
@Slf4j
public class ProducerService {

    private final String keyMode;
    private final EventGenerator generator;
    private final KafkaTemplate<String, Event> kafkaTemplate;
    private final Counter sent;
    private final Counter errors;

    public ProducerService(
            EventGenerator generator,
            KafkaTemplate<String, Event> kafkaTemplate,
            MeterRegistry registry,
            @Value("${app.producer-id}") String producerId,
            @Value("${app.key-mode}") String keyMode) {
        this.generator = generator;
        this.kafkaTemplate = kafkaTemplate;
        this.keyMode = keyMode;
        this.sent = Counter.builder("producer_events_sent")
                .tag("producer", producerId)
                .register(registry);

        this.errors = Counter.builder("producer_send_errors")
                .tag("producer", producerId)
                .register(registry);
    }

    public void send(Event sendEvent) {
        try {
            String key = "none".equalsIgnoreCase(keyMode) ? null : sendEvent.userId();
            kafkaTemplate.send("events", key, sendEvent).get();
            generator.ack(sendEvent.userId());
            sent.increment();
        } catch (InterruptedException e) {
            log.warn("Thread interrupted: {}", sendEvent.eventId(), e);
            errors.increment();
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("Handle error on event: {}", sendEvent.eventId(), e);
            errors.increment();
        }
    }

    public void flushPending() {
        var pending = generator.pendingEvents();
        if (pending.isEmpty()) {
            return;
        }
        log.info("Flushing {} pending events on shutdown", pending.size());
        for (Event event : pending) {
            send(event);
        }
    }
}
