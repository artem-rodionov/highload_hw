package ru.itmo.highload.consumer.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import ru.itmo.highload.common.Event;

@Component
@Slf4j
public class ConsumerService {

    private final EventSink sink;
    private final DltPublisher dltPublisher;
    private final String consumerId;
    private final long delayMs;
    private final int maxAttempts;

    private final Counter processed;
    private final Counter duplicates;
    private final Counter dlt;
    private final Counter retries;
    private final Timer timer;

    public ConsumerService(EventSink sink,
                           DltPublisher dltPublisher,
                           MeterRegistry registry,
                           @Value("${app.consumer-id}") String consumerId,
                           @Value("${app.processing-delay-ms}") long delayMs,
                           @Value("${app.max-attempts}") int maxAttempts) {
        this.sink = sink;
        this.dltPublisher = dltPublisher;
        this.consumerId = consumerId;
        this.delayMs = delayMs;
        this.maxAttempts = maxAttempts;

        this.processed = Counter.builder("consumer_events_processed")
                .tag("consumer", consumerId)
                .register(registry);
        this.duplicates = Counter.builder("consumer_duplicates")
                .tag("consumer", consumerId)
                .register(registry);
        this.dlt = Counter.builder("consumer_dlt")
                .tag("consumer", consumerId)
                .register(registry);
        this.retries = Counter.builder("consumer_retries")
                .tag("consumer", consumerId)
                .register(registry);
        this.timer = Timer.builder("consumer_processing_seconds")
                .tag("consumer", consumerId)
                .register(registry);
    }

    @KafkaListener(
            topics = "events",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void listen(ConsumerRecord<String, Event> record, Acknowledgment acknowledgment) {
        Timer.Sample sample = Timer.start();
        try {
            handle(record, acknowledgment);
        } catch (Exception e) {
            log.error("Listener failed for {}-{}: {}", record.topic(), record.partition(), record.offset(), e);
        } finally {
            sample.stop(timer);
        }
    }

    private void handle(ConsumerRecord<String, Event> record, Acknowledgment acknowledgment) throws Exception {
        Event event = record.value();
        Exception last = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                if (delayMs > 0) {
                    Thread.sleep(delayMs);
                }

                boolean inserted = sink.write(
                        event,
                        consumerId,
                        record.topic(),
                        record.partition(),
                        record.offset()
                );

                if (inserted) {
                    processed.increment();
                } else {
                    duplicates.increment();
                }

                acknowledgment.acknowledge();
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            } catch (Exception e) {
                last = e;
                log.warn("Attempt {}/{} failed for event {} at {}-{}: {}",
                        attempt, maxAttempts, event.eventId(),
                        record.partition(), record.offset(), e.toString());
                if (attempt < maxAttempts) {
                    retries.increment();
                }
            }
        }

        dltPublisher.publish(event, record, last);
        dlt.increment();
        acknowledgment.acknowledge();
    }
}
