package ru.itmo.highload.consumer.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.itmo.highload.common.Event;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;

@Component
@Slf4j
public class DltPublisher {

    private final KafkaTemplate<String, Event> kafkaTemplate;
    private final String dltTopic;

    public DltPublisher(KafkaTemplate<String, Event> kafkaTemplate,
                        @Value("${app.dlt-topic}") String dltTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.dltTopic = dltTopic;
    }

    public void publish(Event event, ConsumerRecord<String, Event> record, Exception cause) {
        ProducerRecord<String, Event> dlt =
                new ProducerRecord<>(dltTopic, null, event.userId(), event);

        dlt.headers().add("error", errorMessage(cause).getBytes(StandardCharsets.UTF_8));
        dlt.headers().add("original-topic", record.topic().getBytes(StandardCharsets.UTF_8));
        dlt.headers().add("original-partition",
                String.valueOf(record.partition()).getBytes(StandardCharsets.UTF_8));
        dlt.headers().add("original-offset",
                String.valueOf(record.offset()).getBytes(StandardCharsets.UTF_8));
        dlt.headers().add("user-id", event.userId().getBytes(StandardCharsets.UTF_8));
        dlt.headers().add("seq", String.valueOf(event.seq()).getBytes(StandardCharsets.UTF_8));

        try {
            kafkaTemplate.send(dlt).get();
            log.warn("Sent event {} to {}: {}", event.eventId(), dltTopic, errorMessage(cause));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while sending to " + dltTopic, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Failed to send to " + dltTopic, e.getCause());
        }
    }

    private String errorMessage(Exception cause) {
        if (cause == null) {
            return "unknown error";
        }
        String message = cause.getMessage();
        return message == null || message.isBlank()
                ? cause.getClass().getSimpleName()
                : message;
    }
}
