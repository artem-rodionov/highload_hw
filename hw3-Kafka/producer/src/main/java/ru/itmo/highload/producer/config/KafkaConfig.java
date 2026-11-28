package ru.itmo.highload.producer.config;

import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import ru.itmo.highload.common.Event;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;

@Configuration
public class KafkaConfig {

    @Bean
    public ProducerFactory<String, Event> producerFactory(KafkaProperties kafkaProperties, JsonMapper jsonMapper) {
        Map<String, Object> props = KafkaConfigBuilder.of(kafkaProperties)
                .producer()
                .build();


        JacksonJsonSerializer<Event> jsonSerializer = new JacksonJsonSerializer<>(jsonMapper);
        jsonSerializer.setAddTypeInfo(false);

        return new DefaultKafkaProducerFactory<>(
                props,
                new StringSerializer(),
                jsonSerializer
        );
    }

    @Bean
    KafkaTemplate<String, Event> kafkaTemplate(
            ProducerFactory<String, Event> factory) {
        return new KafkaTemplate<>(factory);
    }

}
