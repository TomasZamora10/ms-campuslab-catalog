package com.campuslab.catalog.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

/**
 * Cliente productor de Kafka de catalog: key String (id del recurso) y value
 * JSON con el ObjectMapper de Spring (fechas ISO-8601, sin headers de tipo).
 * Las propiedades del productor vienen de spring.kafka.* en application.yml.
 *
 * Declara catalog.stock.events como topico COMPACTADO: es un changelog del
 * stock de cada recurso, lo importante es el ultimo valor por key. Asi un
 * consumidor nuevo puede reconstruir el stock actual de todos los recursos
 * leyendo el topico desde el inicio, sin que crezca indefinidamente.
 */
@Configuration
@EnableConfigurationProperties(KafkaTopicProperties.class)
public class KafkaProducerConfig {

    @Bean
    public ProducerFactory<String, Object> kafkaProducerFactory(KafkaProperties kafkaProperties,
                                                                ObjectMapper objectMapper) {
        JsonSerializer<Object> valueSerializer = new JsonSerializer<>(objectMapper);
        valueSerializer.setAddTypeInfo(false);
        return new DefaultKafkaProducerFactory<>(
                kafkaProperties.buildProducerProperties(null),
                new StringSerializer(),
                valueSerializer);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> kafkaProducerFactory) {
        return new KafkaTemplate<>(kafkaProducerFactory);
    }

    @Bean
    public NewTopic catalogStockEventsTopic(KafkaTopicProperties topic) {
        return TopicBuilder.name(topic.name())
                .partitions(topic.partitions())
                .replicas(topic.replicas())
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, topic.cleanupPolicy())
                .config(TopicConfig.MIN_COMPACTION_LAG_MS_CONFIG, String.valueOf(topic.minCompactionLagMs()))
                .config(TopicConfig.SEGMENT_MS_CONFIG, String.valueOf(topic.segmentMs()))
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(topic.minInsyncReplicas()))
                .build();
    }
}
