package com.campuslab.catalog.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Parametros de administracion del topico catalog.stock.events
 * (campuslab.kafka.topic.* en application.yml).
 *
 * @param name               nombre del topico
 * @param partitions         particiones
 * @param replicas           factor de replicacion
 * @param minInsyncReplicas  replicas que deben confirmar una escritura con acks=all
 * @param cleanupPolicy      compact: Kafka conserva al menos el ultimo evento de cada recurso (key)
 * @param minCompactionLagMs tiempo minimo antes de compactar un evento (los consumidores lo ven igual)
 * @param segmentMs          cada cuanto se cierra un segmento (solo los cerrados se compactan)
 */
@ConfigurationProperties(prefix = "campuslab.kafka.topic")
public record KafkaTopicProperties(
        String name,
        int partitions,
        short replicas,
        int minInsyncReplicas,
        String cleanupPolicy,
        long minCompactionLagMs,
        long segmentMs
) {
}
