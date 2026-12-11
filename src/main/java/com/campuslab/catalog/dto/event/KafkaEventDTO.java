package com.campuslab.catalog.dto.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Sobre comun de los eventos publicados en Kafka (mismo formato que usa
 * bookings en bookings.events), con payload tipado.
 *
 * @param <T> tipo del payload (ej. {@link StockEventPayloadDTO})
 */
public record KafkaEventDTO<T>(
        String type,
        String eventId,
        Instant timestamp,
        String traceId,
        String correlationId,
        T payload
) {

    public static <T> KafkaEventDTO<T> of(String type, String correlationId, T payload) {
        return new KafkaEventDTO<>(
                type,
                UUID.randomUUID().toString(),
                Instant.now(),
                UUID.randomUUID().toString(),
                correlationId,
                payload);
    }
}
