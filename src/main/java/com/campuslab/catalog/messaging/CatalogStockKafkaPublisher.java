package com.campuslab.catalog.messaging;

import com.campuslab.catalog.config.KafkaTopicProperties;
import com.campuslab.catalog.dto.event.KafkaEventDTO;
import com.campuslab.catalog.dto.event.StockEventPayloadDTO;
import com.campuslab.catalog.model.CatalogResource;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Publica en Kafka (catalog.stock.events) cada alta de recurso y cada cambio
 * de stock/cupo. Key = id del recurso: los cambios de un mismo recurso quedan
 * ordenados en una particion y la compactacion conserva el ultimo por recurso.
 *
 * Es complementario a CatalogEventPublisher (RabbitMQ): ese envia un
 * comando puntual (avisar por email que se agoto), este publica el hecho
 * (el stock cambio) para quien quiera analizarlo o auditarlo.
 *
 * Best-effort y asincrono: si Kafka no esta disponible se registra el error
 * pero no se interrumpe la operacion sobre el catalogo.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class CatalogStockKafkaPublisher {

    public static final String RECURSO_CREADO = "RECURSO_CREADO";
    public static final String STOCK_ACTUALIZADO = "STOCK_ACTUALIZADO";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final KafkaTopicProperties topic;

    public void publicar(String type, CatalogResource recurso, Integer stockAnterior) {
        KafkaEventDTO<StockEventPayloadDTO> evento = KafkaEventDTO.of(
                type, "recurso-" + recurso.getId(), StockEventPayloadDTO.from(recurso, stockAnterior));
        String key = String.valueOf(recurso.getId());

        try {
            kafkaTemplate.send(topic.name(), key, evento).whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("No fue posible publicar {} del recurso {} en {} (eventId={})",
                            type, key, topic.name(), evento.eventId(), ex);
                } else {
                    log.info("Evento {} publicado en {}-{}@{} (recursoId={}, stock {} -> {})",
                            type, topic.name(), result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset(), key, stockAnterior, recurso.getStockCupo());
                }
            });
        } catch (RuntimeException ex) {
            log.error("No fue posible enviar {} del recurso {} a {} (eventId={})",
                    type, key, topic.name(), evento.eventId(), ex);
        }
    }
}
