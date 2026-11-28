package com.campuslab.catalog.messaging;

import com.campuslab.catalog.config.KafkaProducerConfig;
import com.campuslab.catalog.model.CatalogResource;
import com.campuslab.catalog.model.ResourceType;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.test.condition.EmbeddedKafkaCondition;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Prueba de integracion REAL del productor de catalog contra un cluster
 * Kafka embebido: topico compactado y evento de cambio de stock.
 */
@EmbeddedKafka(count = 3)
class CatalogStockKafkaProducerIntegrationTest {

    @Test
    void creaElTopicoCompactadoYPublicaElCambioDeStock() {
        String brokers = EmbeddedKafkaCondition.getBroker().getBrokersAsString();

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class, KafkaAutoConfiguration.class))
                .withUserConfiguration(KafkaProducerConfig.class)
                .withBean(CatalogStockKafkaPublisher.class)
                .withPropertyValues(
                        "spring.kafka.bootstrap-servers=" + brokers,
                        "spring.kafka.producer.acks=all",
                        "campuslab.kafka.topic.name=catalog.stock.events",
                        "campuslab.kafka.topic.partitions=3",
                        "campuslab.kafka.topic.replicas=3",
                        "campuslab.kafka.topic.min-insync-replicas=2",
                        "campuslab.kafka.topic.cleanup-policy=compact",
                        "campuslab.kafka.topic.min-compaction-lag-ms=3600000",
                        "campuslab.kafka.topic.segment-ms=86400000")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();

                    try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers))) {
                        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, "catalog.stock.events");
                        Config config = admin.describeConfigs(List.of(recurso)).all().get().get(recurso);
                        int particiones = admin.describeTopics(List.of("catalog.stock.events"))
                                .allTopicNames().get().get("catalog.stock.events").partitions().size();

                        System.out.println("[EVIDENCIA] catalog.stock.events: particiones=" + particiones
                                + " cleanup.policy=" + config.get("cleanup.policy").value()
                                + " min.compaction.lag.ms=" + config.get("min.compaction.lag.ms").value()
                                + " segment.ms=" + config.get("segment.ms").value());

                        assertThat(particiones).isEqualTo(3);
                        assertThat(config.get("cleanup.policy").value()).isEqualTo("compact");
                        assertThat(config.get("min.compaction.lag.ms").value()).isEqualTo("3600000");
                    }

                    CatalogResource recurso = new CatalogResource();
                    recurso.setId(3L);
                    recurso.setName("Osciloscopio");
                    recurso.setResourceType(ResourceType.EQUIPO);
                    recurso.setStockCupo(0);
                    ctx.getBean(CatalogStockKafkaPublisher.class)
                            .publicar(CatalogStockKafkaPublisher.STOCK_ACTUALIZADO, recurso, 1);

                    List<ConsumerRecord<String, String>> leidos = new ArrayList<>();
                    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                            ConsumerConfig.GROUP_ID_CONFIG, "it-lector",
                            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
                        consumer.subscribe(List.of("catalog.stock.events"));
                        await().atMost(Duration.ofSeconds(30)).until(() -> {
                            consumer.poll(Duration.ofMillis(500)).forEach(leidos::add);
                            return !leidos.isEmpty();
                        });
                    }

                    ConsumerRecord<String, String> r = leidos.get(0);
                    System.out.println("[EVIDENCIA] recibido " + r.topic() + "-" + r.partition() + "@" + r.offset()
                            + " key=" + r.key() + " value=" + r.value());
                    assertThat(r.key()).isEqualTo("3");
                    assertThat(r.value()).contains("\"type\":\"STOCK_ACTUALIZADO\"", "\"stockAnterior\":1",
                            "\"stockActual\":0", "\"agotado\":true");
                });
    }
}
