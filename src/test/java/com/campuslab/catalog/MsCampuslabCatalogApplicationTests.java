package com.campuslab.catalog;

import com.campuslab.catalog.dto.event.KafkaEventDTO;
import com.campuslab.catalog.dto.event.StockEventPayloadDTO;
import com.campuslab.catalog.model.CatalogResource;
import com.campuslab.catalog.model.ResourceType;
import com.campuslab.catalog.repository.CatalogResourceRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Carga el contexto completo (perfil "test": H2 en memoria) y prueba el CRUD
 * del catalogo y la publicacion de la alerta de stock agotado a RabbitMQ.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class MsCampuslabCatalogApplicationTests {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private CatalogResourceRepository repository;

    @MockBean
    private RabbitTemplate rabbitTemplate;

    @MockBean
    private KafkaTemplate<String, Object> kafkaTemplate;

    @BeforeEach
    void limpiar() {
        repository.deleteAll();
        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenReturn(new CompletableFuture<SendResult<String, Object>>());
    }

    @Test
    @SuppressWarnings("unchecked")
    void actualizarStock_publicaCambioEnKafkaConStockAnteriorYActual() throws Exception {
        Long id = guardarRecurso(2);

        mockMvc.perform(put("/api/catalog/resources/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"stockCupo\":0}"))
                .andExpect(status().isOk());

        ArgumentCaptor<Object> evento = ArgumentCaptor.forClass(Object.class);
        verify(kafkaTemplate).send(eq("catalog.stock.events"), eq(String.valueOf(id)), evento.capture());

        KafkaEventDTO<StockEventPayloadDTO> enviado = (KafkaEventDTO<StockEventPayloadDTO>) evento.getValue();
        assertThat(enviado.type()).isEqualTo("STOCK_ACTUALIZADO");
        assertThat(enviado.payload().stockAnterior()).isEqualTo(2);
        assertThat(enviado.payload().stockActual()).isZero();
        assertThat(enviado.payload().agotado()).isTrue();
    }

    @Test
    void crearRecurso_publicaRecursoCreadoEnKafka() throws Exception {
        mockMvc.perform(post("/api/catalog/resources")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Fuente de poder\",\"resourceType\":\"EQUIPO\",\"stockCupo\":4}"))
                .andExpect(status().isCreated());

        verify(kafkaTemplate).send(eq("catalog.stock.events"), anyString(),
                argThat(e -> e instanceof KafkaEventDTO<?> k && "RECURSO_CREADO".equals(k.type())));
    }

    @Test
    void contextLoads() throws Exception {
        mockMvc.perform(get("/api/catalog/resources"))
                .andExpect(status().isOk());
    }

    @Test
    void crearRecurso_sinNombre_responde400() throws Exception {
        mockMvc.perform(post("/api/catalog/resources")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"resourceType\":\"EQUIPO\",\"stockCupo\":3}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void crearRecurso_valido_responde201() throws Exception {
        mockMvc.perform(post("/api/catalog/resources")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Osciloscopio\",\"resourceType\":\"EQUIPO\",\"stockCupo\":3}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").isNumber())
                .andExpect(jsonPath("$.name").value("Osciloscopio"));
    }

    @Test
    void actualizarStockA0_publicaAlertaDeStockAgotado() throws Exception {
        Long id = guardarRecurso(2);

        mockMvc.perform(put("/api/catalog/resources/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"stockCupo\":0}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.stockCupo").value(0));

        verify(rabbitTemplate).convertAndSend(eq("cmd.topic"), eq("email.stock-agotado"), contains("STOCK_AGOTADO"), any(CorrelationData.class));
    }

    @Test
    void actualizarStockPositivo_noPublicaAlerta() throws Exception {
        Long id = guardarRecurso(2);

        mockMvc.perform(put("/api/catalog/resources/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"stockCupo\":5}"))
                .andExpect(status().isOk());

        verify(rabbitTemplate, never()).convertAndSend(anyString(), anyString(), anyString(), any(CorrelationData.class));
    }

    @Test
    void actualizarStockNegativo_responde400() throws Exception {
        Long id = guardarRecurso(2);

        mockMvc.perform(put("/api/catalog/resources/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"stockCupo\":-1}"))
                .andExpect(status().isBadRequest());
    }

    private Long guardarRecurso(int stock) {
        CatalogResource recurso = new CatalogResource();
        recurso.setName("Multimetro");
        recurso.setResourceType(ResourceType.EQUIPO);
        recurso.setStockCupo(stock);
        return repository.save(recurso).getId();
    }
}
