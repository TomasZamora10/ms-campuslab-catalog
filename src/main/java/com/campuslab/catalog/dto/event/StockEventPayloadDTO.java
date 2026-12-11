package com.campuslab.catalog.dto.event;

import com.campuslab.catalog.model.CatalogResource;

/**
 * Payload del topico catalog.stock.events: estado del stock/cupo de un
 * recurso despues de un cambio.
 *
 * @param stockAnterior null cuando el recurso se acaba de crear
 * @param agotado       true si el recurso quedo sin stock/cupo
 */
public record StockEventPayloadDTO(
        Long recursoId,
        String nombre,
        String tipo,
        Integer stockAnterior,
        Integer stockActual,
        boolean agotado
) {

    public static StockEventPayloadDTO from(CatalogResource recurso, Integer stockAnterior) {
        Integer actual = recurso.getStockCupo();
        return new StockEventPayloadDTO(
                recurso.getId(),
                recurso.getName(),
                recurso.getResourceType() != null ? recurso.getResourceType().name() : null,
                stockAnterior,
                actual,
                actual != null && actual <= 0);
    }
}
