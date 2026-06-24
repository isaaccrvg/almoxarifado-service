package br.com.petfriends.almoxarifado.application.events;

import java.time.Instant;
import java.util.List;

public record PedidoCriadoEvent(
    String eventId,
    Instant occurredAt,
    String pedidoId,
    String clienteId,
    List<Item> itens
) {
    public record Item(String produtoId, int quantidade) {}
}
