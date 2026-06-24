package br.com.petfriends.pedidos.application.api;

import br.com.petfriends.pedidos.application.events.PedidoCriadoEvent;
import br.com.petfriends.pedidos.infrastructure.messaging.PedidoEventPublisher;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/pedidos")
public class PedidoController {

    private final PedidoEventPublisher publisher;

    public PedidoController(PedidoEventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping
    public String criar(@RequestBody PedidoCriadoEventRequest request) {
        var event = new PedidoCriadoEvent(
                UUID.randomUUID().toString(),
                Instant.now(),
                UUID.randomUUID().toString(),
                request.clienteId(),
                request.itens()
        );
        publisher.publishPedidoCriado(event.pedidoId(), event);
        return "Pedido criado com id: " + event.pedidoId();
    }

    public record PedidoCriadoEventRequest(String clienteId, List<PedidoCriadoEvent.Item> itens) {}
}
