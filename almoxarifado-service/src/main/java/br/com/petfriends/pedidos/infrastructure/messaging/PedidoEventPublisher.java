package br.com.petfriends.pedidos.infrastructure.messaging;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class PedidoEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public PedidoEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishPedidoCriado(String pedidoId, Object eventPayload) {
        kafkaTemplate.send("pedidos.pedido-criado.v1", pedidoId, eventPayload);
        System.out.println("[PEDIDOS] Evento publicado para pedidoId: " + pedidoId);
    }
}
