package br.com.petfriends.transporte.application.consumer;

import br.com.petfriends.transporte.application.events.PedidoCriadoEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class PedidoTransporteConsumer {

    @KafkaListener(topics = "pedidos.pedido-criado.v1")
    public void onMessage(PedidoCriadoEvent event, Acknowledgment ack) {
        System.out.println("[TRANSPORTE]  Pedido recebido para transporte!");
        System.out.println("  -> PedidoId : " + event.pedidoId());
        System.out.println("  -> ClienteId: " + event.clienteId());
        System.out.println("  -> Itens    : " + event.itens());
        ack.acknowledge();
    }
}
