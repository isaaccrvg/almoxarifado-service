#!/bin/bash

echo "========================================="
echo "  Criando projetos PetFriends Microsserviços"
echo "========================================="

# ─────────────────────────────────────────────
# docker-compose.yml (raiz)
# ─────────────────────────────────────────────
mkdir -p petfriends
cat > petfriends/docker-compose.yml << 'EOF'
version: '3.7'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    ports:
      - '2181:2181'

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - '9092:9092'
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_MIN_INSYNC_REPLICAS: 1
EOF
echo "✅ docker-compose.yml criado"

# ═══════════════════════════════════════════════
# ██  PEDIDOS-SERVICE
# ═══════════════════════════════════════════════
BASE="petfriends/pedidos-service"
PKG="src/main/java/br/com/petfriends/pedidos"
RES="src/main/resources"

mkdir -p "$BASE/$PKG/application/api"
mkdir -p "$BASE/$PKG/application/events"
mkdir -p "$BASE/$PKG/infrastructure/messaging"
mkdir -p "$BASE/$RES"

# pom.xml
cat > "$BASE/pom.xml" << 'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
        <relativePath/>
    </parent>
    <groupId>br.com.petfriends</groupId>
    <artifactId>pedidos-service</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <properties>
        <java.version>17</java.version>
    </properties>
    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <scope>provided</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
EOF

# application.yml
cat > "$BASE/$RES/application.yml" << 'EOF'
server:
  port: 8081

spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        spring.json.type.mapping: "PedidoCriadoEvent:br.com.petfriends.pedidos.application.events.PedidoCriadoEvent"
EOF

# Main
cat > "$BASE/$PKG/PedidosServiceApplication.java" << 'EOF'
package br.com.petfriends.pedidos;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class PedidosServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(PedidosServiceApplication.class, args);
    }
}
EOF

# Event
cat > "$BASE/$PKG/application/events/PedidoCriadoEvent.java" << 'EOF'
package br.com.petfriends.pedidos.application.events;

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
EOF

# Publisher
cat > "$BASE/$PKG/infrastructure/messaging/PedidoEventPublisher.java" << 'EOF'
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
EOF

# Controller
cat > "$BASE/$PKG/application/api/PedidoController.java" << 'EOF'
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
EOF
echo "✅ pedidos-service criado"

# ═══════════════════════════════════════════════
# ██  ALMOXARIFADO-SERVICE
# ═══════════════════════════════════════════════
BASE="petfriends/almoxarifado-service"
PKG="src/main/java/br/com/petfriends/almoxarifado"
RES="src/main/resources"

mkdir -p "$BASE/$PKG/application/consumer"
mkdir -p "$BASE/$PKG/application/events"
mkdir -p "$BASE/$RES"

# pom.xml
cat > "$BASE/pom.xml" << 'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
        <relativePath/>
    </parent>
    <groupId>br.com.petfriends</groupId>
    <artifactId>almoxarifado-service</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <properties>
        <java.version>17</java.version>
    </properties>
    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <scope>provided</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
EOF

# application.yml
cat > "$BASE/$RES/application.yml" << 'EOF'
server:
  port: 8082

spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: almoxarifado-service
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "br.com.petfriends.*"
        spring.json.value.default.type: "br.com.petfriends.almoxarifado.application.events.PedidoCriadoEvent"
    listener:
      ack-mode: manual
EOF

# Main
cat > "$BASE/$PKG/AlmoxarifadoServiceApplication.java" << 'EOF'
package br.com.petfriends.almoxarifado;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class AlmoxarifadoServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(AlmoxarifadoServiceApplication.class, args);
    }
}
EOF

# Event (cópia local)
cat > "$BASE/$PKG/application/events/PedidoCriadoEvent.java" << 'EOF'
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
EOF

# Consumer
cat > "$BASE/$PKG/application/consumer/PedidoCriadoConsumer.java" << 'EOF'
package br.com.petfriends.almoxarifado.application.consumer;

import br.com.petfriends.almoxarifado.application.events.PedidoCriadoEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class PedidoCriadoConsumer {

    @KafkaListener(topics = "pedidos.pedido-criado.v1")
    public void onMessage(PedidoCriadoEvent event, Acknowledgment ack) {
        System.out.println("[ALMOXARIFADO] ✅ Pedido recebido!");
        System.out.println("  -> PedidoId : " + event.pedidoId());
        System.out.println("  -> ClienteId: " + event.clienteId());
        System.out.println("  -> Itens    : " + event.itens());
        ack.acknowledge();
    }
}
EOF
echo "✅ almoxarifado-service criado"

# ═══════════════════════════════════════════════
# ██  TRANSPORTE-SERVICE
# ═══════════════════════════════════════════════
BASE="petfriends/transporte-service"
PKG="src/main/java/br/com/petfriends/transporte"
RES="src/main/resources"

mkdir -p "$BASE/$PKG/application/consumer"
mkdir -p "$BASE/$PKG/application/events"
mkdir -p "$BASE/$RES"

# pom.xml
cat > "$BASE/pom.xml" << 'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
        <relativePath/>
    </parent>
    <groupId>br.com.petfriends</groupId>
    <artifactId>transporte-service</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <properties>
        <java.version>17</java.version>
    </properties>
    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <scope>provided</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
EOF

# application.yml
cat > "$BASE/$RES/application.yml" << 'EOF'
server:
  port: 8083

spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: transporte-service
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "br.com.petfriends.*"
        spring.json.value.default.type: "br.com.petfriends.transporte.application.events.PedidoCriadoEvent"
    listener:
      ack-mode: manual
EOF

# Main
cat > "$BASE/$PKG/TransporteServiceApplication.java" << 'EOF'
package br.com.petfriends.transporte;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class TransporteServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(TransporteServiceApplication.class, args);
    }
}
EOF

# Event
cat > "$BASE/$PKG/application/events/PedidoCriadoEvent.java" << 'EOF'
package br.com.petfriends.transporte.application.events;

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
EOF

# Consumer
cat > "$BASE/$PKG/application/consumer/PedidoTransporteConsumer.java" << 'EOF'
package br.com.petfriends.transporte.application.consumer;

import br.com.petfriends.transporte.application.events.PedidoCriadoEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class PedidoTransporteConsumer {

    @KafkaListener(topics = "pedidos.pedido-criado.v1")
    public void onMessage(PedidoCriadoEvent event, Acknowledgment ack) {
        System.out.println("[TRANSPORTE] ✅ Pedido recebido para transporte!");
        System.out.println("  -> PedidoId : " + event.pedidoId());
        System.out.println("  -> ClienteId: " + event.clienteId());
        System.out.println("  -> Itens    : " + event.itens());
        ack.acknowledge();
    }
}
EOF
echo "✅ transporte-service criado"

# ─────────────────────────────────────────────
# README final
# ─────────────────────────────────────────────
cat > petfriends/README.md << 'EOF'
# PetFriends - Microsserviços com Kafka

## Como rodar

### 1. Subir o Kafka
```bash
docker-compose up -d
