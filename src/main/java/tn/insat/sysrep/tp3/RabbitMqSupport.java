package tn.insat.sysrep.tp3;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

/*
Shared RabbitMQ helpers used by all processes in this TP.
This keeps connection setup and exchange declarations identical everywhere.
 */
final class RabbitMqSupport {
    private RabbitMqSupport() {}

    static Connection newConnection() throws Exception {
        // The host is configurable so the same jar works both in Docker and locally.
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(MessagingConfig.RABBITMQ_HOST);
        return factory.newConnection();
    }

    static void declareTopology(Channel channel) throws IOException {
        // FANOUT means RabbitMQ copies a published message to every queue bound to the exchange.
        // durable=true keeps the exchange definition available while RabbitMQ is running/restarted.
        channel.exchangeDeclare(MessagingConfig.WRITE_EXCHANGE, BuiltinExchangeType.FANOUT, true);
        channel.exchangeDeclare(MessagingConfig.READ_EXCHANGE, BuiltinExchangeType.FANOUT, true);
    }

    static String declareReplyQueue(Channel channel) throws IOException {
        // Empty name asks RabbitMQ to generate a unique queue name.
        // exclusive=true and autoDelete=true make it private to this client run.
        return channel.queueDeclare("", false, true, true, null).getQueue();
    }

    static AMQP.BasicProperties requestProperties(String replyQueue, String correlationId) {
        // replyTo tells replicas where to answer; correlationId identifies this request.
        return new AMQP.BasicProperties.Builder()
                .replyTo(replyQueue)
                .correlationId(correlationId)
                .build();
    }

    static AMQP.BasicProperties responseProperties(String correlationId) {
        // The response keeps the same correlation id so the client can match it to its request.
        return new AMQP.BasicProperties.Builder()
                .correlationId(correlationId)
                .build();
    }

    static String newCorrelationId() {
        // UUID is enough here because ids only need to be unique across client requests.
        return UUID.randomUUID().toString();
    }

    static void publishUtf8(Channel channel, String exchange, String routingKey,
            AMQP.BasicProperties properties, String message) throws IOException {
        // All processes encode/decode messages with UTF-8 to avoid platform-default differences.
        channel.basicPublish(exchange, routingKey, properties, message.getBytes(StandardCharsets.UTF_8));
    }
}
