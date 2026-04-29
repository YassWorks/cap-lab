package tn.insat.sysrep.tp3;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

//Shared RabbitMQ helpers used by all processes in this TP.
final class RabbitMqSupport {
    private RabbitMqSupport() {
    }

    static Connection newConnection() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(MessagingConfig.RABBITMQ_HOST);
        return factory.newConnection();
    }

    static void declareTopology(Channel channel) throws IOException {
        channel.exchangeDeclare(MessagingConfig.WRITE_EXCHANGE, BuiltinExchangeType.FANOUT, true);
        channel.exchangeDeclare(MessagingConfig.READ_EXCHANGE, BuiltinExchangeType.FANOUT, true);
    }

    static String declareReplyQueue(Channel channel) throws IOException {
        return channel.queueDeclare("", false, true, true, null).getQueue();
    }

    static AMQP.BasicProperties requestProperties(String replyQueue, String correlationId) {
        return new AMQP.BasicProperties.Builder()
                .replyTo(replyQueue)
                .correlationId(correlationId)
                .build();
    }

    static AMQP.BasicProperties responseProperties(String correlationId) {
        return new AMQP.BasicProperties.Builder()
                .correlationId(correlationId)
                .build();
    }

    static String newCorrelationId() {
        return UUID.randomUUID().toString();
    }

    static void publishUtf8(Channel channel, String exchange, String routingKey,
            AMQP.BasicProperties properties, String message) throws IOException {
        channel.basicPublish(exchange, routingKey, properties, message.getBytes(StandardCharsets.UTF_8));
    }
}
