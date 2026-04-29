package tn.insat.sysrep.tp3;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;

public class ClientReader {

    public static void main(String[] args) throws Exception {
        boolean firstOnly = args.length > 0 && "FIRST".equalsIgnoreCase(args[0]);

        try (Connection connection = RabbitMqSupport.newConnection(); Channel channel = connection.createChannel()) {
            RabbitMqSupport.declareTopology(channel);

            String replyQueue = RabbitMqSupport.declareReplyQueue(channel);
            String correlationId = RabbitMqSupport.newCorrelationId();
            AMQP.BasicProperties props = RabbitMqSupport.requestProperties(replyQueue, correlationId);

            RabbitMqSupport.publishUtf8(channel, MessagingConfig.READ_EXCHANGE, "", props, Protocol.READ_LAST);
            System.out.println("Sent: " + Protocol.READ_LAST + (firstOnly ? " (first response mode)" : " (waiting for replicas)"));

            List<Protocol.ReplicaLine> responses = waitForLastLines(channel, replyQueue, correlationId, firstOnly);
            System.out.println("\n--- Last-line responses (" + responses.size() + "/" + MessagingConfig.REPLICA_COUNT + ") ---");
            for (Protocol.ReplicaLine response : responses) {
                System.out.println("Replica " + response.replicaId() + ": " + response.line());
            }
        }
    }

    private static List<Protocol.ReplicaLine> waitForLastLines(Channel channel, String replyQueue,
            String correlationId, boolean firstOnly) throws Exception {
        List<Protocol.ReplicaLine> responses = new ArrayList<>();
        long deadline = System.currentTimeMillis() + MessagingConfig.TIMEOUT_MILLIS;

        while (responses.size() < MessagingConfig.REPLICA_COUNT && System.currentTimeMillis() < deadline) {
            GetResponse response = channel.basicGet(replyQueue, true);
            if (response == null) {
                Thread.sleep(100);
                continue;
            }

            if (!correlationId.equals(response.getProps().getCorrelationId())) {
                continue;
            }

            String message = new String(response.getBody(), StandardCharsets.UTF_8);
            if (message.startsWith(Protocol.LINE + "|")) {
                responses.add(Protocol.parseLine(message));
                if (firstOnly) {
                    break;
                }
            }
        }
        return responses;
    }
}
