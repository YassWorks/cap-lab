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
        // FIRST mode demonstrates availability: the client can stop as soon as
        // one live replica answers, instead of waiting for every replica.
        boolean firstOnly = args.length > 0 && "FIRST".equalsIgnoreCase(args[0]);

        try (Connection connection = RabbitMqSupport.newConnection(); Channel channel = connection.createChannel()) {
            RabbitMqSupport.declareTopology(channel);

            // Read requests use the same request/reply pattern as writes:
            // the request is broadcast, and each replica answers on this private queue.
            String replyQueue = RabbitMqSupport.declareReplyQueue(channel);
            String correlationId = RabbitMqSupport.newCorrelationId();
            AMQP.BasicProperties props = RabbitMqSupport.requestProperties(replyQueue, correlationId);

            // READ_LAST asks every replica to read only the last line of its local file.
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
            // We poll instead of registering an asynchronous callback so the program
            // can finish naturally after enough replies or after the timeout.
            GetResponse response = channel.basicGet(replyQueue, true);
            if (response == null) {
                Thread.sleep(100);
                continue;
            }

            // Multiple clients can run at the same time; correlation id keeps
            // this client from mixing another request's answer with its own.
            if (!correlationId.equals(response.getProps().getCorrelationId())) {
                continue;
            }

            String message = new String(response.getBody(), StandardCharsets.UTF_8);
            if (message.startsWith(Protocol.LINE + "|")) {
                responses.add(Protocol.parseLine(message));
                if (firstOnly) {
                    // In FIRST mode, one answer is enough to show that replication
                    // improves read availability when a replica is down.
                    break;
                }
            }
        }
        return responses;
    }
}
