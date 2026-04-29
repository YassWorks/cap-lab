package tn.insat.sysrep.tp3;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;

public class ClientWriter {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: java ClientWriter <lineNumber> <text>");
            System.exit(1);
        }

        String lineNumber = args[0];
        String text = String.join(" ", Arrays.copyOfRange(args, 1, args.length));

        try (Connection connection = RabbitMqSupport.newConnection(); Channel channel = connection.createChannel()) {
            RabbitMqSupport.declareTopology(channel);

            String replyQueue = RabbitMqSupport.declareReplyQueue(channel);
            String correlationId = RabbitMqSupport.newCorrelationId();
            AMQP.BasicProperties props = RabbitMqSupport.requestProperties(replyQueue, correlationId);

            String message = Protocol.writeCommand(lineNumber, text);
            RabbitMqSupport.publishUtf8(channel, MessagingConfig.WRITE_EXCHANGE, "", props, message);
            System.out.println("Published: line " + lineNumber + " -> \"" + text + "\"");

            int acknowledgements = waitForAcknowledgements(channel, replyQueue, correlationId);
            if (acknowledgements == MessagingConfig.REPLICA_COUNT) {
                System.out.println("Write confirmed by all " + MessagingConfig.REPLICA_COUNT + " replicas (strong consistency path). ");
            } else if (acknowledgements >= MessagingConfig.MAJORITY_THRESHOLD) {
                System.out.println("Write confirmed by a majority (" + acknowledgements + "/" + MessagingConfig.REPLICA_COUNT
                        + "). Availability is preserved, but one replica may lag.");
            } else {
                System.out.println("WARNING: only " + acknowledgements + "/" + MessagingConfig.REPLICA_COUNT
                        + " replicas acknowledged before timeout.");
            }
        }
    }

    private static int waitForAcknowledgements(Channel channel, String replyQueue, String correlationId) throws Exception {
        int acknowledgements = 0;
        long deadline = System.currentTimeMillis() + MessagingConfig.TIMEOUT_MILLIS;

        while (acknowledgements < MessagingConfig.REPLICA_COUNT && System.currentTimeMillis() < deadline) {
            GetResponse response = channel.basicGet(replyQueue, true);
            if (response == null) {
                Thread.sleep(100);
                continue;
            }

            if (!correlationId.equals(response.getProps().getCorrelationId())) {
                continue;
            }

            String ack = new String(response.getBody(), StandardCharsets.UTF_8);
            if (ack.startsWith(Protocol.ACK + "|")) {
                acknowledgements++;
                System.out.println("  " + ack);
            }
        }
        return acknowledgements;
    }
}
