package tn.insat.sysrep.tp3;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;

public class ClientWriter {

    private static final String RABBITMQ_HOST = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
    private static final String WRITE_EXCHANGE = "replication-write-exchange";
    private static final int QUORUM_SIZE = 3;
    private static final int TIMEOUT_SECONDS = 10;

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: java ClientWriter <lineNumber> <text>");
            System.exit(1);
        }

        String lineNumber = args[0];
        String text = String.join(" ", java.util.Arrays.copyOfRange(args, 1, args.length));

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);

        try (Connection connection = factory.newConnection(); Channel channel = connection.createChannel()) {

            channel.exchangeDeclare(WRITE_EXCHANGE, BuiltinExchangeType.FANOUT, true);

            String replyQueue = channel.queueDeclare().getQueue();

            String correlationId = UUID.randomUUID().toString();
            String message = "WRITE|" + lineNumber + "|" + text;

            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .replyTo(replyQueue)
                    .correlationId(correlationId)
                    .build();

            channel.basicPublish(WRITE_EXCHANGE, "", props,
                    message.getBytes(StandardCharsets.UTF_8));

            System.out.println("Published: line " + lineNumber + " -> \"" + text + "\"");

            int acksReceived = 0;
            long deadline = System.currentTimeMillis() + TIMEOUT_SECONDS * 1000;

            while (acksReceived < QUORUM_SIZE && System.currentTimeMillis() < deadline) {
                GetResponse response = channel.basicGet(replyQueue, true);
                if (response != null) {
                    String ack = new String(response.getBody(), StandardCharsets.UTF_8);
                    System.out.println("  ACK: " + ack);
                    acksReceived++;
                } else {
                    Thread.sleep(100);
                }
            }

            if (acksReceived >= QUORUM_SIZE) {
                System.out.println("Write confirmed by all " + QUORUM_SIZE + " replicas (consistent).");
            } else {
                System.out.println("WARNING: Only " + acksReceived + "/" + QUORUM_SIZE
                        + " replicas acknowledged within timeout.");
            }
        }
    }
}
