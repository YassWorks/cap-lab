package tn.insat.sysrep.tp3;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;

public class ClientReader {

    private static final String RABBITMQ_HOST = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
    private static final String READ_EXCHANGE = "replication-read-exchange";
    private static final int REPLICA_COUNT = 3;
    private static final int TIMEOUT_SECONDS = 10;

    public static void main(String[] args) throws Exception {
        String command = args.length > 0 ? args[0] : "READ_LAST";

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);

        try (Connection connection = factory.newConnection(); Channel channel = connection.createChannel()) {

            channel.exchangeDeclare(READ_EXCHANGE, BuiltinExchangeType.FANOUT, true);

            String replyQueue = channel.queueDeclare().getQueue();

            String correlationId = UUID.randomUUID().toString();

            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .replyTo(replyQueue)
                    .correlationId(correlationId)
                    .build();

            channel.basicPublish(READ_EXCHANGE, "", props,
                    command.getBytes(StandardCharsets.UTF_8));

            System.out.println("Sent: " + command + " (waiting for responses...)");

            List<String> responses = new ArrayList<>();
            long deadline = System.currentTimeMillis() + TIMEOUT_SECONDS * 1000;

            while (responses.size() < REPLICA_COUNT && System.currentTimeMillis() < deadline) {
                GetResponse response = channel.basicGet(replyQueue, true);
                if (response != null) {
                    String msg = new String(response.getBody(), StandardCharsets.UTF_8);
                    if ("END".equals(msg)) {
                        break;
                    }
                    if (msg.startsWith("LINE|")) {
                        responses.add(msg.substring(5));
                    }
                } else {
                    Thread.sleep(100);
                }
            }

            System.out.println("\n--- Responses from Replicas (" + responses.size() + "/" + REPLICA_COUNT + ") ---");
            for (String r : responses) {
                System.out.println("  " + r);
            }
        }
    }
}
