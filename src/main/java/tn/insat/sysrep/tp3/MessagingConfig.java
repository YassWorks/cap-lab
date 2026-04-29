package tn.insat.sysrep.tp3;

/*
Centralizes RabbitMQ names and runtime knobs so clients and replicas stay compatible.
If an exchange name, timeout, or replica count changes, it is changed in one place only.
 */
final class MessagingConfig {
    // Docker Compose sets RABBITMQ_HOST=rabbitmq. Local Java runs use localhost.
    static final String RABBITMQ_HOST = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");

    // Separate exchanges make the architecture easier to reason about:
    // writes and reads are both broadcasts, but they are consumed by different queues.
    static final String WRITE_EXCHANGE = "replication-write-exchange";
    static final String READ_EXCHANGE = "replication-read-exchange";

    // The TP uses exactly three replicas. A majority is therefore two replicas.
    static final int REPLICA_COUNT = 3;
    static final int MAJORITY_THRESHOLD = (REPLICA_COUNT / 2) + 1;

    // The timeout prevents clients from blocking forever when one or more replicas are down.
    static final int TIMEOUT_MILLIS = Integer.parseInt(System.getenv().getOrDefault("CLIENT_TIMEOUT_MS", "10000"));

    private MessagingConfig() {
        // Utility class.
    }

    static String writeQueueName(int replicaId) {
        // Each replica owns a different write queue, all bound to the same fanout exchange.
        return "replica-" + replicaId + "-write-queue";
    }

    static String readQueueName(int replicaId) {
        // Each replica owns a different read queue, all bound to the same fanout exchange.
        return "replica-" + replicaId + "-read-queue";
    }
}
