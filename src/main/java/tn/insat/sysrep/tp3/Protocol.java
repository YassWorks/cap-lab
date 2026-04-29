package tn.insat.sysrep.tp3;

/*
Defines the small text protocol exchanged through RabbitMQ.
Keeping it in one place avoids incompatible message formats between processes.
*/
final class Protocol {
    // Message keywords. Keeping them as constants prevents typos across processes.
    static final String WRITE = "WRITE";
    static final String READ_LAST = "READ_LAST";
    static final String READ_ALL = "READ_ALL";
    static final String ACK = "ACK";
    static final String LINE = "LINE";
    static final String END = "END";
    private static final String SEP = "|";

    private Protocol() {
        // Utility class.
    }

    static String writeCommand(String lineNumber, String text) {
        // The text can contain spaces because fields are separated with '|', not whitespace.
        return WRITE + SEP + lineNumber + SEP + text;
    }

    static WriteCommand parseWriteCommand(String message) {
        // Limit the split to 3 pieces so a '|' inside the text is preserved as part of the text.
        String[] parts = message.split("\\|", 3);
        if (parts.length != 3 || !WRITE.equals(parts[0])) {
            throw new IllegalArgumentException("Invalid WRITE message: " + message);
        }
        return new WriteCommand(parts[1], parts[2]);
    }

    static String ack(int replicaId, String lineNumber) {
        // ACK tells the writer which replica accepted which logical line number.
        return ACK + SEP + replicaId + SEP + lineNumber;
    }

    static String line(int replicaId, String line) {
        // Read responses include replicaId so the reader can group interleaved messages correctly.
        return LINE + SEP + replicaId + SEP + line;
    }

    static String end(int replicaId) {
        // END marks that one replica has finished streaming its complete file.
        return END + SEP + replicaId;
    }

    static ReplicaLine parseLine(String message) {
        // Limit to 3 parts so the file line is not corrupted if it contains '|'.
        String[] parts = message.split("\\|", 3);
        if (parts.length != 3 || !LINE.equals(parts[0])) {
            throw new IllegalArgumentException("Invalid LINE message: " + message);
        }
        return new ReplicaLine(Integer.parseInt(parts[1]), parts[2]);
    }

    static Integer parseEndReplicaId(String message) {
        // Returns null for non-END messages, which keeps the caller's loop simple.
        String[] parts = message.split("\\|", 2);
        if (parts.length == 2 && END.equals(parts[0])) {
            return Integer.parseInt(parts[1]);
        }
        return null;
    }

    // Small immutable data carriers make parsed messages explicit and type-safe.
    record WriteCommand(String lineNumber, String text) {
    }

    record ReplicaLine(int replicaId, String line) {
    }
}
