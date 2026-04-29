package tn.insat.sysrep.tp3;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;

//Encapsulates local replica file access so message-handling code stays focused on RabbitMQ.
final class ReplicaStorage {
    private final int replicaId;
    private final Path dataFile;

    ReplicaStorage(int replicaId) throws IOException {
        this.replicaId = replicaId;
        String defaultRoot = System.getProperty("os.name", "").toLowerCase().contains("win") ? "data" : "/data";
        Path dataRoot = Paths.get(System.getenv().getOrDefault("DATA_ROOT", defaultRoot));
        Path dataDir = dataRoot.resolve("replica" + replicaId);
        Files.createDirectories(dataDir);
        this.dataFile = dataDir.resolve("data.txt");
        if (!Files.exists(dataFile)) {
            Files.createFile(dataFile);
        }
    }

    synchronized void append(String lineNumber, String text) throws IOException {
        String entry = lineNumber + " " + text;
        Files.writeString(dataFile, entry + System.lineSeparator(),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    synchronized String readLastLine() throws IOException {
        List<String> lines = readAllLines();
        return lines.isEmpty() ? "" : lines.get(lines.size() - 1);
    }

    synchronized List<String> readAllLines() throws IOException {
        return Files.readAllLines(dataFile);
    }

    Path dataFile() {
        return dataFile;
    }

    int replicaId() {
        return replicaId;
    }
}
