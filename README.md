# CAP Lab - Availability and Consistency with RabbitMQ

This project implements the TP prototype described in `assignment/TP CAP Disponibilite et consistance v2.pdf`.

The application simulates data replication on three replicas. Each replica is a separate Java process with its own text file under `data/replicaN/data.txt`. RabbitMQ is used as the message-oriented middleware between clients and replicas.

## What Was Completed

- Implemented `ClientWriter` to publish write requests to all replicas through a RabbitMQ fanout exchange.
- Implemented `Replica` as a single reusable program launched with an id: `java Replica 1`, `java Replica 2`, or `java Replica 3`.
- Implemented `ClientReader` for the original `READ_LAST` request.
- Implemented `ClientReaderV2` for the required `READ_ALL` request and majority voting.
- Added replica ids to read responses so `ClientReaderV2` can group lines by source replica correctly.
- Factored shared logic into small reusable classes instead of duplicating protocol and RabbitMQ code.
- Added English comments around the non-obvious CAP/RabbitMQ behavior.
- Updated Docker Compose with a dedicated `client-reader-v2` tool service and exposed RabbitMQ port `5672` for local Java runs.

## Architecture

```text
ClientWriter  -- WRITE(line) --> RabbitMQ fanout --> Replica 1 --> data/replica1/data.txt
                                           |-------> Replica 2 --> data/replica2/data.txt
                                           |-------> Replica 3 --> data/replica3/data.txt

ClientReader  -- READ_LAST ----> RabbitMQ fanout --> replicas reply with their last line
ClientReaderV2 -- READ_ALL ----> RabbitMQ fanout --> replicas reply line by line + END
```

## Code Structure

- `ClientWriter.java`: sends `WRITE|lineNumber|text` messages and waits for replica acknowledgements.
- `ClientReader.java`: sends `READ_LAST` and prints last-line responses. Use `FIRST` to stop after the first response for the availability demonstration.
- `ClientReaderV2.java`: sends `READ_ALL`, receives full files line by line, and prints only lines present on a majority of replicas.
- `Replica.java`: consumes write/read requests and updates or reads its local file.
- `MessagingConfig.java`: centralizes exchange names, queue names, replica count, majority threshold, and timeouts.
- `Protocol.java`: centralizes message formats and parsers.
- `RabbitMqSupport.java`: centralizes RabbitMQ connection, topology, properties, and UTF-8 publishing helpers.
- `ReplicaStorage.java`: centralizes local file handling.

## Message Protocol

- Write request: `WRITE|<lineNumber>|<text>`
- Write acknowledgement: `ACK|<replicaId>|<lineNumber>`
- Last-line/full-line response: `LINE|<replicaId>|<line>`
- End of full-file response: `END|<replicaId>`
- Read commands: `READ_LAST`, `READ_ALL`

## Important CAP Behavior

Replica queues are intentionally non-durable and auto-delete. This is deliberate.

If `replica-2` is stopped, its RabbitMQ queues disappear. New fanout writes are delivered only to the replicas that are currently alive. When `replica-2` starts again, it does not automatically receive the missed messages. This matches the TP scenario where a failed replica comes back with stale local data.

This lets the project demonstrate both sides of the TP:

- Availability: `ClientReader FIRST` can return data even if one replica is down.
- Consistency compromise: `ClientReaderV2` reads all available replica files and displays only lines that appear in the majority.

## Requirements

- Docker and Docker Compose
- Or Java 17 + Maven + a running RabbitMQ instance

## Build

```bash
mvn -DskipTests package
```

## Run With Docker Compose

Start RabbitMQ and the three replicas:

```bash
docker compose up -d --build
```

Write two lines:

```bash
docker compose --profile tools run --rm client-writer 1 "Texte message1"
docker compose --profile tools run --rm client-writer 2 "Texte message2"
```

Read the last line from replicas:

```bash
docker compose --profile tools run --rm client-reader
```

Read only the first available last-line response:

```bash
docker compose --profile tools run --rm client-reader FIRST
```

Read all files and display the majority result:

```bash
docker compose --profile tools run --rm client-reader-v2
```

Inspect replica files:

```bash
cat data/replica1/data.txt
cat data/replica2/data.txt
cat data/replica3/data.txt
```

RabbitMQ management UI:

```text
http://localhost:15672
user: guest
password: guest
```

## TP Scenario: Replica Failure and Majority Read

Start from a clean run:

```bash
docker compose down
docker compose up -d --build
```

Write the first two lines while all replicas are running:

```bash
docker compose --profile tools run --rm client-writer 1 "Texte message1"
docker compose --profile tools run --rm client-writer 2 "Texte message2"
```

Stop replica 2 to simulate a failure:

```bash
docker compose stop replica-2
```

Write two more lines while replica 2 is down:

```bash
docker compose --profile tools run --rm client-writer 3 "Texte message3"
docker compose --profile tools run --rm client-writer 4 "Texte message4"
```

Restart replica 2:

```bash
docker compose start replica-2
```

Check the three files:

```bash
cat data/replica1/data.txt && echo "---"
cat data/replica2/data.txt && echo "---"
cat data/replica3/data.txt
```

Expected result:

- Replica 1 has lines 1, 2, 3, and 4.
- Replica 2 has only lines 1 and 2 because it missed writes while stopped.
- Replica 3 has lines 1, 2, 3, and 4.

Run majority voting:

```bash
docker compose --profile tools run --rm client-reader-v2
```

Expected majority output:

- Lines 1 and 2 appear on all three replicas: `3/3`.
- Lines 3 and 4 appear on replicas 1 and 3: `2/3`.
- Since `2/3` is a majority, `ClientReaderV2` displays them.
