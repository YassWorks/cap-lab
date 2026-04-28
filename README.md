# TP3 — Distributed Replication with RabbitMQ

## Architecture

- **RabbitMQ**: Message broker (MoM)
- **3 Replicas**: Separate processes (containers), each maintains its own copy of a text file
- **ClientWriter**: Publishes write requests, waits for quorum ACKs (consistency)
- **ClientReader**: Publishes read requests, collects responses from all replicas

```
                   ┌──────────────┐
                   │   RabbitMQ   │
                   │  (broker)    │
                   └──┬──┬──┬──┬──┘
          fanout      │  │  │  │       fanout
    write-exchange ───┘  │  │  └─── read-exchange
                         │  │
         ┌───────────────┘  └───────────────┐
         ▼                  ▼               ▼
   ┌──────────┐     ┌──────────┐     ┌──────────┐
   │ Replica1 │     │ Replica2 │     │ Replica3 │
   │ /data/r1 │     │ /data/r2 │     │ /data/r3 │
   └──────────┘     └──────────┘     └──────────┘
```

## Requirements

- Docker + Docker Compose

## Quick Start

```bash
# Build images and start replicas + RabbitMQ
docker compose up -d --build

# Wait a few seconds for everything to be ready, then:

# Write a line (Q1)
docker compose --profile tools run --rm client-writer 1 "Texte message1"
docker compose --profile tools run --rm client-writer 2 "Texte message2"

# Read last line from each replica (Q4)
docker compose --profile tools run --rm client-reader READ_LAST

# Verify all replica files are identical (Q3)
cat data/replica1/data.txt && echo "---"
cat data/replica2/data.txt && echo "---"
cat data/replica3/data.txt
```

## Commands Reference

### Start / Stop

```bash
docker compose up -d             # Start broker + 3 replicas
docker compose down              # Stop everything
docker compose restart           # Restart replicas
docker compose stop replica-2    # Simulate a replica failure
docker compose start replica-2   # Bring failed replica back
```

### Write (ClientWriter)

```bash
docker compose --profile tools run --rm client-writer <lineNumber> <text>
```

### Read (ClientReader)

```bash
# Read the last line from each replica
docker compose --profile tools run --rm client-reader READ_LAST

# Read all lines from each replica
docker compose --profile tools run --rm client-reader READ_ALL
```

### Inspect data

```bash
cat data/replica1/data.txt
cat data/replica2/data.txt
cat data/replica3/data.txt
diff data/replica1/data.txt data/replica2/data.txt
```

### View RabbitMQ management UI

Open http://localhost:15672 (guest/guest)
