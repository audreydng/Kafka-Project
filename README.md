# Kafka Pipeline Setup

Pipeline:

```text
External Kafka -> Local Kafka -> MongoDB
product_view   -> product_view_local -> kafka_pipeline.product_view
```

## Setup

Create the Docker network:

```bash
docker network create streaming-network --driver bridge
```

Start Kafka, AKHQ, and MongoDB:

```bash
docker compose up -d
docker compose ps
```

Install Python dependencies:

```bash
python3 -m venv venv
source venv/bin/activate
python -m pip install -r requirements.txt
```

Create the environment file:

```bash
cp .env.example .env
```

Edit `.env` and fill in the external Kafka credentials.

For running Python on your host machine, keep these local Kafka values:

```env
DEST_BOOTSTRAP_SERVERS=localhost:9094,localhost:9194,localhost:9294
DEST_SECURITY_PROTOCOL=PLAINTEXT
MONGO_URI=mongodb://localhost:27017
```

## Run

Run the full pipeline:

```bash
source venv/bin/activate
python main.py
```

Run only one stage:

```bash
python main.py --producer
python main.py --consumer
```

## Realtime Logs

Logs are printed to the terminal and written to:

```text
logs/pipeline.log
```

Follow the log file:

```bash
tail -f logs/pipeline.log
```

Each message logs these events:

```text
[SOURCE] Consumed message ...
[PRODUCER] Delivered message ...
[SINK] Consumed message ...
[MONGO] Inserted ... docs ...
```

## Quick Checks

AKHQ:

```text
http://localhost:8180
```

List Kafka topics:

```bash
docker exec -it kafka-0 kafka-topics \
  --bootstrap-server kafka-0:29092 \
  --list
```

Check MongoDB:

```bash
docker exec -it mongodb mongosh
```

```javascript
use kafka_pipeline
db.product_view.countDocuments()
db.product_view.find().sort({ _ingested_at: -1 }).limit(5).pretty()
```

## Reset

```bash
docker compose down -v
docker compose up -d
```
