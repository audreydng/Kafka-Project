"""
consumer.py
-----------
Reads messages from the DESTINATION Kafka cluster (local Docker cluster)
and persists them into MongoDB.

Flow:  [Local Kafka: product_view_local]  -->  [MongoDB: kafka_pipeline.product_view]
"""

import json
import sys
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException
from pymongo import MongoClient, errors as mongo_errors
from loguru import logger

# Add project root to path
sys.path.insert(0, ".")
from config import DestKafkaConfig, MongoConfig


# ─────────────────────────────────────────────
# Globals
# ─────────────────────────────────────────────
running = True
stats   = {"consumed": 0, "saved": 0, "errors": 0}
BATCH_SIZE    = 50    # insert in batches for efficiency
FLUSH_TIMEOUT = 5.0   # seconds to wait before flushing partial batch


def shutdown_handler(sig, frame):
    global running
    logger.warning(f"Signal {sig} received – shutting down consumer gracefully …")
    running = False




# ─────────────────────────────────────────────
# MongoDB helpers
# ─────────────────────────────────────────────
def get_mongo_collection():
    client     = MongoClient(MongoConfig.URI, serverSelectionTimeoutMS=5000)
    db         = client[MongoConfig.DB]
    collection = db[MongoConfig.COLLECTION]
    # Ensure indexes for common query patterns
    collection.create_index("_ingested_at")
    collection.create_index([("product_id", 1)], sparse=True)
    logger.info(f"Connected to MongoDB → {MongoConfig.DB}.{MongoConfig.COLLECTION}")
    return collection


def flush_batch(collection, batch: list, consumer) -> None:
    """Insert a batch of documents and commit Kafka offsets."""
    if not batch:
        return
    try:
        result = collection.insert_many(batch, ordered=False)
        stats["saved"] += len(result.inserted_ids)
        consumer.commit(asynchronous=False)
        logger.info(
            f"[MONGO] Inserted {len(result.inserted_ids)} docs "
            f"| Total saved={stats['saved']}"
        )
    except mongo_errors.BulkWriteError as bwe:
        # Partial success – some docs may have duplicate _id
        inserted = bwe.details.get("nInserted", 0)
        stats["saved"]  += inserted
        stats["errors"] += len(bwe.details.get("writeErrors", []))
        logger.warning(f"BulkWriteError: {inserted} inserted, errors={bwe.details.get('writeErrors')}")
        consumer.commit(asynchronous=False)
    except mongo_errors.PyMongoError as exc:
        stats["errors"] += len(batch)
        logger.error(f"MongoDB error during batch insert: {exc}")
    finally:
        batch.clear()


# ─────────────────────────────────────────────
# Main pipeline
# ─────────────────────────────────────────────
def run():
    logger.info("=" * 60)
    logger.info("  KAFKA → MONGODB SINK")
    logger.info("=" * 60)
    logger.info(f"  Source : {DestKafkaConfig.BOOTSTRAP_SERVERS}")
    logger.info(f"  Topic  : {DestKafkaConfig.TOPIC}")
    logger.info(f"  Mongo  : {MongoConfig.URI}")
    logger.info(f"  DB     : {MongoConfig.DB}.{MongoConfig.COLLECTION}")
    logger.info(f"  Batch  : {BATCH_SIZE} messages")
    logger.info("=" * 60)

    collection = get_mongo_collection()
    consumer   = Consumer(DestKafkaConfig.consumer_conf())
    consumer.subscribe([DestKafkaConfig.TOPIC])
    logger.info(f"Subscribed to topic: {DestKafkaConfig.TOPIC}")

    batch          = []
    last_flush_at  = datetime.now(timezone.utc)

    try:
        while running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                # Flush partial batch if timeout exceeded
                elapsed = (datetime.now(timezone.utc) - last_flush_at).total_seconds()
                if batch and elapsed >= FLUSH_TIMEOUT:
                    logger.debug(f"Timeout flush: {len(batch)} docs")
                    flush_batch(collection, batch, consumer)
                    last_flush_at = datetime.now(timezone.utc)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(
                        f"End of partition: {msg.topic()} "
                        f"[{msg.partition()}] @ offset {msg.offset()}"
                    )
                else:
                    raise KafkaException(msg.error())
                continue

            # ── Valid message ────────────────────────────────────
            stats["consumed"] += 1
            raw_value = msg.value()

            try:
                document = json.loads(raw_value)
            except (json.JSONDecodeError, TypeError):
                # Store raw bytes as string if not JSON
                document = {"_raw": raw_value.decode("utf-8", errors="replace")}

            # Enrich with Kafka metadata
            document["_kafka"] = {
                "topic":     msg.topic(),
                "partition": msg.partition(),
                "offset":    msg.offset(),
                "key":       msg.key().decode("utf-8", errors="replace") if msg.key() else None,
            }
            document["_ingested_at"] = datetime.now(timezone.utc)

            batch.append(document)
            logger.info(
                f"[SINK] Consumed message #{stats['consumed']} "
                f"topic={msg.topic()} partition={msg.partition()} offset={msg.offset()} "
                f"key={document['_kafka']['key']} batch_size={len(batch)}"
            )

            # Flush when batch is full
            if len(batch) >= BATCH_SIZE:
                flush_batch(collection, batch, consumer)
                last_flush_at = datetime.now(timezone.utc)

    except KafkaException as exc:
        logger.error(f"Kafka error: {exc}")
    finally:
        # Final flush of remaining messages
        if batch:
            logger.info(f"Final flush: {len(batch)} remaining docs")
            flush_batch(collection, batch, consumer)

        consumer.close()
        logger.info(
            f"Consumer stopped. "
            f"Consumed={stats['consumed']} Saved={stats['saved']} Errors={stats['errors']}"
        )


if __name__ == "__main__":
    run()
