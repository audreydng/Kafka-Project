"""
producer.py
-----------
Reads messages from the SOURCE Kafka cluster (external server)
and re-produces them into the DESTINATION Kafka cluster (local Docker cluster).

Flow:  [External Kafka: product_view]  -->  [Local Kafka: product_view_local]
"""

import json
import sys
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from loguru import logger

# Add project root to path
sys.path.insert(0, ".")
from config import SourceKafkaConfig, DestKafkaConfig


# ─────────────────────────────────────────────
# Globals
# ─────────────────────────────────────────────
running = True
stats = {"consumed": 0, "produced": 0, "errors": 0}


def shutdown_handler(sig, frame):
    global running
    logger.warning(f"Signal {sig} received – shutting down producer gracefully …")
    running = False




# ─────────────────────────────────────────────
# Delivery callback
# ─────────────────────────────────────────────
def delivery_callback(err, msg):
    if err:
        stats["errors"] += 1
        logger.error(f"Delivery failed for key={msg.key()}: {err}")
    else:
        stats["produced"] += 1
        key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
        logger.info(
            f"[PRODUCER] Delivered message #{stats['produced']} "
            f"topic={msg.topic()} partition={msg.partition()} offset={msg.offset()} key={key}"
        )


# ─────────────────────────────────────────────
# Main pipeline
# ─────────────────────────────────────────────
def run():
    logger.info("=" * 60)
    logger.info("  KAFKA FORWARDER  (External → Local)")
    logger.info("=" * 60)
    logger.info(f"  Source : {SourceKafkaConfig.BOOTSTRAP_SERVERS}")
    logger.info(f"  Topic  : {SourceKafkaConfig.TOPIC}")
    logger.info(f"  Dest   : {DestKafkaConfig.BOOTSTRAP_SERVERS}")
    logger.info(f"  Topic  : {DestKafkaConfig.TOPIC}")
    logger.info("=" * 60)

    consumer = Consumer(SourceKafkaConfig.consumer_conf())
    producer = Producer(DestKafkaConfig.producer_conf())

    consumer.subscribe([SourceKafkaConfig.TOPIC])
    logger.info(f"Subscribed to source topic: {SourceKafkaConfig.TOPIC}")

    try:
        while running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                # No new message – flush pending produce calls
                producer.poll(0)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(
                        f"End of partition reached: {msg.topic()} "
                        f"[{msg.partition()}] @ offset {msg.offset()}"
                    )
                elif msg.error():
                    raise KafkaException(msg.error())
                continue

            # ── Got a valid message ──────────────────────────────
            stats["consumed"] += 1
            raw_value = msg.value()
            raw_key   = msg.key()
            key_text = raw_key.decode("utf-8", errors="replace") if raw_key else None

            logger.info(
                f"[SOURCE] Consumed message #{stats['consumed']} "
                f"topic={msg.topic()} partition={msg.partition()} offset={msg.offset()} key={key_text}"
            )

            # Optionally enrich / transform the message here
            try:
                payload = json.loads(raw_value)
                # Add pipeline metadata
                payload["_pipeline"] = {
                    "source_topic":     SourceKafkaConfig.TOPIC,
                    "source_partition": msg.partition(),
                    "source_offset":    msg.offset(),
                }
                forward_value = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            except (json.JSONDecodeError, TypeError):
                # If not JSON, forward as-is
                forward_value = raw_value

            # Produce to local cluster
            producer.produce(
                topic     = DestKafkaConfig.TOPIC,
                key       = raw_key,
                value     = forward_value,
                callback  = delivery_callback,
            )
            producer.poll(0)   # Trigger delivery callbacks without blocking

            # Commit source offset after successful produce queue
            consumer.commit(asynchronous=False)

            if stats["consumed"] % 50 == 0:
                logger.info(
                    f"[CONSUMER] Consumed={stats['consumed']} "
                    f"Produced={stats['produced']} Errors={stats['errors']}"
                )

    except KafkaException as exc:
        logger.error(f"Kafka error: {exc}")
    finally:
        logger.info("Flushing remaining messages …")
        remaining = producer.flush(timeout=30)
        if remaining > 0:
            logger.warning(f"{remaining} messages were NOT delivered before shutdown")

        consumer.close()
        logger.info(
            f"Producer stopped. "
            f"Consumed={stats['consumed']} Produced={stats['produced']} Errors={stats['errors']}"
        )


if __name__ == "__main__":
    run()
