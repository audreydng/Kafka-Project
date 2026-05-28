"""
main.py
-------
Entry point: run both the producer (forwarder) and consumer (MongoDB sink)
concurrently using threads.

Usage:
    python main.py              # Run full pipeline (producer + consumer)
    python main.py --producer   # Run only producer
    python main.py --consumer   # Run only consumer
"""

import argparse
import threading
import sys
import os
from loguru import logger

os.makedirs("logs", exist_ok=True)

# Configure loguru
logger.remove()
logger.add(
    sys.stdout,
    format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan> - <white>{message}</white>",
    level="INFO",
    colorize=True,
)
logger.add(
    "logs/pipeline.log",
    rotation="50 MB",
    retention="7 days",
    level="DEBUG",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name} - {message}",
)


def run_producer():
    from producer import run
    run()


def run_consumer():
    from consumer import run
    run()


def main():
    parser = argparse.ArgumentParser(
        description="Kafka Pipeline: External Kafka → Local Kafka → MongoDB"
    )
    parser.add_argument("--producer", action="store_true", help="Run only the producer (forwarder)")
    parser.add_argument("--consumer", action="store_true", help="Run only the consumer (MongoDB sink)")
    args = parser.parse_args()

    # Default: run both
    run_both = not args.producer and not args.consumer

    threads = []

    if args.producer or run_both:
        t_producer = threading.Thread(target=run_producer, name="Producer", daemon=True)
        threads.append(t_producer)

    if args.consumer or run_both:
        t_consumer = threading.Thread(target=run_consumer, name="Consumer", daemon=True)
        threads.append(t_consumer)

    logger.info(f"Starting {len(threads)} thread(s): {[t.name for t in threads]}")

    for t in threads:
        t.start()

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt – waiting for threads to finish …")
        for t in threads:
            t.join(timeout=10)

    logger.info("Pipeline exited.")


if __name__ == "__main__":
    main()
