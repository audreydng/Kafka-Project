import os
from dotenv import load_dotenv

load_dotenv()


class SourceKafkaConfig:
    BOOTSTRAP_SERVERS = os.getenv("SOURCE_BOOTSTRAP_SERVERS", "")
    SECURITY_PROTOCOL = os.getenv("SOURCE_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    SASL_MECHANISM    = os.getenv("SOURCE_SASL_MECHANISM", "PLAIN")
    SASL_USERNAME     = os.getenv("SOURCE_SASL_USERNAME", "")
    SASL_PASSWORD     = os.getenv("SOURCE_SASL_PASSWORD", "")
    TOPIC             = os.getenv("SOURCE_TOPIC", "product_view")
    GROUP_ID          = os.getenv("SOURCE_GROUP_ID", "pipeline-consumer-group")

    @classmethod
    def consumer_conf(cls) -> dict:
        return {
            "bootstrap.servers":  cls.BOOTSTRAP_SERVERS,
            "security.protocol":  cls.SECURITY_PROTOCOL,
            "sasl.mechanism":     cls.SASL_MECHANISM,
            "sasl.username":      cls.SASL_USERNAME,
            "sasl.password":      cls.SASL_PASSWORD,
            "group.id":           cls.GROUP_ID,
            "auto.offset.reset":  "earliest",
            "enable.auto.commit": False,
        }


class DestKafkaConfig:
    BOOTSTRAP_SERVERS = os.getenv("DEST_BOOTSTRAP_SERVERS", "localhost:9094,localhost:9194,localhost:9294")
    TOPIC             = os.getenv("DEST_TOPIC", "product_view_local")
    SECURITY_PROTOCOL = os.getenv("DEST_SECURITY_PROTOCOL", "PLAINTEXT")

    @classmethod
    def producer_conf(cls) -> dict:
        return {
            "bootstrap.servers": cls.BOOTSTRAP_SERVERS,
            "security.protocol": cls.SECURITY_PROTOCOL,
            "acks":              "all",
            "retries":           5,
            "linger.ms":         10,
            "batch.size":        16384,
        }

    @classmethod
    def consumer_conf(cls) -> dict:
        return {
            "bootstrap.servers":  cls.BOOTSTRAP_SERVERS,
            "security.protocol":  cls.SECURITY_PROTOCOL,
            "group.id":           "mongo-sink-group",
            "auto.offset.reset":  "earliest",
            "enable.auto.commit": False,
        }


class MongoConfig:
    URI        = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    DB         = os.getenv("MONGO_DB", "kafka_pipeline")
    COLLECTION = os.getenv("MONGO_COLLECTION", "product_view")
