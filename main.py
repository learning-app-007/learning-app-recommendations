import os
from adapters import KafkaConsumer


if __name__ == "__main__":

    consumer = KafkaConsumer(
        bootstrap_servers=os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "127.0.0.1:9092"
        ),
        group_id="recommendations-service"
    )

    consumer.run()
