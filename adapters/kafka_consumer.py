from confluent_kafka import Consumer
from cloudevents.core.formats.json import JSONFormat


class KafkaConsumer:

    def __init__(
            self,
            bootstrap_servers: str,
            topic: str = "user-events",
            group_id: str = "recommendations"
        ):

        self._topic = topic
        self._consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "broker.address.family": "v4",
            "group.id": group_id,
            "auto.offset.reset": "latest",
            "enable.auto.commit": False
        })

    def run(self) -> None:

        self._consumer.subscribe([self._topic])

        print(f"Listening for events on {self._topic}...")

        try:
            while True:

                msg = self._consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error():
                    print(f"Consumer error: {msg.error()}")
                    continue

                # Deserialize the CloudEvent
                event = JSONFormat().read(None, msg.value())

                # Process the event or just print it i guess
                print("Event type:", event.get_type())
                print("Source:", event.get_source())
                print("Data:", event.get_data())

                # Commit the offset after processing
                self._consumer.commit(
                    message=msg,
                    asynchronous=False
                )

        except KeyboardInterrupt:
            print("Stopping consumer...")

        finally:
            self._consumer.close()
