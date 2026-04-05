import json
import sys
from kafka import KafkaConsumer

TOPICS = ["customers.public.users", "customers.public.orders"]
BOOTSTRAP = "127.0.0.1:9094"


def main() -> None:
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda v: v.decode("utf-8") if v else None,
        consumer_timeout_ms=0,
    )

    print(f"Listening topics: {TOPICS}")
    print("Press Ctrl+C to stop")

    try:
        for message in consumer:
            print("-" * 80)
            print(f"topic={message.topic} partition={message.partition} offset={message.offset}")
            print(f"key={message.key}")
            print(json.dumps(message.value, ensure_ascii=False, indent=2))
    except KeyboardInterrupt:
        print("\nStopped by user")
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Consumer failed: {exc}", file=sys.stderr)
        sys.exit(1)
