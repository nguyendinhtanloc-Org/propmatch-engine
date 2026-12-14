import argparse
import json
import logging
from collections import defaultdict

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from propmatch.common.config import get_settings
from propmatch.common.s3 import ensure_bucket_exists, make_raw_batch_key, put_object

logger = logging.getLogger("propmatch.ingest.queue")


def ensure_topics(topics: list[str] | None = None, num_partitions: int = 3) -> list[str]:
    """Tạo sẵn các topic Redpanda nếu chưa tồn tại."""
    s = get_settings()
    target_topics = topics or [s.kafka_topic_raw, s.kafka_topic_dlq]
    admin = KafkaAdminClient(bootstrap_servers=s.kafka_bootstrap_servers)
    try:
        existing = set(admin.list_topics())
        to_create = [
            NewTopic(name=t, num_partitions=num_partitions, replication_factor=1)
            for t in target_topics
            if t not in existing
        ]
        if to_create:
            try:
                admin.create_topics(new_topics=to_create, validate_only=False)
            except TopicAlreadyExistsError:
                pass
        return target_topics
    finally:
        admin.close()


def publish_listings(source: str, records: list[dict], topic: str | None = None) -> dict:
    """Đẩy danh sách bản ghi vào Redpanda topic với key=source (giữ thứ tự FIFO theo nguồn)."""
    s = get_settings()
    target_topic = topic or s.kafka_topic_raw
    ensure_topics([target_topic])

    producer = KafkaProducer(
        bootstrap_servers=s.kafka_bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
        retry_backoff_ms=200,
        max_in_flight_requests_per_connection=1,
    )
    try:
        futures = []
        for rec in records:
            payload = dict(rec)
            payload.setdefault("source_name", source)
            futures.append(producer.send(target_topic, key=source, value=payload))
        producer.flush()
        for fut in futures:
            fut.get(timeout=10)
    finally:
        producer.close()

    return {"topic": target_topic, "source": source, "n_published": len(records)}


def consume_to_raw(
    topic: str | None = None,
    group_id: str = "propmatch-raw-sink",
    idle_timeout_ms: int = 2000,
    max_messages: int | None = None,
    raw_prefix: str = "raw",
) -> dict:
    """Đọc micro-batch từ Redpanda, ghi append-only lên MinIO Raw rồi mới commit offset."""
    s = get_settings()
    target_topic = topic or s.kafka_topic_raw
    ensure_topics([target_topic, s.kafka_topic_dlq])

    consumer = KafkaConsumer(
        target_topic,
        bootstrap_servers=s.kafka_bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=idle_timeout_ms,
    )
    dlq_producer: KafkaProducer | None = None
    dlq_futures = []

    by_source: dict[str, list[dict]] = defaultdict(list)
    n_consumed = 0
    n_dlq = 0

    try:
        for msg in consumer:
            n_consumed += 1
            try:
                rec = json.loads(msg.value.decode("utf-8"))
                src = str(rec.get("source_name") or (msg.key.decode("utf-8") if msg.key else "unknown"))
                by_source[src].append(rec)
            except Exception as exc:
                n_dlq += 1
                logger.warning("Invalid message routed to %s: %s", s.kafka_topic_dlq, exc)
                if dlq_producer is None:
                    dlq_producer = KafkaProducer(
                        bootstrap_servers=s.kafka_bootstrap_servers,
                        acks="all",
                        retries=5,
                        retry_backoff_ms=200,
                        max_in_flight_requests_per_connection=1,
                    )
                dlq_futures.append(dlq_producer.send(s.kafka_topic_dlq, key=msg.key, value=msg.value))

            if max_messages is not None and n_consumed >= max_messages:
                break

        if dlq_producer is not None:
            dlq_producer.flush()
            for fut in dlq_futures:
                fut.get(timeout=10)

        written_keys: list[str] = []
        if by_source:
            ensure_bucket_exists()
            for src, items in sorted(by_source.items()):
                key = make_raw_batch_key(src, base_prefix=raw_prefix)
                body = "\n".join(json.dumps(r, ensure_ascii=False) for r in items) + "\n"
                put_object(key, body)
                written_keys.append(key)

        if n_consumed > 0:
            consumer.commit()

        return {
            "topic": target_topic,
            "group_id": group_id,
            "n_consumed": n_consumed,
            "n_dlq": n_dlq,
            "written_keys": written_keys,
        }
    finally:
        if dlq_producer is not None:
            dlq_producer.close()
        consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Redpanda micro-batch consumer -> MinIO Raw")
    parser.add_argument("--topic", default=None)
    parser.add_argument("--group-id", default="propmatch-raw-sink")
    parser.add_argument("--idle-timeout-ms", type=int, default=2000)
    args = parser.parse_args()
    out = consume_to_raw(topic=args.topic, group_id=args.group_id, idle_timeout_ms=args.idle_timeout_ms)
    print(json.dumps(out, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()