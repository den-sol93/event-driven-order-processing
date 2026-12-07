"""Check topic provisioning and manual offset recovery with a real broker."""

import asyncio

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from conftest import run_compose
from testcontainers.compose import DockerCompose

ORDERS_TOPIC = "orders.events.v1"
PAYMENTS_TOPIC = "payments.events.v1"
GROUP = "infrastructure-smoke"
KEY = b"smoke-order"


def test_topic_provisioning_is_repeatable(stand: DockerCompose) -> None:
    run_compose(stand, "run", "--rm", "-T", "kafka-init")
    for topic in (ORDERS_TOPIC, PAYMENTS_TOPIC):
        result = run_compose(
            stand,
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "kafka:29092",
            "--describe",
            "--topic",
            topic,
        )
        for field in (
            "PartitionCount: 3",
            "ReplicationFactor: 1",
            "retention.ms=604800000",
        ):
            assert field in result.stdout
        assert "cleanup.policy=delete" in result.stdout


def test_kafka_retains_records_and_group_offset_on_recreate(
    stand: DockerCompose,
) -> None:
    port = stand.get_service_port("kafka", 9092)
    assert port is not None
    address = f"127.0.0.1:{port}"
    original = stand.get_container("kafka")
    partition, committed = asyncio.run(publish_and_commit(address))

    run_compose(
        stand,
        "up",
        "--detach",
        "--wait",
        "--wait-timeout",
        "90",
        "--force-recreate",
        "kafka",
    )
    replacement = stand.get_container("kafka")
    assert original.ID and replacement.ID and original.ID != replacement.ID
    asyncio.run(assert_resume(address, partition, committed))


def consumer_for(address: str) -> AIOKafkaConsumer:
    # aiokafka 0.15 leaves client constructors untyped.
    return AIOKafkaConsumer(  # type: ignore[no-untyped-call]
        ORDERS_TOPIC,
        bootstrap_servers=address,
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )


async def publish_and_commit(address: str) -> tuple[TopicPartition, int]:
    async with asyncio.timeout(30):
        async with AIOKafkaProducer(  # type: ignore[no-untyped-call]
            bootstrap_servers=address, acks="all", enable_idempotence=True
        ) as producer:
            first = await producer.send_and_wait(ORDERS_TOPIC, b"committed", key=KEY)
            second = await producer.send_and_wait(ORDERS_TOPIC, b"pending", key=KEY)
        assert second.partition == first.partition
        assert second.offset == first.offset + 1
        partition = TopicPartition(ORDERS_TOPIC, first.partition)
        async with consumer_for(address) as consumer:
            record = await consumer.getone()
            assert (record.key, record.value, record.offset) == (
                KEY,
                b"committed",
                first.offset,
            )
            assert await consumer.committed(partition) is None
            await consumer.commit({partition: second.offset})
            pending = await consumer.getone()
            assert (pending.value, pending.offset) == (b"pending", second.offset)
            assert await consumer.committed(partition) == second.offset
    return partition, second.offset


async def assert_resume(
    address: str, partition: TopicPartition, committed: int
) -> None:
    async with asyncio.timeout(30), consumer_for(address) as consumer:
        record = await consumer.getone()
        assert (record.partition, record.offset, record.key, record.value) == (
            partition.partition,
            committed,
            KEY,
            b"pending",
        )
        assert await consumer.committed(partition) == committed
