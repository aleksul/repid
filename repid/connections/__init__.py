from repid._delivery import LeaseRenewal
from repid._utils import is_installed
from repid.connections.abc import (
    BaseMessageT,
    CapabilitiesT,
    ChannelIntake,
    Demand,
    Intake,
    IntakeScope,
    MessageAction,
    ReceivedMessageT,
    SentMessageT,
    ServerT,
    SubscriberT,
)
from repid.connections.amqp import AmqpServer
from repid.connections.in_memory import InMemoryServer

__all__ = [
    "AmqpServer",
    "BaseMessageT",
    "CapabilitiesT",
    "ChannelIntake",
    "Demand",
    "InMemoryServer",
    "Intake",
    "IntakeScope",
    "LeaseRenewal",
    "MessageAction",
    "ReceivedMessageT",
    "SentMessageT",
    "ServerT",
    "SubscriberT",
]


if is_installed("redis"):  # pragma: no branch
    from repid.connections.redis import RedisServer

    __all__ += ["RedisServer"]

if is_installed("aiokafka"):  # pragma: no branch
    from repid.connections.kafka import KafkaServer

    __all__ += ["KafkaServer"]

# check via try-import because pubsub is a sub-package of gcloud.aio
imported_pubsub = False
try:
    import google.auth
    import grpc.aio
except ImportError:  # pragma: no cover
    imported_pubsub = False
else:
    imported_pubsub = True

if imported_pubsub:  # pragma: no branch
    from repid.connections.pubsub import PubsubServer

    __all__ += ["PubsubServer"]

if is_installed("nats"):  # pragma: no branch
    from repid.connections.nats import NatsServer

    __all__ += ["NatsServer"]

if is_installed("aiobotocore"):  # pragma: no branch
    from repid.connections.sqs import SqsServer

    __all__ += ["SqsServer"]
