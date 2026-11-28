from __future__ import annotations

import logging
import ssl
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlparse
from uuid import uuid4

from repid.connections.abc import CapabilitiesT, Intake, SentMessageT, SubscriberT
from repid.connections.amqp._uamqp.message import Header, Properties
from repid.connections.amqp.protocol import (
    AmqpConnection,
    ConnectionConfig,
    ManagedSession,
)
from repid.connections.amqp.protocol.session import DEFAULT_SESSION_WINDOW
from repid.connections.amqp.subscriber import AmqpSubscriber

logger = logging.getLogger("repid.connections.amqp")

# Without a message limit, grant the most credit a peer can add to its delivery-count:
# RFC 1982 serial arithmetic (used by AMQP 1.0 sequence numbers) only defines additions
# below 2**31, and RabbitMQ closes the session when a flow exceeds it.
_MAX_LINK_CREDIT = 2**31 - 1


def _link_credit(limit: int | None, prefetch: int) -> int:
    if limit is None:
        return _MAX_LINK_CREDIT
    return min(limit + prefetch, _MAX_LINK_CREDIT)


def _credit_batch(limit: int | None, prefetch: int) -> int:
    """How many settled deliveries' credit to restore with one FLOW.

    Batching saves a FLOW per delivery, but credit held back cannot carry deliveries.
    Only credit beyond the message limit may wait, so the worker is never starved.
    """
    spare = _MAX_LINK_CREDIT if limit is None else prefetch
    return max(1, spare // 4)


if TYPE_CHECKING:
    from repid.asyncapi.models.common import ServerBindingsObject
    from repid.asyncapi.models.servers import ServerVariable
    from repid.data import ExternalDocs, Tag


class AmqpServer:
    def __init__(
        self,
        dsn: str,
        *,
        title: str | None = None,
        summary: str | None = None,
        description: str | None = None,
        variables: Mapping[str, ServerVariable] | None = None,
        security: Sequence[Any] | None = None,
        tags: Sequence[Tag] | None = None,
        external_docs: ExternalDocs | None = None,
        bindings: ServerBindingsObject | None = None,
        publish_naming_strategy: Callable[[str, str | None], str] | None = None,
        subscribe_naming_strategy: Callable[[str], str] | None = None,
        session_window: int | None = None,
        prefetch: int = 0,
        ssl_context: ssl.SSLContext | None = None,
        idle_timeout: float | None = 60.0,
    ) -> None:
        """
        Args:
            dsn: Broker address, e.g. `amqp://user:pass@host:5672`. The `amqps` scheme turns on
                TLS with the system's default trust store, on port 5671 unless one is given.
            ssl_context: TLS settings, e.g. for a private CA or a client certificate. Passing
                one turns on TLS whatever the scheme.
            idle_timeout: Seconds without any data from the broker before the connection is
                treated as dead and re-established. The broker is asked to heartbeat at least
                twice in that time. `None` disables the check.
        """
        if prefetch < 0:
            raise ValueError("prefetch must be non-negative")
        if idle_timeout is not None and idle_timeout <= 0:
            raise ValueError("idle_timeout must be greater than 0")
        self.dsn = dsn
        # Deliveries held beyond the worker's message limit, as extra link credit.
        self._prefetch = prefetch
        self._connection: AmqpConnection | None = None
        self._managed_session: ManagedSession | None = None

        # AsyncAPI metadata
        self._title = title
        self._summary = summary
        self._description = description
        self._variables = variables
        self._security = security
        self._tags = tags
        self._external_docs = external_docs
        self._bindings = bindings

        self._publish_naming_strategy = (
            publish_naming_strategy or self._default_publish_naming_strategy
        )
        self._subscribe_naming_strategy = (
            subscribe_naming_strategy or self._default_subscribe_naming_strategy
        )

        # Parse DSN for server info
        parsed = urlparse(dsn)
        self._host = f"{parsed.hostname}:{parsed.port}" if parsed.port else str(parsed.hostname)
        self._pathname = parsed.path if parsed.path != "/" else None

        self._protocol = parsed.scheme or "amqp"
        if ssl_context is None and self._protocol == "amqps":
            ssl_context = ssl.create_default_context()
        self._ssl_context = ssl_context
        self._idle_timeout = idle_timeout

        self._conn_host = parsed.hostname or "localhost"
        self._conn_port = parsed.port or (5671 if ssl_context is not None else 5672)
        self._conn_username = parsed.username
        self._conn_password = parsed.password
        if session_window is not None and session_window <= 0:
            msg = "session_window must be greater than 0"
            raise ValueError(msg)
        self._session_window = session_window

        # Active subscribers
        self._active_subscribers: list[AmqpSubscriber] = []

    @staticmethod
    def _default_publish_naming_strategy(
        channel: str,
        routing_key: str | None = None,  # noqa: ARG004
    ) -> str:
        # uses RabbitMQ Address v2 style - routes directly to a queue via amq.default exchange
        return f"/queues/{quote(channel, safe='')}"

    @staticmethod
    def _default_subscribe_naming_strategy(channel: str) -> str:
        # uses RabbitMQ Address v2 style - consumes from a queue
        return f"/queues/{quote(channel, safe='')}"

    # ServerT properties
    @property
    def host(self) -> str:
        return self._host

    @property
    def protocol(self) -> str:
        return self._protocol

    @property
    def pathname(self) -> str | None:
        return self._pathname

    @property
    def title(self) -> str | None:
        return self._title

    @property
    def summary(self) -> str | None:
        return self._summary

    @property
    def description(self) -> str | None:
        return self._description

    @property
    def protocol_version(self) -> str | None:
        return "1.0.0"

    @property
    def variables(self) -> Mapping[str, ServerVariable] | None:
        return self._variables

    @property
    def security(self) -> Sequence[Any] | None:
        return self._security

    @property
    def tags(self) -> Sequence[Tag] | None:
        return self._tags

    @property
    def external_docs(self) -> ExternalDocs | None:
        return self._external_docs

    @property
    def bindings(self) -> ServerBindingsObject | None:
        return self._bindings

    @property
    def capabilities(self) -> CapabilitiesT:
        return {
            "supports_native_reply": True,
            "supports_lightweight_pause": False,
            "supports_keep_alive": False,
        }

    @property
    def managed_session(self) -> ManagedSession | None:
        """Get the managed session (for advanced use cases)."""
        return self._managed_session

    # Connection lifecycle management
    @property
    def is_connected(self) -> bool:
        return self._connection is not None and self._connection.is_connected

    async def connect(self) -> None:
        if self._connection is None or not self._connection.is_connected:
            # Drop a stale, no-longer-connected connection before reconnecting
            if self._connection is not None:
                with suppress(Exception):
                    await self._connection.close()
                self._connection = None
                self._managed_session = None
            config = ConnectionConfig(
                host=self._conn_host,
                port=self._conn_port,
                username=self._conn_username,
                password=self._conn_password,
                ssl_context=self._ssl_context,
                idle_timeout=self._idle_timeout,
                session_window=self._session_window or DEFAULT_SESSION_WINDOW,
            )
            self._connection = AmqpConnection(config)
            try:
                await self._connection.connect()
            except BaseException:
                try:
                    await self._connection.close()
                except BaseException as cleanup_error:
                    logger.exception("server.connect.cleanup_error", exc_info=cleanup_error)
                self._connection = None
                raise
            # Create managed session that handles reconnection automatically
            self._managed_session = ManagedSession(self._connection)
            logger.info("server.connect", extra={"host": self._conn_host, "port": self._conn_port})

    async def disconnect(self) -> None:
        logger.info("server.disconnect")
        # Close all active subscribers
        for subscriber in self._active_subscribers:
            try:
                await subscriber.close()
            except Exception as exc:
                logger.exception("subscriber.close.error", exc_info=exc)

        self._active_subscribers.clear()

        # Close managed session
        if self._managed_session is not None:
            await self._managed_session.close()
            self._managed_session = None

        if self._connection is not None:
            await self._connection.close()
            self._connection = None

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[AmqpServer, None]:
        await self.connect()
        try:
            yield self
        finally:
            await self.disconnect()

    # Message publishing
    async def publish(
        self,
        *,
        channel: str,
        message: SentMessageT,
        server_specific_parameters: dict[str, Any] | None = None,
    ) -> None:
        """
        Publish a message to a channel.

        This method uses the SenderPool from the managed session, which automatically
        handles link creation, reconnection, and retry logic.

        Args:
            channel: Target channel name
            message: Message to send
            server_specific_parameters: Optional AMQP-specific parameters including:
                - header: AmqpHeader
                - properties: AmqpProperties
                - delivery_annotations: dict[str, Any]
                - message_annotations: dict[str, Any]
                - footers: dict[str, Any]
                - to: str - override address
                - routing_key: str - specify routing key for naming strategy
        """
        logger.debug("channel.publish", extra={"channel": channel})

        if self._managed_session is None:
            raise ConnectionError("Not connected to AMQP server")

        params = server_specific_parameters or {}

        # Get address
        if "to" in params:
            address = params["to"]
        else:
            address = self._publish_naming_strategy(channel, params.get("routing_key"))

        logger.debug("channel.publish.address", extra={"channel": channel, "address": address})

        # Prepare server-specific parameters for uAMQP
        header = params.get("header")
        if header is None:
            # The spec's default is non-durable, which lets a broker drop messages on restart.
            header = Header(durable=True)
        properties = params.get("properties")
        message_reply_to = message.reply_to
        message_content_type = message.content_type
        if properties is None:
            properties = Properties(
                message_id=str(uuid4()),
                correlation_id=None,
                reply_to=message_reply_to,
                content_type=message_content_type,
            )
        else:
            # Create a shallow copy to avoid mutating user-provided dictionary
            properties = Properties(
                message_id=properties.message_id
                if properties.message_id is not None
                else str(uuid4()),
                user_id=properties.user_id,
                to=properties.to,
                subject=properties.subject,
                reply_to=properties.reply_to
                if properties.reply_to is not None
                else message_reply_to,
                correlation_id=properties.correlation_id,
                content_type=properties.content_type
                if properties.content_type is not None
                else message_content_type,
                content_encoding=properties.content_encoding,
                absolute_expiry_time=properties.absolute_expiry_time,
                creation_time=properties.creation_time,
                group_id=properties.group_id,
                group_sequence=properties.group_sequence,
                reply_to_group_id=properties.reply_to_group_id,
            )
        delivery_annotations = params.get("delivery_annotations")
        message_annotations = params.get("message_annotations")
        footers = params.get("footers")

        # Use SenderPool's send method with automatic retry
        await self._managed_session.sender_pool.send(
            address,
            message.payload,
            headers=message.headers,
            name=f"sender-{channel}",
            message_header=header,
            message_properties=properties,
            delivery_annotations=delivery_annotations,
            message_annotations=message_annotations,
            footer=footers,
        )

    # Message receiving
    async def subscribe(
        self,
        *,
        intake: Intake,
    ) -> SubscriberT:
        channels = intake.channels
        logger.debug("channel.subscribe", extra={"channels": list(channels)})

        if not self.is_connected or self._managed_session is None:
            raise ConnectionError("Not connected to AMQP server")

        # Create and store subscriber
        subscriber = await AmqpSubscriber.create(
            intake=intake,
            prefetch_by_queue={
                channel: _link_credit(channel_intake.limits.messages, self._prefetch)
                for channel, channel_intake in channels.items()
            },
            credit_batch_by_queue={
                channel: _credit_batch(channel_intake.limits.messages, self._prefetch)
                for channel, channel_intake in channels.items()
            },
            managed_session=self._managed_session,
            naming_strategy=self._subscribe_naming_strategy,
            publish_fn=self.publish,
        )
        self._active_subscribers.append(subscriber)

        return subscriber
