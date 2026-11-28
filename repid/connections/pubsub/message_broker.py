from __future__ import annotations

import logging
import math
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import grpc.aio

from repid.connections.abc import (
    CapabilitiesT,
    Intake,
    SentMessageT,
    SubscriberT,
)
from repid.data.concurrency import Concurrency

from .helpers import ChannelOverride
from .protocol import (
    ChannelConfig,
    CredentialsProvider,
    GoogleDefaultCredentials,
    InsecureCredentials,
    PublishRequest,
    PubsubControlBatcher,
    PubsubMessage,
    PubsubProtocolClient,
    PubsubSubscriber,
    ResilienceConfig,
    ResilienceState,
    create_channel,
    parse_dsn,
)
from .protocol.constants import CONTENT_TYPE_ATTRIBUTE, REPLY_TO_ATTRIBUTE

if TYPE_CHECKING:
    from repid.asyncapi.models.common import ServerBindingsObject
    from repid.asyncapi.models.servers import ServerVariable
    from repid.data import ExternalDocs, Tag

logger = logging.getLogger("repid.connections.pubsub")


class PubsubServer:
    """Pub/Sub server using async gRPC with resilience mechanisms.

    This implementation uses grpc.aio for async gRPC communication with
    Google Cloud Pub/Sub. It supports:
    - Custom DSN for connecting to any Pub/Sub-compatible endpoint
    - Automatic Google Default Credentials when no DSN is provided
    - Exponential backoff with jitter for retries
    - Stability-based reset of retry counters
    - Dependency injection for credentials and channel factories
    """

    DEFAULT_PUBLISH_TIMEOUT = 10

    def __init__(
        self,
        dsn: str | None = None,
        *,
        default_project: str,
        use_google_auth: bool | None = None,
        title: str | None = None,
        summary: str | None = None,
        description: str | None = None,
        variables: Mapping[str, ServerVariable] | None = None,
        security: Sequence[Any] | None = None,
        tags: Sequence[Tag] | None = None,
        external_docs: ExternalDocs | None = None,
        bindings: ServerBindingsObject | None = None,
        channel_overrides: Mapping[str, ChannelOverride] | None = None,
        # Resilience configuration
        max_reconnect_attempts: int = 5,
        reconnect_base_delay: float = 1.0,
        reconnect_max_delay: float = 32.0,
        reconnect_jitter_factor: float = 0.25,
        stability_threshold: float = 60.0,
        circuit_breaker_threshold: int = 10,
        circuit_breaker_cooldown: float = 30.0,
        control_rpc_timeout: float = 10.0,
        # Subscriber configuration
        stream_ack_deadline_seconds: int = 300,
        prefetch: int = 0,
        prefetch_bytes: int = 0,
        # Dependency injection for testability
        credentials_provider: CredentialsProvider | None = None,
    ) -> None:
        """Initialize the Pub/Sub server.

        Args:
            dsn: Target endpoint URL (e.g., 'http://localhost:8681/v1' for emulator,
                'https://pubsub.googleapis.com' for production with custom URL).
                If None, uses Google Default Credentials with standard endpoint.
            default_project: Default GCP project ID for topics/subscriptions.
            use_google_auth: Controls authentication method:
                - None (default): Use Google auth only when DSN is not provided.
                - True: Always use Google Default Credentials.
                - False: Never use Google auth (insecure credentials).
                Has no effect if credentials_provider is explicitly set.
            title: AsyncAPI server title.
            summary: AsyncAPI server summary.
            description: AsyncAPI server description.
            variables: AsyncAPI server variables.
            security: AsyncAPI security requirements.
            tags: AsyncAPI server tags.
            external_docs: AsyncAPI external documentation link.
            bindings: AsyncAPI server bindings.
            channel_overrides: Per-channel configuration overrides.
            max_reconnect_attempts: Maximum attempts per publish, acknowledge or
                deadline call.
            reconnect_base_delay: Initial retry delay in seconds.
            reconnect_max_delay: Maximum retry delay in seconds.
            reconnect_jitter_factor: Jitter factor (0.0-1.0) for retry delays.
            stability_threshold: Seconds a streaming pull must stay connected before
                its responses reset the failure count.
            circuit_breaker_threshold: Consecutive failed attempts, across all calls
                and streams, after which calls fail without contacting Pub/Sub and
                streams stop reconnecting.
            circuit_breaker_cooldown: Seconds the circuit breaker stays open before
                one call may probe Pub/Sub again.
            control_rpc_timeout: Timeout in seconds for each acknowledge and deadline
                extension attempt. Keep it well below the acknowledgment deadline.
            stream_ack_deadline_seconds: Ack deadline for StreamingPull.
            prefetch: Messages per subscription the stream may deliver beyond the
                worker's message limit, held with renewed leases until the worker
                has room. Default: 0.
            prefetch_bytes: Payload bytes per subscription the stream may deliver
                beyond the worker's byte limit. Default: 0.
            credentials_provider: Custom credentials provider for auth. Overrides
                automatic credential selection.
            channel_factory: Custom gRPC channel factory.
        """
        if prefetch < 0 or prefetch_bytes < 0:
            raise ValueError("prefetch and prefetch_bytes must be non-negative")
        self._dsn = dsn
        self._default_project = default_project
        self._channel_overrides: dict[str, ChannelOverride] = dict(channel_overrides or {})

        # AsyncAPI metadata
        self._title = title
        self._summary = summary
        self._description = description
        self._protocol_version = "v1"
        self._variables = variables
        self._security = security
        self._tags = tags
        self._external_docs = external_docs
        self._bindings = bindings

        if circuit_breaker_threshold < 1:
            raise ValueError("circuit_breaker_threshold must be at least 1")
        if not 0 <= circuit_breaker_cooldown < math.inf:
            raise ValueError("circuit_breaker_cooldown must be non-negative and finite")
        if not 0 < control_rpc_timeout < math.inf:
            raise ValueError("control_rpc_timeout must be positive and finite")

        # Resilience configuration
        self._resilience_config = ResilienceConfig(
            max_attempts=max_reconnect_attempts,
            base_delay=reconnect_base_delay,
            max_delay=reconnect_max_delay,
            jitter_factor=reconnect_jitter_factor,
            stability_threshold=stability_threshold,
            failure_threshold=circuit_breaker_threshold,
            open_duration=circuit_breaker_cooldown,
        )
        self._resilience_state = ResilienceState(self._resilience_config)
        self._control_rpc_timeout = control_rpc_timeout

        # Subscriber configuration
        self._stream_ack_deadline_seconds = stream_ack_deadline_seconds
        self._prefetch = prefetch
        self._prefetch_bytes = prefetch_bytes

        # Determine credentials provider
        # Priority: explicit credentials_provider > use_google_auth flag > DSN-based detection
        if credentials_provider is not None:
            self._credentials_provider = credentials_provider
        elif use_google_auth is True:
            # Explicitly enabled - always use Google auth
            self._credentials_provider = GoogleDefaultCredentials()
        elif use_google_auth is False:
            # Explicitly disabled - never use Google auth
            self._credentials_provider = InsecureCredentials()
        elif dsn is None:
            # Default behavior: no DSN means use Google auth
            self._credentials_provider = GoogleDefaultCredentials()
        else:
            # Default behavior: DSN provided means use insecure
            self._credentials_provider = InsecureCredentials()

        # Default gRPC keepalive options to prevent connection drops by load balancers
        # (e.g., GFE drops idle connections after 60s)
        self._channel_options: list[tuple[str, str | int]] = [
            ("grpc.keepalive_time_ms", 30000),
            ("grpc.keepalive_timeout_ms", 10000),
            ("grpc.keepalive_permit_without_calls", 1),
            ("grpc.http2.max_pings_without_data", 0),
        ]

        # Parse target for AsyncAPI info
        target = parse_dsn(dsn)
        self._host = target
        self._pathname: str | None = None

        # Connection state
        self._channel: grpc.aio.Channel | None = None
        self._active_subscribers: list[PubsubSubscriber] = []
        self._protocol_client: PubsubProtocolClient | None = None
        self._control_batcher: PubsubControlBatcher | None = None

    # ServerT properties
    @property
    def host(self) -> str:
        return self._host

    @property
    def protocol(self) -> str:
        return "googlepubsub"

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
        return self._protocol_version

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
            "supports_native_reply": False,
            "supports_lightweight_pause": False,
            "supports_keep_alive": True,
        }

    @property
    def resilience_config(self) -> ResilienceConfig:
        """Get the resilience configuration."""
        return self._resilience_config

    @property
    def resilience_state(self) -> ResilienceState:
        """Get the shared resilience state."""
        return self._resilience_state

    # Connection lifecycle management
    @property
    def is_connected(self) -> bool:
        return self._channel is not None

    async def connect(self) -> None:
        """Establish connection to Pub/Sub."""
        if self.is_connected:
            return

        # Ensure credentials are valid
        await self._credentials_provider.ensure_valid()

        # Create gRPC channel
        channel = await create_channel(
            dsn=self._dsn,
            credentials_provider=self._credentials_provider,
            options=self._channel_options,
        )

        # Start protocol client and control batcher for Pub/Sub control RPCs
        protocol_client = PubsubProtocolClient(
            channel=channel,
            credentials_provider=self._credentials_provider,
            resilience_state=self._resilience_state,
            control_rpc_timeout=self._control_rpc_timeout,
        )
        control_batcher = PubsubControlBatcher(protocol_client)
        try:
            await control_batcher.start()
        except BaseException:
            try:
                await control_batcher.stop()
            except BaseException as cleanup_error:
                logger.exception("server.connect.cleanup_error", exc_info=cleanup_error)
            try:
                await channel.close()
            except BaseException as cleanup_error:
                logger.exception("server.connect.cleanup_error", exc_info=cleanup_error)
            raise

        # Only expose the broker as connected once every piece is up and running
        self._channel = channel
        self._protocol_client = protocol_client
        self._control_batcher = control_batcher

        logger.debug("server.connect")

    async def disconnect(self) -> None:
        """Close connection and clean up resources."""
        # Close all active subscribers
        while self._active_subscribers:
            subscriber = self._active_subscribers.pop()
            with suppress(Exception):
                await subscriber.close()

        # Stop control batcher (flush any pending operations)
        if self._control_batcher is not None:
            await self._control_batcher.stop()
            self._control_batcher = None

        # Close gRPC channel
        if self._channel is not None:
            await self._channel.close()
            self._channel = None
        self._protocol_client = None

        logger.debug("server.disconnect")

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[PubsubServer, None]:
        """Context manager for connection lifecycle."""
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
        """Publish a message to a Pub/Sub topic.

        Args:
            channel: The topic to publish to.
            message: The message to publish.
            server_specific_parameters: PubSub-specific options:
                topic: Override topic name
                project: Override GCP project ID
                timeout: Publish timeout in seconds (int, float, or timedelta)
                ordering_key: Message ordering key (string)
                attributes: Additional message attributes (dict)

        Raises:
            ConnectionError: If not connected.
            ReconnectionExhaustedError: If all retry attempts fail.
        """
        protocol_client = self._protocol_client
        if not self.is_connected or self._channel is None or protocol_client is None:
            raise ConnectionError("PubSub server is not connected.")

        topic_path = self._resolve_topic_path(channel, server_specific_parameters)
        timeout = self._extract_timeout(server_specific_parameters)
        ordering_key = self._extract_ordering_key(server_specific_parameters)
        attributes = self._build_attributes(message, server_specific_parameters)

        # Build protobuf message
        pubsub_message = PubsubMessage(
            data=message.payload,
            attributes=attributes or {},
            ordering_key=ordering_key or "",
        )
        request = PublishRequest(
            topic=topic_path,
            messages=[pubsub_message],
        )

        logger.debug(
            "channel.publish",
            extra={"topic": topic_path, "channel": channel},
        )

        await protocol_client.publish(request, timeout)

    # Message receiving
    async def subscribe(
        self,
        *,
        intake: Intake,
    ) -> SubscriberT:
        """Subscribe to Pub/Sub channels.

        Args:
            intake: The worker's intake, with one entry per channel to subscribe.

        Returns:
            A subscriber that can be used to manage the subscription.

        Raises:
            ConnectionError: If not connected.
        """
        if not self.is_connected or self._channel is None:
            raise ConnectionError("PubSub server is not connected.")

        logger.debug(
            "channel.subscribe",
            extra={"channels": list(intake.channels)},
        )

        channel_configs: list[ChannelConfig] = []
        for channel, channel_intake in intake.channels.items():
            subscription_path = self._resolve_subscription_path(channel)
            limits = channel_intake.limits
            channel_configs.append(
                ChannelConfig(
                    channel=channel,
                    subscription_path=subscription_path,
                    intake=channel_intake,
                    concurrency=Concurrency(
                        messages=None
                        if limits.messages is None
                        else limits.messages + self._prefetch,
                        payload_bytes=None
                        if limits.payload_bytes is None
                        else limits.payload_bytes + self._prefetch_bytes,
                    ),
                ),
            )

        subscriber = await PubsubSubscriber.create(
            channel=self._channel,
            channel_configs=channel_configs,
            credentials_provider=self._credentials_provider,
            resilience_state=self._resilience_state,
            stream_ack_deadline_seconds=self._stream_ack_deadline_seconds,
            server=self,
        )
        self._active_subscribers.append(subscriber)
        return subscriber

    def _resolve_topic_path(
        self,
        channel: str,
        server_specific_parameters: dict[str, Any] | None,
    ) -> str:
        topic = (
            (server_specific_parameters.get("topic") if server_specific_parameters else None)
            or (
                self._channel_overrides[channel]["topic"]
                if channel in self._channel_overrides
                and "topic" in self._channel_overrides[channel]
                else None
            )
            or channel
        )
        project = (
            (server_specific_parameters.get("project") if server_specific_parameters else None)
            or (
                self._channel_overrides[channel]["project"]
                if channel in self._channel_overrides
                and "project" in self._channel_overrides[channel]
                else None
            )
            or self._default_project
        )
        return f"projects/{project}/topics/{topic}"

    def _resolve_subscription_path(self, channel: str) -> str:
        subscription = (
            self._channel_overrides[channel]["subscription"]
            if channel in self._channel_overrides
            and "subscription" in self._channel_overrides[channel]
            else None
        ) or channel
        project = (
            self._channel_overrides[channel]["project"]
            if channel in self._channel_overrides and "project" in self._channel_overrides[channel]
            else None
        ) or self._default_project
        return f"projects/{project}/subscriptions/{subscription}"

    def _extract_timeout(self, server_specific_parameters: dict[str, Any] | None) -> int:
        if server_specific_parameters is None:
            return PubsubServer.DEFAULT_PUBLISH_TIMEOUT
        timeout_override = server_specific_parameters.get("timeout")
        if timeout_override is not None and isinstance(timeout_override, (int, float, timedelta)):
            if isinstance(timeout_override, timedelta):
                return int(timeout_override.total_seconds())
            return int(timeout_override)
        return PubsubServer.DEFAULT_PUBLISH_TIMEOUT

    def _extract_ordering_key(
        self,
        server_specific_parameters: dict[str, Any] | None,
    ) -> str | None:
        if server_specific_parameters is None:
            return None
        key = server_specific_parameters.get("ordering_key")
        return str(key) if key is not None else None

    def _build_attributes(
        self,
        message: SentMessageT,
        server_specific_parameters: dict[str, Any] | None,
    ) -> dict[str, str] | None:
        attributes: dict[str, str] = {}
        if message.headers is not None:
            attributes.update({str(k): str(v) for k, v in message.headers.items()})
        if message.content_type is not None:
            attributes.setdefault(CONTENT_TYPE_ATTRIBUTE, message.content_type)
        if message.reply_to is not None:
            attributes.setdefault(REPLY_TO_ATTRIBUTE, message.reply_to)

        if server_specific_parameters is not None:
            extra_attributes = server_specific_parameters.get("attributes")
            if isinstance(extra_attributes, Mapping):
                for key, value in extra_attributes.items():
                    attributes[str(key)] = str(value)

        return attributes or None
