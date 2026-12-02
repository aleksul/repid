from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Coroutine
from typing import TYPE_CHECKING, Any, Protocol

from repid.connections.abc import MessageAction
from repid.connections.amqp._uamqp.message import Properties
from repid.connections.amqp._uamqp.outcomes import Accepted, Rejected, Released
from repid.connections.amqp.protocol import ManagedSession, ReceiverLink
from repid.data import MessageData

if TYPE_CHECKING:
    from repid.connections.amqp.protocol.links import _ReceivedHeaders


class _ReplyPublisher(Protocol):
    def __call__(
        self,
        *,
        channel: str,
        message: MessageData,
        server_specific_parameters: dict[str, object],
    ) -> Awaitable[None]: ...


if sys.version_info >= (3, 12):  # pragma: no cover

    def _start_settlement(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        # Run eagerly: a settlement that never suspends completes without a loop cycle.
        return asyncio.eager_task_factory(asyncio.get_running_loop(), coro)

else:  # pragma: no cover

    def _start_settlement(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        return asyncio.create_task(coro)


ACCEPTED_STATE = Accepted()
REJECTED_STATE = Rejected()
RELEASED_STATE = Released()


class AmqpReceivedMessage:
    """Implementation of ReceivedMessageT for AmqpServer."""

    def __init__(
        self,
        *,
        payload: bytes,
        headers: _ReceivedHeaders | None,
        link: ReceiverLink,
        delivery_id: int,
        delivery_tag: bytes,
        channel_name: str,
        managed_session: ManagedSession,
        publish_fn: _ReplyPublisher,
        properties: Properties | None = None,
    ) -> None:
        self._payload = payload
        self._headers = headers
        self._link = link
        self._delivery_id = delivery_id
        self._delivery_tag = delivery_tag
        self._channel_name = channel_name
        self._managed_session = managed_session
        self._publish_fn = publish_fn
        self._properties = properties
        self._action: MessageAction | None = None

    @property
    def can_settle(self) -> bool:
        """Whether the link that delivered this message can still settle it."""
        return self._link.can_settle

    @property
    def payload(self) -> bytes:
        return self._payload

    @property
    def headers(self) -> dict[str, str] | None:
        if self._headers:
            result = {}
            for k, v in self._headers.items():
                # The decoder does not enforce annotations, so coerce whatever the peer sent.
                key = k.decode() if isinstance(k, bytes) else str(k)  # pyrefly: ignore[unnecessary-type-conversion]
                value = v.decode() if isinstance(v, bytes) else str(v)
                result[key] = value
            return result
        return None

    @property
    def content_type(self) -> str | None:
        if self._properties is None:
            return None
        content_type = self._properties.content_type
        if content_type is None:
            return None
        if isinstance(content_type, bytes):
            return content_type.decode()
        # The decoder does not enforce annotations, so coerce whatever the peer sent.
        return str(content_type)  # pyrefly: ignore[unnecessary-type-conversion]

    @property
    def reply_to(self) -> str | None:
        if self._properties is None or self._properties.reply_to is None:
            return None
        reply_to = self._properties.reply_to
        if isinstance(reply_to, bytes):
            return reply_to.decode()
        # The decoder does not enforce annotations, so coerce whatever the peer sent.
        return str(reply_to)  # pyrefly: ignore[unnecessary-type-conversion]

    @property
    def channel(self) -> str:
        return self._channel_name

    @property
    def is_acted_on(self) -> bool:
        return self._action is not None

    @property
    def action(self) -> MessageAction | None:
        return self._action

    @property
    def message_id(self) -> str | None:
        if self._properties is None or self._properties.message_id is None:
            return None
        mid = self._properties.message_id
        if isinstance(mid, bytes):
            return mid.decode()
        return str(mid)

    @property
    def keep_alive_interval(self) -> int | None:
        return None

    async def keep_alive(self) -> None:  # pragma: no cover
        pass

    async def _settle_delivery(
        self,
        action: MessageAction,
        state: Accepted | Rejected | Released,
        publish: Awaitable[None] | None = None,
    ) -> None:
        # Claim the delivery before awaiting broker I/O. Finish the disposition
        # and credit update even if the actor is canceled during the operation.
        self._action = action

        settlement = _start_settlement(self._perform_settlement(state, publish))
        if settlement.done():
            settlement.result()
            return
        try:
            # Unlike shield, wait does not report a later RPC failure to the
            # event loop if the caller is canceled while settlement continues.
            await asyncio.wait({settlement})
        except asyncio.CancelledError:
            await asyncio.gather(settlement, return_exceptions=True)
            raise
        settlement.result()

    async def _perform_settlement(
        self,
        state: Accepted | Rejected | Released,
        publish: Awaitable[None] | None,
    ) -> None:
        try:
            if publish is not None:
                await publish
            await self._link.settle_delivery(self._delivery_id, state)
        except Exception:
            self._action = None
            raise

    async def ack(self) -> None:
        if self._action is None:
            await self._settle_delivery(MessageAction.acked, ACCEPTED_STATE)

    async def nack(self) -> None:
        if self._action is None:
            await self._settle_delivery(MessageAction.nacked, REJECTED_STATE)

    async def reject(self) -> None:
        if self._action is None:
            await self._settle_delivery(MessageAction.rejected, RELEASED_STATE)

    async def reply(
        self,
        *,
        payload: bytes,
        headers: dict[str, str] | None = None,
        content_type: str | None = None,
        channel: str | None = None,
        server_specific_parameters: dict[str, Any] | None = None,
    ) -> None:
        if self._action is not None:
            return
        reply_channel = channel or self.reply_to
        if reply_channel is None:
            raise ValueError(
                "Reply channel is not set. Provide `channel` or publish with `reply_to`.",
            )

        params = dict(server_specific_parameters or {})

        await self._settle_delivery(
            MessageAction.replied,
            ACCEPTED_STATE,
            self._publish_fn(
                channel=reply_channel,
                message=MessageData(
                    payload=payload,
                    headers=headers,
                    content_type=content_type,
                ),
                server_specific_parameters=params,
            ),
        )
