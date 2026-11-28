"""
AMQP Session - Session management with state machine.

This module provides:
- Session lifecycle management
- Link management within sessions
- Flow control
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING, Any

from repid.connections.amqp._uamqp.performatives import (
    AttachFrame,
    BeginFrame,
    DetachFrame,
    DispositionFrame,
    EndFrame,
    FlowFrame,
    TransferFrame,
)

from . import links
from .states import LinkState, SessionState, SessionStateMachine

if TYPE_CHECKING:
    from .connection import AmqpConnection
    from .links import ReceiverLink, SenderLink, _ReceiverCallback

logger = logging.getLogger("repid.connections.amqp.protocol")

DEFAULT_SESSION_WINDOW = 65535
UINT32_HALF_RANGE = 0x80000000
UINT32_MAX = 0xFFFFFFFF


class SessionError(Exception):
    """Raised when a session operation fails."""


class Session:
    """
    AMQP 1.0 Session with state machine management.

    A session multiplexes multiple links over a single connection channel.
    It maintains flow control windows and manages link lifecycles.

    Example:
        session = await connection.create_session()
        sender = await session.create_sender("my-queue")
        await sender.send(b"Hello, World!")
    """

    def __init__(
        self,
        connection: AmqpConnection,
        channel: int,
        incoming_window: int = DEFAULT_SESSION_WINDOW,
    ) -> None:
        """
        Initialize session.

        Args:
            connection: Parent connection
            channel: Channel number for this session
            incoming_window: Initial incoming transfer-frame window
        """
        self._connection = connection
        self._channel = channel

        # State machine
        self._state_machine = SessionStateMachine()

        # Links
        self._links: dict[str, SenderLink | ReceiverLink] = {}  # by name
        self._links_by_handle: dict[int, SenderLink | ReceiverLink] = {}  # by local handle
        self._links_by_remote_handle: dict[int, SenderLink | ReceiverLink] = {}  # by remote handle
        # Local handles whose DETACH we sent, keyed by the partner's handle, until it answers.
        self._detaching_handles: dict[int, int] = {}
        # Local handles of links detached before the partner's ATTACH arrived, keyed by link name.
        self._detaching_unattached: dict[str, int] = {}
        self._remote_handle_max = UINT32_MAX
        self._receiver_prefetch_total = 0

        # Flow control
        self._next_outgoing_id = 0
        self._next_outgoing_delivery_id = 0
        self._next_incoming_id = 0
        self._incoming_window = incoming_window
        self._outgoing_window = DEFAULT_SESSION_WINDOW
        self._incoming_transfers_since_flow = 0
        self._incoming_flow_threshold = self._flow_threshold(self._incoming_window)

        # Remote flow control
        self._remote_incoming_window = 0
        self._remote_outgoing_window = 0
        self._remote_incoming_window_available = asyncio.Event()

        # Ready event (set when BEGIN response received)
        self._ready = asyncio.Event()

    @staticmethod
    def _flow_threshold(window: int) -> int:
        return max(1, window // 2)

    @staticmethod
    def _remaining_window(start: int, window: int, current: int) -> int:
        consumed = (current - start) & 0xFFFFFFFF
        if consumed >= UINT32_HALF_RANGE:
            return window
        return max(window - consumed, 0)

    # -------------------------------------------------------------------------
    # Properties
    # -------------------------------------------------------------------------

    @property
    def connection(self) -> AmqpConnection:
        """Get parent connection."""
        return self._connection

    @property
    def channel(self) -> int:
        """Get channel number."""
        return self._channel

    @property
    def state(self) -> SessionState:
        """Get current session state."""
        return self._state_machine.state

    @property
    def is_mapped(self) -> bool:
        """Check if session is in MAPPED state."""
        return self._state_machine.is_mapped()

    @property
    def is_usable(self) -> bool:
        """Check if session can be used for operations."""
        return self._state_machine.is_usable()

    # -------------------------------------------------------------------------
    # Session Lifecycle
    # -------------------------------------------------------------------------

    async def begin(self) -> None:
        """
        Begin the session by sending BEGIN frame.

        This is called automatically by connection.create_session().
        """
        begin_frame = BeginFrame(
            next_outgoing_id=self._next_outgoing_id,
            incoming_window=self._incoming_window,
            outgoing_window=self._outgoing_window,
        )

        await self._connection.send_performative(self._channel, begin_frame)
        await self._state_machine.transition("send_begin")

        logger.debug("session.begin.sent", extra={"channel": self._channel})

    async def send_flow(self) -> None:
        """Send session-level FLOW advertising current session window state."""
        flow_frame = FlowFrame(
            next_incoming_id=self._next_incoming_id,
            incoming_window=self._incoming_window,
            next_outgoing_id=self._next_outgoing_id,
            outgoing_window=self._outgoing_window,
        )
        await self._connection.send_performative(self._channel, flow_frame)
        self._incoming_transfers_since_flow = 0

        logger.debug(
            "session.flow.sent",
            extra={
                "channel": self._channel,
                "next_incoming_id": self._next_incoming_id,
                "incoming_window": self._incoming_window,
            },
        )

    async def _record_incoming_transfer(self) -> None:
        if self._incoming_transfers_since_flow >= self._incoming_window:
            raise SessionError("Remote exceeded advertised incoming window")
        self._next_incoming_id = (self._next_incoming_id + 1) & 0xFFFFFFFF
        self._incoming_transfers_since_flow += 1
        if self._incoming_transfers_since_flow >= self._incoming_flow_threshold:
            await self.send_flow()

    async def wait_for_remote_incoming_window(self, timeout: float) -> None:
        while self._remote_incoming_window <= 0:
            try:
                await asyncio.wait_for(
                    self._remote_incoming_window_available.wait(),
                    timeout=timeout,
                )
            finally:
                if self._remote_incoming_window <= 0:
                    self._remote_incoming_window_available.clear()

    def consume_remote_incoming_window(self) -> None:
        if self._remote_incoming_window > 0:
            self._remote_incoming_window -= 1
        if self._remote_incoming_window <= 0:
            self._remote_incoming_window_available.clear()

    def allocate_outgoing_delivery_id(self) -> int:
        delivery_id = self._next_outgoing_delivery_id
        self._next_outgoing_delivery_id = (self._next_outgoing_delivery_id + 1) & 0xFFFFFFFF
        return delivery_id

    async def _ensure_incoming_window(self, minimum: int) -> None:
        # A session may combine credits from many links. FLOW encodes this as uint.
        minimum = min(minimum, 0xFFFFFFFF)
        if minimum <= self._incoming_window:
            return

        self._incoming_window = minimum
        self._incoming_flow_threshold = self._flow_threshold(self._incoming_window)
        if self.is_mapped:
            await self.send_flow()

    async def wait_ready(self, timeout: float = 10.0) -> None:
        """
        Wait for session to be ready (BEGIN response received).

        Args:
            timeout: Maximum time to wait

        Raises:
            asyncio.TimeoutError: If timeout expires
        """
        await asyncio.wait_for(self._ready.wait(), timeout)

    def invalidate(self) -> None:
        """
        Invalidate the session due to connection loss.

        This resets the session state to UNMAPPED and invalidates all links.
        The session cannot be reused after this - a new session must be created.
        """
        # Reset session state to UNMAPPED (not usable)
        self._state_machine.reset(SessionState.UNMAPPED)
        self._ready.clear()

        # Invalidate all links
        for link in self._links.values():
            link.invalidate()

        logger.debug("session.invalidated", extra={"channel": self._channel})

    async def end(self, _error: Exception | None = None) -> None:
        """
        End the session gracefully.

        Args:
            _error: Optional error that caused the end (reserved for future use)
        """
        if self._state_machine.is_terminal():
            return

        # Detach all links first
        for link in list(self._links.values()):
            try:
                await link.detach()
            except (TimeoutError, OSError):
                logger.warning(
                    "session.link.detach_error",
                    extra={"link": link.name},
                    exc_info=True,
                )

        # Send END if possible
        if self._state_machine.is_usable():
            try:
                end_frame = EndFrame()
                await self._connection.send_performative(self._channel, end_frame)
                await self._state_machine.transition("send_end")
            except (TimeoutError, OSError):
                logger.debug("session.end_frame.error", exc_info=True)

        # Remove from connection
        self._connection._remove_session(self._channel)

        logger.debug("session.ended", extra={"channel": self._channel})

    # -------------------------------------------------------------------------
    # Frame Handling
    # -------------------------------------------------------------------------

    async def handle_performative(self, performative: Any) -> None:
        """
        Handle an incoming performative for this session.

        Args:
            performative: The performative to handle
        """
        logger.debug(
            "session.performative.received",
            extra={"channel": self._channel, "type": type(performative).__name__},
        )

        if isinstance(performative, BeginFrame):
            await self._handle_begin(performative)
        elif isinstance(performative, EndFrame):
            await self._handle_end(performative)
        elif isinstance(performative, AttachFrame):
            await self._handle_attach(performative)
        elif isinstance(performative, DetachFrame):
            await self._handle_detach(performative)
        elif isinstance(performative, FlowFrame):
            await self._handle_flow(performative)
        elif isinstance(performative, TransferFrame):
            await self._handle_transfer(performative)
        elif isinstance(performative, DispositionFrame):
            await self._handle_disposition(performative)
        else:
            logger.warning(
                "session.performative.unhandled",
                extra={"channel": self._channel, "type": type(performative).__name__},
            )

    async def _handle_begin(self, begin: BeginFrame) -> None:
        """Handle BEGIN frame (session mapped)."""
        self._remote_incoming_window = begin.incoming_window or 0
        self._remote_outgoing_window = begin.outgoing_window or 0
        self._remote_handle_max = begin.handle_max
        self._next_incoming_id = begin.next_outgoing_id
        if self._remote_incoming_window > 0:
            self._remote_incoming_window_available.set()
        else:
            self._remote_incoming_window_available.clear()

        await self._state_machine.transition("recv_begin")
        self._ready.set()

        logger.debug(
            "session.mapped",
            extra={
                "channel": self._channel,
                "remote_incoming": self._remote_incoming_window,
                "remote_outgoing": self._remote_outgoing_window,
            },
        )

    async def _handle_end(self, _end: EndFrame) -> None:
        """Handle END frame."""
        logger.debug("session.end.received", extra={"channel": self._channel})

        with contextlib.suppress(ValueError):
            await self._state_machine.transition("recv_end")

        # Send END response if we haven't already
        if self._state_machine.state == SessionState.END_RCVD:
            with contextlib.suppress(OSError, asyncio.TimeoutError, ValueError):
                await self._connection.send_performative(self._channel, EndFrame())
                await self._state_machine.transition("send_end")

        self._connection._remove_session(self._channel)

    async def _handle_attach(self, attach: AttachFrame) -> None:
        """Handle ATTACH frame (link attached)."""
        name = attach.name
        if isinstance(name, bytes):
            name = name.decode()

        remote_handle = attach.handle
        if remote_handle is None:
            logger.error("session.attach.missing_handle", extra={"channel": self._channel})
            return

        if name in self._links:
            link = self._links[name]
            link._remote_handle = remote_handle
            self._links_by_remote_handle[remote_handle] = link
            await link._handle_attach(attach)
        elif name in self._detaching_unattached:
            # Our DETACH crossed the partner's ATTACH; its DETACH reply frees the handle.
            self._detaching_handles[remote_handle] = self._detaching_unattached.pop(name)
        else:
            logger.warning(
                "session.attach.unknown_link",
                extra={"channel": self._channel, "link": name},
            )

    async def _handle_detach(self, detach: DetachFrame) -> None:
        """Handle DETACH frame."""
        handle = detach.handle
        if handle is None:
            return

        if handle in self._links_by_remote_handle:
            link = self._links_by_remote_handle[handle]
            await link._handle_detach(detach)
        elif self._detaching_handles.pop(handle, None) is None:
            logger.warning(
                "session.detach.unknown_handle",
                extra={"channel": self._channel, "handle": handle},
            )

    async def _handle_flow(self, flow: FlowFrame) -> None:
        """Handle FLOW frame."""
        # Update session-level flow control
        if flow.next_incoming_id is not None:
            self._remote_incoming_window = self._remaining_window(
                flow.next_incoming_id or 0,
                flow.incoming_window or 0,
                self._next_outgoing_id,
            )
            if self._remote_incoming_window > 0:
                self._remote_incoming_window_available.set()
            else:
                self._remote_incoming_window_available.clear()
        self._remote_outgoing_window = self._remaining_window(
            flow.next_outgoing_id,
            flow.outgoing_window,
            self._next_incoming_id,
        )

        # Dispatch to link if handle specified
        if flow.handle is not None and flow.handle in self._links_by_remote_handle:
            link = self._links_by_remote_handle[flow.handle]
            await link._handle_flow(flow)

    async def _handle_transfer(self, transfer: TransferFrame) -> None:
        """Handle TRANSFER frame (incoming message)."""
        await self._record_incoming_transfer()
        handle = transfer.handle
        if handle is None:
            logger.error("session.transfer.missing_handle", extra={"channel": self._channel})
            return

        if handle in self._links_by_remote_handle:
            link = self._links_by_remote_handle[handle]
            if isinstance(link, links.ReceiverLink):
                await link._handle_transfer(transfer)
            else:
                logger.warning(
                    "session.transfer.sender_link",
                    extra={"channel": self._channel, "handle": handle},
                )
        else:
            logger.warning(
                "session.transfer.unknown_handle",
                extra={
                    "channel": self._channel,
                    "handle": handle,
                    "known": list(self._links_by_remote_handle.keys()),
                },
            )

    async def _handle_disposition(self, disposition: DispositionFrame) -> None:
        """Handle DISPOSITION frame."""
        if disposition.role:
            # Dispositions from the remote receiver settle deliveries sent by our sender links.
            for link in list(self._links.values()):
                if isinstance(link, links.SenderLink):
                    await link._handle_disposition(disposition)

        # For now, just log
        logger.debug(
            "session.disposition.received",
            extra={
                "channel": self._channel,
                "first": disposition.first,
                "last": disposition.last,
                "settled": disposition.settled,
            },
        )

    # -------------------------------------------------------------------------
    # Link Management
    # -------------------------------------------------------------------------

    def _allocate_handle(self) -> int:
        """
        Allocate the lowest free link handle (Part 2 §2.7.2).

        A handle stays in use until both DETACH frames are exchanged, and must not exceed the
        partner's handle-max.

        Raises:
            SessionError: If every handle up to the partner's handle-max is in use
        """
        in_use = (
            self._links_by_handle.keys()
            | set(self._detaching_handles.values())
            | set(self._detaching_unattached.values())
        )
        handle = next(h for h in range(len(in_use) + 1) if h not in in_use)
        if handle > self._remote_handle_max:
            raise SessionError(
                f"No free link handle: the partner's handle-max is {self._remote_handle_max}",
            )
        return handle

    async def create_sender(
        self,
        address: str,
        name: str | None = None,
    ) -> SenderLink:
        """
        Create a sender link.

        Args:
            address: Target address (queue/topic name)
            name: Link name (auto-generated if not provided)

        Returns:
            A new SenderLink

        Raises:
            SessionError: If session is not usable
        """
        if not self.is_mapped:
            await self.wait_ready()

        if not self.is_usable:
            raise SessionError("Session is not usable")

        if name is None:
            name = f"sender-{address}-{len(self._links)}"

        handle = self._allocate_handle()
        link = links.SenderLink(self, name, address, handle)
        self._links[name] = link
        self._links_by_handle[handle] = link

        await link.attach()
        await link.wait_ready()  # Wait for ATTACH response
        return link

    async def create_receiver(
        self,
        address: str,
        callback: _ReceiverCallback,
        name: str | None = None,
        prefetch: int = 100,
        *,
        credit_batch: int = 1,
    ) -> ReceiverLink:
        """
        Create a receiver link.

        Args:
            address: Source address (queue/topic name)
            callback: Function to call when message received
            name: Link name (auto-generated if not provided)
            prefetch: Number of messages to pre-fetch (maps to AMQP link credit).
                Use this to control concurrency at the protocol level.
            credit_batch: Settled deliveries whose credit is restored with one FLOW.

        Returns:
            A new ReceiverLink

        Raises:
            SessionError: If session is not usable
        """
        if not self.is_mapped:
            await self.wait_ready()

        if not self.is_usable:
            raise SessionError("Session is not usable")

        if name is None:
            name = f"receiver-{address}-{len(self._links)}"

        self._receiver_prefetch_total += prefetch
        await self._ensure_incoming_window(self._receiver_prefetch_total)

        handle = self._allocate_handle()
        link = links.ReceiverLink(
            self,
            name,
            address,
            handle,
            callback,
            prefetch=prefetch,
            credit_batch=credit_batch,
        )
        self._links[name] = link
        self._links_by_handle[handle] = link

        attachment = asyncio.create_task(link.attach())
        try:
            # Cancellation during write can arrive after ATTACH was sent.
            # Let attach record its state before deciding whether to detach.
            await asyncio.wait({attachment})
            attachment.result()
            await link.wait_ready()  # Wait for ATTACH response
        except BaseException:
            await asyncio.gather(attachment, return_exceptions=True)
            try:
                await link.detach()
            except Exception:
                logger.exception("session.receiver.detach_error", extra={"link": name})
            finally:
                self._remove_link(link)
            raise
        return link

    # Backward-compatible aliases
    async def create_sender_link(
        self,
        address: str,
        name: str,
    ) -> SenderLink:
        """Create a sender link (alias for create_sender)."""
        return await self.create_sender(address, name)

    async def create_receiver_link(
        self,
        address: str,
        name: str,
        callback: _ReceiverCallback,
    ) -> ReceiverLink:
        """Create a receiver link (alias for create_receiver)."""
        return await self.create_receiver(address, callback, name)

    def _remove_link(self, link: SenderLink | ReceiverLink) -> None:
        """Remove a link from the session."""
        if link.name in self._links:
            del self._links[link.name]
        if link._handle in self._links_by_handle:
            del self._links_by_handle[link._handle]
        if link._remote_handle is not None and link._remote_handle in self._links_by_remote_handle:
            del self._links_by_remote_handle[link._remote_handle]
        if link.state is LinkState.DETACH_SENT:
            # The partner has not answered our DETACH yet, so the handle is still in use.
            if link._remote_handle is None:
                self._detaching_unattached[link.name] = link._handle
            else:
                self._detaching_handles[link._remote_handle] = link._handle
