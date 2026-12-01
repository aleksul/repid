import asyncio
from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import grpc.aio

from repid.connections.pubsub.protocol import (
    ChannelConfig,
    InsecureCredentials,
    ResilienceState,
    proto,
)
from repid.connections.pubsub.protocol import subscriber as sub_module
from tests.intake import CallbackIntake, callback_intake
from tests.waiting import wait_until


def _make_subscriber(**overrides: Any) -> sub_module.PubsubSubscriber:
    """Helper to create a subscriber with sensible defaults."""
    defaults: dict[str, Any] = {
        "channel": MagicMock(spec=grpc.aio.Channel),
        "channel_configs": [],
        "credentials_provider": InsecureCredentials(),
        "resilience_state": MagicMock(spec=ResilienceState),
        "server": MagicMock(),
        "stream_ack_deadline_seconds": 10,
    }
    defaults.update(overrides)
    return sub_module.PubsubSubscriber(**defaults)


def _make_config(intake: CallbackIntake | None = None, **overrides: Any) -> ChannelConfig:
    """Helper to create a ChannelConfig with sensible defaults."""
    intake = intake or callback_intake({"chan1": AsyncMock()})
    defaults: dict[str, Any] = {
        "channel": "chan1",
        "subscription_path": "sub1",
        "intake": intake.channels["chan1"],
    }
    defaults.update(overrides)
    return ChannelConfig(**defaults)


async def test_streaming_pull_loop_normal_execution() -> None:
    config = _make_config()
    subscriber = _make_subscriber(channel_configs=[config])

    async def run_once(*_args: Any) -> None:
        subscriber._shutdown_event.set()

    with patch.object(subscriber, "_run_streaming_pull", side_effect=run_once) as mock_run:
        await subscriber._streaming_pull_loop(config)

        mock_run.assert_called_once_with(config)


async def test_streaming_pull_loop_retry_logic() -> None:
    config = _make_config()
    resilience_state = MagicMock(spec=ResilienceState)
    resilience_state.is_retryable.return_value = True
    resilience_state.should_retry.return_value = True
    resilience_state.calculate_delay.return_value = 0.01

    subscriber = _make_subscriber(resilience_state=resilience_state)

    call_count = 0

    async def run_mock(*_args: Any) -> None:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise grpc.aio.AioRpcError(
                code=grpc.StatusCode.UNAVAILABLE,
                initial_metadata=MagicMock(),
                trailing_metadata=MagicMock(),
                details="error",
            )
        subscriber._shutdown_event.set()

    with patch.object(subscriber, "_run_streaming_pull", side_effect=run_mock) as mock_run:
        await subscriber._streaming_pull_loop(config)

        assert mock_run.call_count == 2
        resilience_state.record_failure.assert_called_once()


async def test_run_streaming_pull_logic() -> None:
    channel = MagicMock(spec=grpc.aio.Channel)
    stream_mock = MagicMock()
    channel.stream_stream.return_value = stream_mock

    intake = callback_intake({"chan1": AsyncMock()})
    config = _make_config(intake)

    subscriber = _make_subscriber(
        channel=channel,
        channel_configs=[config],
        resilience_state=MagicMock(spec=ResilienceState, record_success=AsyncMock()),
    )

    msg1 = proto.ReceivedMessage(
        message=proto.PubsubMessage(data=b"data"),
        ack_id="ack1",
        delivery_attempt=1,
    )

    continue_stream = asyncio.Event()

    async def stream_iterator() -> AsyncIterator[proto.StreamingPullResponse]:
        yield proto.StreamingPullResponse(received_messages=[msg1])
        await continue_stream.wait()
        subscriber._shutdown_event.set()

    captured_iterator: AsyncIterator[proto.StreamingPullRequest] | None = None

    def side_effect(
        iterator: AsyncIterator[proto.StreamingPullRequest],
    ) -> MagicMock:
        nonlocal captured_iterator
        captured_iterator = iterator
        call = MagicMock()
        call.__aiter__.side_effect = stream_iterator
        return call

    stream_mock.side_effect = side_effect

    task = asyncio.create_task(subscriber._run_streaming_pull(config))

    await wait_until(lambda: captured_iterator is not None)

    assert captured_iterator is not None
    gen = captured_iterator

    req1 = await anext(gen)
    assert req1.subscription == "sub1"

    await wait_until(lambda: intake.submitted)

    (submitted,) = intake.submitted
    assert submitted.payload == b"data"

    continue_stream.set()
    await task

    if hasattr(gen, "aclose"):
        await gen.aclose()


async def test_lifecycle_control() -> None:
    subscriber = _make_subscriber()

    assert subscriber.is_active

    await subscriber.pause()
    assert not subscriber.is_active
    assert not subscriber._pause_event.is_set()

    await subscriber.resume()
    assert subscriber.is_active
    assert subscriber._pause_event.is_set()

    subscriber._task = asyncio.create_task(asyncio.sleep(0.1))

    await subscriber.close()
    assert not subscriber.is_active
    assert subscriber._close_task is not None
    assert subscriber._close_task.done()
    assert subscriber._task.cancelled()


async def test_process_response_directly() -> None:
    intake = callback_intake({"chan1": AsyncMock()})
    config = _make_config(intake)
    subscriber = _make_subscriber(channel_configs=[config])

    msg = proto.PubsubMessage(data=b"test-data")
    response = proto.StreamingPullResponse(
        received_messages=[
            proto.ReceivedMessage(message=msg, ack_id="a1"),
            proto.ReceivedMessage(message=None),  # should be skipped
        ],
    )

    await subscriber._process_response(response, config)

    assert len(intake.submitted) == 1
    await intake.join()
