from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from typing import Annotated, Any
from unittest.mock import AsyncMock, Mock

import pytest
from annotated_types import Gt
from pydantic import ValidationError

from repid import Header, Message, Repid, Router
from repid._utils._typing import override
from repid.connections.abc import MessageAction
from repid.converter import BasicConverter, DefaultConverter
from repid.data import ActorExecutionContext, MessageData
from repid.dependencies import Depends, MessageDependency
from repid.dependencies._utils import DependencyContext, get_dependency, resolve_dependencies
from repid.dependencies.message_dependency import EnhancedReceivedMessage
from repid.serializer import default_serializer
from repid.test_client import TestClient

_CONVERTER_CONTEXT = ActorExecutionContext(
    server=Mock(),
    publish=AsyncMock(),
    default_serializer=default_serializer,
)


def test_depends_raises_on_both_run_in_process_and_pool_executor() -> None:
    executor = ThreadPoolExecutor(max_workers=1)

    with pytest.raises(
        ValueError,
        match=r"Specify either 'run_in_process' or 'pool_executor', not both\.",
    ):
        Depends(lambda: None, run_in_process=True, pool_executor=executor)

    dep = Depends(lambda: None)
    with pytest.raises(
        ValueError,
        match=r"Specify either 'run_in_process' or 'pool_executor', not both\.",
    ):
        dep.override(lambda: None, run_in_process=True, pool_executor=executor)


async def test_simple_message_dependency() -> None:
    app = Repid()
    router = Router()

    received_message_id = None

    @router.actor
    async def myactor(m: Message) -> None:
        nonlocal received_message_id
        received_message_id = m.message_id

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        assert len(client._sent_messages) == 1
        msg = client._sent_messages[0]
        assert received_message_id == msg.message_id


async def test_message_dependency_ack() -> None:
    app = Repid()
    router = Router()

    @router.actor
    async def myactor(m: Message) -> None:
        await m.ack()

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        assert len(client._sent_messages) == 1
        msg = client._sent_messages[0]
        assert msg.acked


async def test_message_dependency_nack() -> None:
    app = Repid()
    router = Router()

    @router.actor
    async def myactor(m: Message) -> None:
        await m.nack()

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        assert len(client._sent_messages) == 1
        msg = client._sent_messages[0]
        assert msg.nacked


async def test_message_dependency_reject() -> None:
    app = Repid()
    router = Router()

    @router.actor
    async def myactor(m: Message) -> None:
        await m.reject()

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        assert len(client._sent_messages) == 1
        msg = client._sent_messages[0]
        assert msg.rejected


async def test_message_dependency_send_message() -> None:
    app = Repid()
    router = Router()

    @router.actor
    async def myactor(m: Message) -> None:
        await m.send_message_json(
            channel="other_channel",
            payload={"foo": "bar"},
            headers={"topic": "other_actor"},
        )

    received_other = False

    @router.actor(channel="other_channel")
    async def other_actor(m: Message) -> None:
        nonlocal received_other
        received_other = True
        assert m.payload == b'{"foo":"bar"}'

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        assert len(client._sent_messages) == 2

        while not client._message_queue.empty():
            _, msg = await client._message_queue.get()
            await client._process_message(msg)

        assert received_other


async def test_message_dependency_reply() -> None:
    app = Repid()
    router = Router()

    @router.actor
    async def myactor(m: Message) -> None:
        await m.reply_json(payload={"response": "ok"}, channel="default")

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        assert len(client._sent_messages) == 2
        msg = client._sent_messages[0]
        assert len(msg._reply_messages) == 1
        channel, reply_msg = msg._reply_messages[0]
        assert channel == "default"
        assert reply_msg.payload == b'{"response":"ok"}'


async def test_message_dependency_reply_fallback() -> None:
    def _default_serializer(data: object) -> bytes:
        _ = data
        return b""

    server = Mock(capabilities={"supports_native_reply": False}, publish=AsyncMock())
    msg_mock = Mock(
        reply=AsyncMock(side_effect=NotImplementedError),
        ack=AsyncMock(),
        reply_to="fallback_channel",
    )

    publish = AsyncMock()

    enhanced = EnhancedReceivedMessage(
        server=server,
        message=msg_mock,
        default_serializer=_default_serializer,
        publish=publish,
    )

    await enhanced.reply(payload=b"test-fallback")

    server.publish.assert_called_once()
    publish.assert_not_awaited()
    msg_mock.ack.assert_called_once()

    msg_mock.reply_to = None
    with pytest.raises(ValueError, match="Reply channel is not set"):
        await enhanced.reply(payload=b"test-fallback")


async def test_depends() -> None:
    app = Repid()
    router = Router()

    received = None

    def _mydependency() -> str:
        return "aaa"

    @router.actor
    async def myactor(arg1: str, d: Annotated[str, Depends(_mydependency)]) -> None:  # noqa: ARG001
        nonlocal received
        received = d

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={"arg1": "hello"},
            headers={"topic": "myactor"},
        )

    assert received == "aaa"


async def test_sub_depends() -> None:
    app = Repid()
    router = Router()

    received = None

    async def _sub_dependency() -> str:
        return "sub"

    async def _dependency(sub: Annotated[str, Depends(_sub_dependency)]) -> str:
        return f"dep_{sub}"

    @router.actor
    async def myactor(d: Annotated[str, Depends(_dependency)]) -> None:
        nonlocal received
        received = d

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={},
            headers={"topic": "myactor"},
        )

    assert received == "dep_sub"


def test_positional_only_arg_raises() -> None:
    def mysubdependency(m: str, /) -> str:
        return f"{m}"

    with pytest.raises(
        ValueError,
        match="Positional-only arguments in dependencies are not supported",
    ):
        Depends(mysubdependency)


async def test_depends_with_default_arg_not_in_payload() -> None:
    app = Repid()
    router = Router()

    received = None

    def mydep(x: str, y: str = "default_value") -> str:
        return f"{x}_{y}"

    @router.actor(converter=BasicConverter)  # use basic converter to avoid pydantic defaults
    async def myactor(d: Annotated[str, Depends(mydep)]) -> None:
        nonlocal received
        received = d

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={"x": "hello"},
            headers={"topic": "myactor"},
        )

    assert received == "hello_default_value"


async def test_depends_with_basic_converter_missing_arg() -> None:
    app = Repid()
    router = Router()

    def mydep(x: str) -> str:
        return x

    @router.actor(converter=BasicConverter)  # use basic converter to avoid pydantic validation
    async def myactor(d: Annotated[str, Depends(mydep)]) -> None:
        pass

    app.include_router(router)

    async with TestClient(app, raise_on_actor_error=False) as client:
        await client.send_message_json(
            channel="default",
            payload={},
            headers={"topic": "myactor"},
        )

        processed = client.get_processed_messages()
        assert len(processed) == 1
        assert processed[0].exception is not None
        assert "Missing required argument 'x'" in str(processed[0].exception)


async def test_multiple_depends() -> None:
    app = Repid()
    router = Router()

    received = None
    received2 = None

    async def mydependency() -> str:
        return "aaa"

    def myseconddependency() -> int:
        return 123

    @router.actor
    async def myactor(
        arg1: str,  # noqa: ARG001
        d: Annotated[str, Depends(mydependency)],
        d2: Annotated[int, Depends(myseconddependency)],
    ) -> None:
        nonlocal received, received2
        received = d
        received2 = d2

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={"arg1": "hello"},
            headers={"topic": "myactor"},
        )

    assert received == "aaa"
    assert received2 == 123


async def test_dependency_override() -> None:
    app = Repid()
    router = Router()

    received = None

    async def mydependency() -> str:
        return "aaa"

    def another_dependency() -> str:
        return "bbb"

    dep = Depends(mydependency)

    @router.actor
    async def myactor(arg1: str, d: Annotated[str, dep]) -> None:  # noqa: ARG001
        nonlocal received
        received = d

    dep.override(another_dependency)

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={"arg1": "hello"},
            headers={"topic": "myactor"},
        )

    assert received == "bbb"


async def test_dependency_with_default_value() -> None:
    app = Repid()
    router = Router()

    received = None

    def mydependency(value: int = 42) -> int:
        return value * 2

    @router.actor
    async def myactor(d: Annotated[int, Depends(mydependency)]) -> None:
        nonlocal received
        received = d

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

    assert received == 84


async def test_async_dependency() -> None:
    app = Repid()
    router = Router()

    received = None

    async def mydependency() -> str:
        return "async_value"

    @router.actor
    async def myactor(d: Annotated[str, Depends(mydependency)]) -> None:
        nonlocal received
        received = d

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

    assert received == "async_value"


async def test_dependency_injection_complex() -> None:
    router = Router()

    captured_values = {}

    async def sub_dependency_function(
        other: int,
        ommitted_param: str = "default",
        third_header: Annotated[int, Header()] = 3,
    ) -> int:
        captured_values["sub_dependency"] = {
            "other": other,
            "ommitted_param": ommitted_param,
            "third_header": third_header,
        }
        return 42

    async def dependency_function(
        what: str,
        sub_dep: Annotated[int, Depends(sub_dependency_function)],
        other_header: Annotated[int, Gt(0), Header(name="another_one")] = 1,
    ) -> str:
        captured_values["dependency"] = {
            "what": what,
            "sub_dep": sub_dep,
            "other_header": other_header,
        }
        return "Dependency Resolved"

    @router.actor
    async def useless(
        some_header: Annotated[int, Header(name="other_name")],
        dependency: Annotated[str, Depends(dependency_function)],
    ) -> None:
        captured_values["actor"] = {
            "some_header": some_header,
            "dependency": dependency,
        }

    app = Repid()
    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={"what": "Hello", "other": "123"},
            headers={"topic": "useless", "other_name": "1234567", "another_one": "42"},
        )

    assert captured_values["sub_dependency"]["other"] == 123
    assert captured_values["sub_dependency"]["ommitted_param"] == "default"
    assert captured_values["sub_dependency"]["third_header"] == 3

    assert captured_values["dependency"]["what"] == "Hello"
    assert captured_values["dependency"]["sub_dep"] == 42
    assert captured_values["dependency"]["other_header"] == 42

    assert captured_values["actor"]["some_header"] == 1234567
    assert captured_values["actor"]["dependency"] == "Dependency Resolved"


async def test_header_dependency() -> None:
    app = Repid()
    router = Router()

    received_headers: dict[str, Any] = {}

    @router.actor
    async def myactor(
        h1: Annotated[str, Header()],
        h2: Annotated[str, Header(name="custom-header")],
        h3: Annotated[int, Header()] = 123,
        h4: Annotated[str, Header()] = "default",
    ) -> None:
        received_headers["h1"] = h1
        received_headers["h2"] = h2
        received_headers["h3"] = h3
        received_headers["h4"] = h4

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={},
            headers={"topic": "myactor", "h1": "value1", "custom-header": "value2", "h3": "456"},
        )

    assert received_headers["h1"] == "value1"
    assert received_headers["h2"] == "value2"
    assert received_headers["h3"] == 456
    assert received_headers["h4"] == "default"


async def test_header_dependency_validation_error() -> None:
    app = Repid()
    router = Router()

    received = False

    @router.actor
    async def myactor(h: Annotated[int, Header()]) -> None:  # noqa: ARG001
        nonlocal received
        received = True

    app.include_router(router)

    async with TestClient(app) as client:
        with pytest.raises(ValidationError):
            await client.send_message_json(
                channel="default",
                payload={},
                headers={"topic": "myactor", "h": "not-an-int"},
            )

    assert not received


async def test_annotated_without_dependency() -> None:
    app = Repid()
    router = Router()

    received = None

    @router.actor
    async def myactor(arg: Annotated[int, Gt(3)]) -> None:
        nonlocal received
        received = arg

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={"arg": "15"},
            headers={"topic": "myactor"},
        )

    assert received == 15


@pytest.mark.parametrize("dependency_cls", [Header, MessageDependency])
async def test_class_instead_of_instance_dependency_raises_warning(
    dependency_cls: type[Header | MessageDependency],
) -> None:
    router = Router()

    with pytest.warns(
        UserWarning,
        match="Using Header or Message classes directly as dependency has no effect.",
    ):

        @router.actor
        async def myactor(msg: Annotated[int, dependency_cls]) -> None:
            pass


async def test_message_properties() -> None:
    app = Repid()
    router = Router()

    captured: dict[str, Any] = {}

    @router.actor
    async def myactor(m: Message) -> None:
        nonlocal captured
        captured = {
            "payload": m.payload,
            "headers": m.headers,
            "content_type": m.content_type,
            "channel": m.channel,
            "is_acted_on": m.is_acted_on,
        }

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={"key": "value"},
            headers={"topic": "myactor", "custom": "header"},
        )

    assert captured == {
        "payload": b'{"key":"value"}',
        "headers": {"topic": "myactor", "custom": "header"},
        "content_type": "application/json",
        "channel": "default",
        "is_acted_on": False,
    }


async def test_message_action_property() -> None:
    app = Repid()
    router = Router()

    captured_action_before: MessageAction | None = None
    captured_action_after: MessageAction | None = None

    @router.actor(confirmation_mode="manual")
    async def myactor(m: Message) -> None:
        nonlocal captured_action_before, captured_action_after
        captured_action_before = m.action
        await m.nack()
        captured_action_after = m.action

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={},
            headers={"topic": "myactor"},
        )

    assert captured_action_before is None
    assert captured_action_after == MessageAction.nacked


async def test_message_send_message_raw() -> None:
    app = Repid()
    router = Router()

    @router.actor
    async def myactor(m: Message) -> None:
        await m.send_message(
            channel="other",
            payload=b"raw bytes",
            headers={"topic": "other_actor"},
            content_type="application/octet-stream",
        )

    @router.actor(channel="other")
    async def other_actor(m: Message) -> None:
        pass

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        assert len(client._sent_messages) == 2


async def test_message_reply_raw() -> None:
    app = Repid()
    router = Router()

    @router.actor
    async def myactor(m: Message) -> None:
        await m.reply(
            payload=b"raw response",
            content_type="application/octet-stream",
            channel="default",
        )

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(channel="default", payload={}, headers={"topic": "myactor"})

        msg = client._sent_messages[0]
        assert len(msg._reply_messages) == 1
        _, reply = msg._reply_messages[0]
        assert reply.payload == b"raw response"


async def test_depends_missing_required_argument() -> None:
    def _dep_with_required_arg(required_arg: str) -> str:
        return required_arg

    async def _fn_with_required_dep_arg(d: Annotated[str, Depends(_dep_with_required_arg)]) -> None:
        pass

    conv = DefaultConverter(_fn_with_required_dep_arg, correlation_id=None, fn_locals=locals())

    with pytest.raises(ValueError, match="Field required"):
        await conv.convert_inputs(
            message=MessageData(  # pyrefly: ignore[bad-argument-type]
                payload=b"{}",  # empty payload, missing required_arg
                headers=None,
                content_type="application/json",
            ),
            actor=None,  # pyrefly: ignore[bad-argument-type]
            actor_context=_CONVERTER_CONTEXT,
        )


async def test_depends_uses_default_for_missing_argument() -> None:
    def _dep_with_default_arg(arg_with_default: str = "default_value") -> str:
        return arg_with_default

    async def _fn_with_default_dep_arg(d: Annotated[str, Depends(_dep_with_default_arg)]) -> None:
        pass

    conv = DefaultConverter(_fn_with_default_dep_arg, correlation_id=None, fn_locals=locals())

    args, kwargs = await conv.convert_inputs(
        message=MessageData(  # pyrefly: ignore[bad-argument-type]
            payload=b"{}",
            headers=None,
            content_type="application/json",
        ),
        actor=None,  # pyrefly: ignore[bad-argument-type]
        actor_context=_CONVERTER_CONTEXT,
    )
    assert args == []
    assert kwargs == {"d": "default_value"}


def test_get_dependency_skips_class_metadata() -> None:
    result = get_dependency(Annotated[str, Header])
    assert result is None

    header_instance = Header()
    result = get_dependency(Annotated[str, header_instance])
    assert result is header_instance


def _dependency_context(headers: dict[str, Any] | None = None) -> DependencyContext:
    return DependencyContext(
        message=Mock(),
        actor=Mock(),
        actor_context=_CONVERTER_CONTEXT,
        parsed_args=[],
        parsed_kwargs={},
        parsed_headers=headers or {},
        headers_id_to_name={},
    )


async def test_resolve_dependencies_runs_lookups_in_caller_task() -> None:
    resolved_in: list[asyncio.Task[object] | None] = []

    class RecordingHeader(Header):
        @override
        async def resolve(self, *, context: DependencyContext) -> object:
            resolved_in.append(asyncio.current_task())
            return await super().resolve(context=context)

    class RecordingMessage(MessageDependency):
        @override
        async def resolve(self, *, context: DependencyContext) -> EnhancedReceivedMessage:
            resolved_in.append(asyncio.current_task())
            return await super().resolve(context=context)

    header = RecordingHeader()
    context = _dependency_context({"h": "value"})
    context.headers_id_to_name[id(header)] = "h"

    resolved = await resolve_dependencies({"h": header, "m": RecordingMessage()}, context)

    assert resolved["h"] == "value"
    assert isinstance(resolved["m"], EnhancedReceivedMessage)
    assert resolved_in == [asyncio.current_task(), asyncio.current_task()]


async def test_resolve_dependencies_runs_depends_concurrently() -> None:
    first_started = asyncio.Event()
    second_started = asyncio.Event()

    async def first() -> str:
        first_started.set()
        await second_started.wait()
        return "first"

    async def second() -> str:
        second_started.set()
        await first_started.wait()
        return "second"

    resolved = await asyncio.wait_for(
        resolve_dependencies(
            {"a": Depends(first), "b": Depends(second)},
            _dependency_context(),
        ),
        timeout=1.0,
    )

    assert resolved == {"a": "first", "b": "second"}


async def test_resolve_dependencies_isolates_depends_context() -> None:
    var: ContextVar[str] = ContextVar("var", default="caller")

    async def set_var() -> str:
        var.set("dependency")
        return var.get()

    resolved = await resolve_dependencies({"d": Depends(set_var)}, _dependency_context())

    assert resolved == {"d": "dependency"}
    assert var.get() == "caller"


async def test_resolve_dependencies_failed_lookup_skips_depends() -> None:
    called = False

    async def dependency() -> None:
        nonlocal called
        called = True

    with pytest.raises(KeyError):
        await resolve_dependencies(
            {"h": Header(), "d": Depends(dependency)},
            _dependency_context(),
        )

    assert not called


async def test_resolve_dependencies_failure_cancels_remaining_depends() -> None:
    slow_cancelled = asyncio.Event()

    async def failing() -> int:
        raise ValueError("dependency failed")

    async def slow() -> int:
        try:
            await asyncio.Future()
        finally:
            slow_cancelled.set()
        return 0  # pragma: no cover

    async def also_failing() -> int:
        await asyncio.sleep(0)
        raise RuntimeError("superseded failure")

    with pytest.raises(ValueError, match="dependency failed"):
        await resolve_dependencies(
            {"a": Depends(failing), "b": Depends(slow), "c": Depends(also_failing)},
            _dependency_context(),
        )
    assert slow_cancelled.is_set()


async def test_resolve_dependencies_reports_a_failure_before_earlier_depends_finish() -> None:
    slow_cancelled = asyncio.Event()

    async def slow() -> int:
        try:
            await asyncio.Future()
        finally:
            slow_cancelled.set()
        return 0  # pragma: no cover

    async def failing() -> int:
        raise ValueError("dependency failed")

    with pytest.raises(ValueError, match="dependency failed"):
        await asyncio.wait_for(
            resolve_dependencies(
                {"slow": Depends(slow), "failing": Depends(failing)},
                _dependency_context(),
            ),
            1,
        )
    assert slow_cancelled.is_set()


async def test_resolve_dependencies_cancellation_cancels_depends() -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def waits() -> int:
        started.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()
        return 0  # pragma: no cover

    resolving = asyncio.create_task(
        resolve_dependencies({"a": Depends(waits)}, _dependency_context()),
    )
    await asyncio.wait_for(started.wait(), 1)
    resolving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await resolving
    assert cancelled.is_set()


def test_sync_local_dependency_resolves_module_level_annotations() -> None:
    # A sync dependency is wrapped by asyncify, whose module doesn't define `Message`.
    def _dependency(msg: Message) -> str:
        return msg.channel

    dep = Depends(_dependency)

    assert isinstance(dep._subdependencies["msg"], MessageDependency)


async def test_depends_ignores_variadic_parameters_and_message_subdependency() -> None:
    app = Repid()
    router = Router()

    received = None

    def _dependency(msg: Message, *args: str, **kwargs: str) -> str:  # noqa: ARG001
        return msg.channel

    @router.actor
    async def myactor(d: Annotated[str, Depends(_dependency)]) -> None:
        nonlocal received
        received = d

    app.include_router(router)

    async with TestClient(app) as client:
        await client.send_message_json(
            channel="default",
            payload={},
            headers={"topic": "myactor"},
        )

    assert received == "default"


def test_basic_converter_maps_no_headers_for_message_dependencies() -> None:
    def _dependency(msg: Message) -> str:
        return msg.channel

    async def fn(msg: Message, d: Annotated[str, Depends(_dependency)]) -> None: ...

    converter = BasicConverter(fn, correlation_id=None, fn_locals={"_dependency": _dependency})

    assert converter.headers_id_to_name == {}
    assert converter.header_defaults == {}
