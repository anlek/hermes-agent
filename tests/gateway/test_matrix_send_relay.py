"""``hermes send`` / worker processes hand Matrix sends to the gateway that owns the crypto store."""

import asyncio
import sys
from types import SimpleNamespace

import pytest

import gateway.run as gateway_run
from gateway.config import Platform
from gateway.outbound.senders import _send_matrix_via_adapter
from gateway.run_bootstrap import _start_gateway_start_control_socket

ROOM = "!room:example.org"


class _SecondClient:
    """The one-off client; opening it beside a running gateway is the bug."""

    opened = 0

    def __init__(self, _config):
        type(self).opened += 1

    async def connect(self):
        return True

    async def disconnect(self):
        pass

    async def send(self, chat_id, message, metadata=None):
        return SimpleNamespace(success=True, message_id="$one-off")


@pytest.fixture
def send_from_another_process(tmp_path, monkeypatch):
    """``run(adapter, served=...)``: a gateway for this home on a real control socket, then one send
    made the way another process makes it (no gateway runner on the sending side)."""
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setitem(sys.modules, "plugins.platforms.matrix.adapter",
                        SimpleNamespace(MatrixAdapter=_SecondClient))
    monkeypatch.setattr(_SecondClient, "opened", 0)

    async def run(adapter, *, served=True):
        loop = asyncio.get_running_loop()
        runner = SimpleNamespace(
            _gateway_loop=loop, session_runtime_descriptor={}, session_ticket_store=None,
            _served_profile_for_home=lambda home: "default" if served and home == tmp_path else None,
            _authorization_adapter=lambda platform, _profile: adapter if platform == Platform.MATRIX else None,
            _shared_bot_target_allowed=lambda *_: True)
        sending = []  # the sender's own (empty) runner lookup comes first; the gateway handler's follow
        monkeypatch.setattr(gateway_run, "_gateway_runner_ref",
                            lambda: runner if sending else sending.append(1))
        server = await _start_gateway_start_control_socket(runner)
        assert server is not None
        try:
            return await _send_matrix_via_adapter(
                SimpleNamespace(enabled=True, token="tok", extra={}), ROOM, "hello", thread_id="$thread")
        finally:
            await server.stop()
            server.cleanup_files()

    return run


@pytest.mark.platforms("posix")
@pytest.mark.asyncio
async def test_running_gateway_does_the_send_on_its_own_loop(send_from_another_process):
    sent = []

    class Live:
        async def send(self, chat_id, message, metadata=None):
            sent.append((asyncio.get_running_loop(), chat_id, message, metadata))
            return SimpleNamespace(success=True, message_id="$live")

    result = await send_from_another_process(Live())

    assert (result["success"], result["message_id"]) == (True, "$live")
    assert sent == [(asyncio.get_running_loop(), ROOM, "hello", {"thread_id": "$thread"})]
    assert _SecondClient.opened == 0


@pytest.mark.platforms("posix")
@pytest.mark.asyncio
@pytest.mark.parametrize("served, opened", [(True, 0), (False, 1)])
async def test_one_off_client_opens_only_when_no_gateway_serves_the_profile(
        send_from_another_process, served, opened):
    result = await send_from_another_process(None, served=served)

    assert ("error" in result) is served
    assert _SecondClient.opened == opened
