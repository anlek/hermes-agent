"""Current gateway integration contracts for the native dictation clients."""

import asyncio
import base64
import contextlib
import io
import json
import wave
from types import SimpleNamespace
from unittest.mock import AsyncMock

import aiohttp
import pytest

from gateway.config import GatewayConfig, Platform, PlatformConfig, StreamingConfig
from gateway.platforms.api_server import APIServerAdapter
from gateway.run import GatewayRunner
from gateway.run_turn_runner import TurnRunner
from gateway.trusted_matrix_turn import HELIX_SUPPORT_ROOM_ID, ExternalTurnUnavailable
from plugins.platforms.matrix.adapter import MatrixAdapter
from plugins.platforms.matrix.adapter_crypto import _CryptoStateStore
from mautrix.client.state_store.memory import MemoryStateStore

KEY = "dictation-test-ingress-key-32-bytes-long"


def make_gateway(runner=None):
    if runner is None:
        runner = object.__new__(GatewayRunner)
        runner.config = GatewayConfig()
    matrix = MatrixAdapter(PlatformConfig(enabled=True, typing_indicator=False))
    matrix.gateway_runner = runner
    matrix._mark_connected()
    matrix._closing = False
    matrix._encryption = True
    matrix._crypto_db = object()
    matrix._matrix_session_scope = "room"
    matrix._dm_mention_threads = False
    matrix._client = SimpleNamespace(
        crypto=SimpleNamespace(),
        device_id="test-device",
        redact=AsyncMock(),
        state_store=MemoryStateStore(),
        get_state_event=AsyncMock(return_value={"algorithm": "m.megolm.v1.aes-sha2"}),
        send_message_event=AsyncMock(
            side_effect=lambda *args, txn_id=None: (
                "$input"
                if args[2].get("body", "").startswith("Andrew (spoken):")
                else "$answer"
            )
        ),
    )
    matrix._client.crypto.state_store = _CryptoStateStore(
        matrix._client.state_store, set(), matrix._client
    )
    matrix._resolve_room_identity = AsyncMock(
        return_value=SimpleNamespace(
            display_name="Voice Memos", room_topic="", server_name="eightstory.com"
        )
    )
    matrix._is_dm_room = AsyncMock(return_value=False)
    runner.adapters = {Platform.MATRIX: matrix}
    return runner, matrix


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
async def test_native_client_contract_through_registered_http_route(
    monkeypatch, unused_tcp_port, streaming
):
    """Real HTTP registration → ingress → runner → native Matrix text delivery, plus WAV/SSE."""
    monkeypatch.setenv("MATRIX_PLATFORM_TURN_INGRESS_KEY", KEY)
    runner, matrix = make_gateway()
    runner.config.streaming = StreamingConfig(enabled=True)
    questions = []

    def text_sends():
        return [
            call
            for call in matrix._client.send_message_event.await_args_list
            if "body" in call.args[2]
        ]

    async def model_turn(event):
        questions.append(event.text)
        # Exercise the current stream wiring while native Matrix previews are enabled.
        ctx = SimpleNamespace(
            source=event.source,
            streaming_tts_consumer_holder=[None],
            user_config={},
            resolve_display_setting=lambda *_args: True,
            interim_assistant_messages_enabled=True,
            mute_notification_reply=False,
            scheduled_heartbeat=False,
            _run_still_current=lambda: True,
        )
        consumer, delta, interim, want_interim = TurnRunner(
            runner, ctx
        )._setup_stream_consumer("matrix")
        assert consumer is None and want_interim is False
        interim("Do not duplicate this in Matrix")
        if delta:
            delta("Provisional")
        return "Exact final answer"

    matrix.set_message_handler(model_turn)
    api = runner._create_adapter(
        Platform.API_SERVER,
        PlatformConfig(
            enabled=True,
            extra={
                "key": "separate-api-key-for-test",
                "host": "127.0.0.1",
                "port": unused_tcp_port,
            },
        ),
    )
    assert isinstance(api, APIServerAdapter)
    audio = io.BytesIO()
    with wave.open(audio, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(24000)
        wav.writeframes(b"\x00\x00" * 32)
    api._trusted_matrix_turn_ingress._wav_synthesizer = AsyncMock(
        return_value=audio.getvalue()
    )
    assert await api.connect()
    payload = dict(
        request_id="native-client", text="Hello Helix", tts=True, audio_format="wav"
    )
    if streaming:
        payload["stream"] = True
    url = f"http://127.0.0.1:{unused_tcp_port}/v1/platform-turns/matrix"
    try:
        async with aiohttp.ClientSession() as client:
            async with client.post(url, json=payload) as denied:
                assert denied.status == 401
            assert not text_sends()
            async with client.post(
                url, json=payload, headers={"Authorization": f"Bearer {KEY}"}
            ) as response:
                assert response.status == 200
                assert response.headers["Cache-Control"] == "no-store"
                if streaming:
                    frames = await response.text()
                    assert "event: delta" in frames and "event: replace" in frames
                    done = frames.split("event: done\n", 1)[1].split("\n\n", 1)[0]
                    body = json.loads(done.removeprefix("data: "))
                else:
                    body = await response.json()
            assert body["ok"] is True
            assert body["answer"] == "Exact final answer"
            assert body["matrix"] == {
                "input_event_id": "$input",
                "reply_event_id": "$answer",
            }
            assert base64.b64decode(body["audio"]["data_base64"]) == audio.getvalue()
            assert questions == ["Andrew (spoken): Hello Helix"]
            calls = text_sends()
            assert len(calls) == 2
            assert calls[0].args[2]["body"] == questions[0]
            assert calls[1].args[2]["body"] == body["answer"]
            # Same request ID is replayed without repeating Matrix/model side effects.
            async with client.post(
                url, json=payload, headers={"Authorization": f"Bearer {KEY}"}
            ) as replay:
                assert replay.status == 200
                await replay.read()
            assert len(text_sends()) == 2
            async with client.post(
                url.replace("/v1/", "/p/default/v1/"),
                json=payload,
                headers={"Authorization": f"Bearer {KEY}"},
            ) as prefixed:
                assert prefixed.status in (400, 404)
    finally:
        await matrix.cancel_background_tasks()
        await api.disconnect()


@pytest.mark.asyncio
async def test_refused_native_admission_does_not_wait_for_http_timeout():
    runner, matrix = make_gateway()
    # The real adapter refuses admission with no message handler. Make it disappear
    # during the transport await after preflight, as during a disconnect/replacement.
    matrix.set_message_handler(AsyncMock(return_value="never runs"))

    async def send_then_disconnect(*_args, txn_id=None):
        matrix.set_message_handler(None)
        return "$input"

    matrix._client.send_message_event.side_effect = send_then_disconnect
    from gateway.platforms.base import MessageEvent
    from gateway.session import SessionSource

    event = MessageEvent(
        text="hello",
        source=SessionSource(
            platform=Platform.MATRIX, chat_id=HELIX_SUPPORT_ROOM_ID, chat_type="group"
        ),
    )
    with pytest.raises(ExternalTurnUnavailable, match="did not accept"):
        await asyncio.wait_for(
            runner.process_external_turn("refused-admission", event), timeout=2
        )
    assert runner._external_turn_futures == {}
    assert not matrix._session_tasks


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", [TimeoutError("offline"), ValueError("invalid state")]
)
async def test_cold_encryption_cache_fails_closed_for_readiness_and_media(failure):
    _, matrix = make_gateway()
    matrix._client.get_state_event.side_effect = failure
    matrix._client.upload_media = AsyncMock()
    ready, _ = await matrix.trusted_turn_readiness(HELIX_SUPPORT_ROOM_ID)
    assert ready is False
    result = await matrix._upload_and_send(
        HELIX_SUPPORT_ROOM_ID, b"private", "private.txt", "text/plain", "m.file"
    )
    assert result.success is False
    matrix._client.upload_media.assert_not_awaited()
    matrix._client.send_message_event.assert_not_awaited()


@pytest.mark.asyncio
async def test_trusted_answer_cannot_succeed_with_truncated_formatting_fallback():
    _, matrix = make_gateway()
    from gateway.platforms.base import SendResult

    matrix.send = AsyncMock(
        side_effect=[
            SendResult(success=False, error="invalid format"),
            SendResult(success=True, message_id="$truncated"),
        ]
    )
    result = await matrix._send_with_retry(
        HELIX_SUPPORT_ROOM_ID,
        "answer " * 1000,
        metadata={"_external_turn_cancel_check": lambda: False},
    )
    assert result.success is False
    matrix.send.assert_awaited_once()


@pytest.mark.asyncio
async def test_native_debounce_preserves_trusted_prompt_and_drains_separately():
    _, matrix = make_gateway()
    from gateway.platforms.base import MessageEvent
    from gateway.session import SessionSource, build_session_key

    source = SessionSource(
        platform=Platform.MATRIX,
        chat_id=HELIX_SUPPORT_ROOM_ID,
        chat_type="group",
        user_id="@andrew:eightstory.com",
    )
    trusted = MessageEvent(
        text="Andrew (spoken): original",
        source=source,
        internal=True,
        metadata={"external_turn_request_id": "queued"},
    )
    native = MessageEvent(text="unrelated native text", source=source)
    key = build_session_key(source)
    matrix._pending_messages[key] = trusted
    try:
        await matrix._queue_text_debounce(key, native)
        assert await matrix._flush_text_debounce_now(key) is False
        assert trusted.text == "Andrew (spoken): original"
        assert matrix._pending_messages.pop(key) is trusted
        assert await matrix._flush_text_debounce_now(key) is True
        assert matrix._pending_messages[key] is native
        assert native.text == "unrelated native text"
    finally:
        matrix._discard_text_debounce(key)
        matrix._pending_messages.clear()


@pytest.mark.asyncio
@pytest.mark.parametrize("guard", ["paused", "proxy"])
async def test_unavailable_execution_blocks_new_and_queued_spoken_work(
    monkeypatch, tmp_path, guard
):
    runner, matrix = make_gateway()
    from gateway.platforms.base import MessageEvent
    from gateway.session import SessionSource
    from agent import estop

    sentinel = tmp_path / "ESTOP"
    monkeypatch.setattr(estop, "_candidate_sentinel_paths", lambda: [sentinel])
    if guard == "paused":
        sentinel.touch()
        code = "gateway_paused"
    else:
        runner._get_proxy_url = lambda: "http://proxy.invalid"
        code = "proxy_not_supported"
    matrix.set_message_handler(AsyncMock(return_value="must not run"))
    source = SessionSource(
        platform=Platform.MATRIX, chat_id=HELIX_SUPPORT_ROOM_ID, chat_type="group"
    )
    with pytest.raises(ExternalTurnUnavailable) as rejected:
        await runner.process_external_turn(
            "new", MessageEvent(text="hello", source=source)
        )
    assert rejected.value.code == code
    matrix._client.send_message_event.assert_not_awaited()
    # Simulate a turn admitted before the pause/proxy change but still queued.
    completion = asyncio.get_running_loop().create_future()
    runner._external_turn_futures = {"queued": completion}
    event = MessageEvent(
        text="Andrew (spoken): hello",
        source=source,
        internal=True,
        metadata={"external_turn_request_id": "queued"},
    )
    try:
        await matrix.handle_message(event)
        with pytest.raises(ExternalTurnUnavailable) as queued:
            await asyncio.wait_for(completion, timeout=2)
        assert queued.value.code == code
        matrix._message_handler.assert_not_awaited()
        assert not [
            call
            for call in matrix._client.send_message_event.await_args_list
            if "body" in call.args[2]
        ]
    finally:
        await matrix.cancel_background_tasks()


@pytest.mark.asyncio
async def test_cancelled_trusted_image_posts_no_caption_or_download_warning(monkeypatch):
    """A trusted turn cancelled while its image downloads must not post the caption or warning."""
    from utils import url_safety

    monkeypatch.setattr(url_safety, "is_safe_url", lambda url: True)
    _, matrix = make_gateway()
    cancelled = False

    async def cancel_then_fail(_url):
        nonlocal cancelled
        cancelled = True
        raise OSError("download failed")

    matrix._download_external_media_with_cap = cancel_then_fail
    matrix.warning_notifications_enabled = lambda *a, **kw: True
    result = await matrix.send_image(
        HELIX_SUPPORT_ROOM_ID,
        "https://example.org/image.png",
        caption="probe caption",
        metadata={"_external_turn_cancel_check": lambda: cancelled},
    )
    assert result.success is False
    matrix._client.send_message_event.assert_not_awaited()


@pytest.mark.asyncio
async def test_busy_shared_runtime_trusted_turn_completes_its_http_caller():
    """A trusted turn arriving while the first answer's Matrix send is in flight still resolves."""
    from gateway.platforms.base import MessageEvent
    from gateway.session import SessionSource

    runner, matrix = make_gateway()
    runner.session_authority = SimpleNamespace()  # upstream's shared runtime owns busy input
    final_entered, release = asyncio.Event(), asyncio.Event()
    answers = []

    async def send(room, kind, content, txn_id=None):
        text = content.get("body", "")
        if text == "first answer":
            final_entered.set()
            await release.wait()
        if text:
            answers.append(text)
        return "$" + str(len(answers))

    matrix._client.send_message_event.side_effect = send

    async def model(event):
        return event.text.split(": ")[1] + " answer"

    runner._handle_message = model
    runner._admit_primary_source = lambda source, default_home: default_home
    matrix.set_message_handler(runner._primary_message_handler())
    matrix.set_busy_session_handler(runner._primary_busy_session_handler())

    def event(text):
        return MessageEvent(
            text=text,
            source=SessionSource(
                platform=Platform.MATRIX, chat_type="group", chat_id=HELIX_SUPPORT_ROOM_ID
            ),
        )

    first = asyncio.create_task(runner.process_external_turn("one", event("first")))
    try:
        await asyncio.wait_for(final_entered.wait(), 3)
        second = asyncio.create_task(runner.process_external_turn("two", event("second")))
        await asyncio.sleep(0.05)
        release.set()
        result = await asyncio.wait_for(second, 3)
        assert result.answer == "second answer"
        assert (await first).answer == "first answer"
    finally:
        release.set()
        await asyncio.gather(first, return_exceptions=True)
        await matrix.cancel_background_tasks()


async def shared_runtime_gateway(monkeypatch, mode="queue"):
    """Real runner, Matrix adapter and SQLite session authority, wired as production installs them."""
    from gateway.session_authority import initialize_session_authority
    from gateway.session_results import execution_result
    from gateway.trusted_matrix_turn import ANDREW_MATRIX_USER_ID

    monkeypatch.setenv("MATRIX_ALLOWED_USERS", ANDREW_MATRIX_USER_ID)
    runner, matrix = make_gateway(GatewayRunner(GatewayConfig()))
    await initialize_session_authority(runner, profile_id="default", instance_id="owner")
    runner._wire_adapter_handlers(matrix, busy_text_mode=mode)
    executed, gates = [], {}

    async def turn(event, source, quick_key, run_generation):
        executed.append(event.text)
        if event.text in gates:
            gates[event.text][0].set()
            await gates[event.text][1].wait()
        if (captured := execution_result.get()) is not None:
            captured["result"] = {"final_response": "answer", "messages": []}
        return "answer to " + event.text

    monkeypatch.setattr(runner, "_handle_message_with_agent", turn)

    def hold(text):
        gates[text] = (asyncio.Event(), asyncio.Event())
        return gates[text]

    return runner, matrix, executed, hold


def typed(matrix, text, n, room=HELIX_SUPPORT_ROOM_ID):
    from gateway.platforms.base import MessageEvent
    from gateway.trusted_matrix_turn import ANDREW_MATRIX_USER_ID

    source = matrix.build_source(chat_id=room, chat_type="group",
                                 user_id=ANDREW_MATRIX_USER_ID, user_name="Andrew")
    return MessageEvent(text=text, source=source, message_id=f"$typed{n}")


def spoken(text):
    from gateway.platforms.base import MessageEvent
    from gateway.session import SessionSource

    return MessageEvent(text=text, source=SessionSource(
        platform=Platform.MATRIX, chat_type="group", chat_id=HELIX_SUPPORT_ROOM_ID))


@pytest.mark.asyncio
async def test_spoken_turn_behind_a_runtime_drained_turn_completes_its_caller(monkeypatch):
    """A typed turn drained from the shared runtime's FIFO runs outside the adapter's session
    slot; a spoken request arriving meanwhile must answer its HTTP caller after Matrix delivery."""
    runner, matrix, executed, hold = await shared_runtime_gateway(monkeypatch)
    first_started, first_finish = hold("first")
    queued_started, queued_finish = hold("queued")
    try:
        await matrix.handle_message(typed(matrix, "first", 1))
        await asyncio.wait_for(first_started.wait(), 10)
        await asyncio.wait_for(matrix.handle_message(typed(matrix, "queued", 2)), 10)
        first_finish.set()
        await asyncio.wait_for(queued_started.wait(), 10)  # drained by the runtime, not the slot
        call = asyncio.create_task(runner.process_external_turn("spoken", spoken("question")))
        await asyncio.sleep(0.5)
        assert not call.done(), call.exception() if call.done() else None
        queued_finish.set()
        result = await asyncio.wait_for(call, 10)
        assert result.answer == "answer to Andrew (spoken): question"
        assert executed == ["first", "queued", "Andrew (spoken): question"]
    finally:
        first_finish.set()
        queued_finish.set()
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
async def test_spoken_request_never_overtakes_earlier_typed_text(monkeypatch):
    """Queue mode, default debounce: typed text held in the busy burst, then a spoken request,
    both while the first answer's Matrix send is in flight. They run in arrival order."""
    runner, matrix, executed, _ = await shared_runtime_gateway(monkeypatch)
    sending, release = asyncio.Event(), asyncio.Event()
    original = matrix._client.send_message_event.side_effect

    async def send(*args, txn_id=None):
        if args[2].get("body") == "answer to Andrew (spoken): first":
            sending.set()
            await release.wait()
        return original(*args)

    matrix._client.send_message_event.side_effect = send
    first = asyncio.create_task(runner.process_external_turn("first", spoken("first")))
    tasks = [first]
    try:
        await asyncio.wait_for(sending.wait(), 10)
        tasks.append(asyncio.create_task(matrix.handle_message(typed(matrix, "typed", 1))))
        await asyncio.sleep(0.05)  # inside the 350 ms burst window
        second = asyncio.create_task(runner.process_external_turn("second", spoken("second")))
        tasks.append(second)
        await asyncio.sleep(0.05)
        release.set()
        assert (await asyncio.wait_for(second, 10)).answer == "answer to Andrew (spoken): second"
        assert (await asyncio.wait_for(first, 10)).answer == "answer to Andrew (spoken): first"
        assert executed == ["Andrew (spoken): first", "typed", "Andrew (spoken): second"]
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
async def test_overlapping_spoken_requests_run_in_arrival_order(monkeypatch):
    """The first request is paused while its trusted source is built (after its input is posted);
    a second request arriving then must still run, and be posted, after it."""
    runner, matrix, executed, _ = await shared_runtime_gateway(monkeypatch)
    building, release = asyncio.Event(), asyncio.Event()
    original = matrix.build_trusted_turn_source

    async def slow_first(**kwargs):
        if not building.is_set():
            building.set()
            await release.wait()
        return await original(**kwargs)

    monkeypatch.setattr(matrix, "build_trusted_turn_source", slow_first)
    first = asyncio.create_task(runner.process_external_turn("first", spoken("first")))
    tasks = [first]
    try:
        await asyncio.wait_for(building.wait(), 10)
        second = asyncio.create_task(runner.process_external_turn("second", spoken("second")))
        tasks.append(second)
        await asyncio.sleep(0.3)
        assert not second.done()
        release.set()
        assert (await asyncio.wait_for(first, 10)).answer == "answer to Andrew (spoken): first"
        assert (await asyncio.wait_for(second, 10)).answer == "answer to Andrew (spoken): second"
        assert executed == ["Andrew (spoken): first", "Andrew (spoken): second"]
        posted = [call.args[2].get("body") for call in matrix._client.send_message_event.call_args_list]
        spoken_inputs = [body for body in posted if body and body.startswith("Andrew (spoken):")]
        assert spoken_inputs == ["Andrew (spoken): first", "Andrew (spoken): second"]
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


async def until(condition, timeout=5.0):
    async def poll():
        while not condition():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(poll(), timeout)


def reactions_on(matrix, event_id):
    return [call.args[2]["m.relates_to"]["key"]
            for call in matrix._client.send_message_event.await_args_list
            if call.args[2].get("m.relates_to", {}).get("event_id") == event_id]


async def spoken_behind_typed(runner, matrix, hold, scenario):
    """Start a spoken request while a typed turn holds the model; returns (HTTP call, release).

    ``drained``: the typed turn was drained from the shared runtime's FIFO, outside the adapter's
    session slot, before the spoken request arrived. ``late``: typed text sent just after the spoken
    turn entered the adapter starts first, so the runner hands the spoken turn back to the adapter's
    slot and the adapter retries it with backoff."""
    if scenario == "drained":
        first_started, first_finish = hold("first")
        queued_started, release = hold("queued")
        await matrix.handle_message(typed(matrix, "first", 1))
        await asyncio.wait_for(first_started.wait(), 10)
        await asyncio.wait_for(matrix.handle_message(typed(matrix, "queued", 2)), 10)
        first_finish.set()
        await asyncio.wait_for(queued_started.wait(), 10)
        return asyncio.create_task(runner.process_external_turn("spoken", spoken("question"))), release
    later_started, release = hold("later")
    original = matrix._client.send_message_event.side_effect
    reacting, go = asyncio.Event(), asyncio.Event()

    async def send(*args, txn_id=None):
        if args[2].get("m.relates_to", {}).get("event_id") == "$input" and not go.is_set():
            reacting.set()
            await go.wait()
        return original(*args)

    matrix._client.send_message_event.side_effect = send
    call = asyncio.create_task(runner.process_external_turn("spoken", spoken("question")))
    await asyncio.wait_for(reacting.wait(), 10)
    await asyncio.wait_for(matrix.handle_message(typed(matrix, "later", 1)), 10)
    await asyncio.wait_for(later_started.wait(), 10)
    go.set()
    return call, release


def pause_native_admission(monkeypatch, runner, text):
    """Hold the typed input *text* inside native admission, before its SQLite commit."""
    authority = runner.session_authority
    admit, admitting, go = authority._admit_native, asyncio.Event(), asyncio.Event()

    async def paused(event, fence=None, after_prepare=None):
        if event.text == text:
            admitting.set()
            await go.wait()
        return await admit(event, fence, after_prepare)

    monkeypatch.setattr(authority, "_admit_native", paused)
    return admitting, go


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["drained", "late"])
async def test_spoken_request_timeout_never_interrupts_a_typed_turn(monkeypatch, scenario):
    """The HTTP timeout of a spoken request waiting behind a typed turn must not interrupt the
    typed turn: only the model turn running that request ID may be interrupted."""
    from agent import interrupt_compat

    runner, matrix, executed, hold = await shared_runtime_gateway(monkeypatch)
    interrupts = []
    monkeypatch.setattr(interrupt_compat, "request_hard_interrupt",
                        lambda agent, *args, **kwargs: interrupts.append(agent))
    requeue, requeuing, unblock = runner._hm_handle_running_session_message, asyncio.Event(), asyncio.Event()

    async def held_requeue(event, source, key):
        if event.internal:  # the spoken turn is the adapter's active event while this runs
            requeuing.set()
            await unblock.wait()
        return await requeue(event, source, key)

    monkeypatch.setattr(runner, "_hm_handle_running_session_message", held_requeue)
    call, release = None, asyncio.Event()
    try:
        call, release = await spoken_behind_typed(runner, matrix, hold, scenario)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(requeuing.wait(), 1.0)
        call.cancel()  # what the HTTP route's timeout does
        with pytest.raises(asyncio.CancelledError):
            await call
        assert interrupts == []
        unblock.set()
        release.set()
        await asyncio.sleep(0.5)
        assert "Andrew (spoken): question" not in executed
    finally:
        unblock.set()
        release.set()
        if call is not None:
            await asyncio.gather(call, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
async def test_spoken_request_waits_for_typed_text_still_in_native_admission(monkeypatch):
    """Interrupt mode: typed text that arrived first but is still inside native admission (not yet
    committed to SQLite) runs before a later spoken request."""
    runner, matrix, executed, hold = await shared_runtime_gateway(monkeypatch, mode="interrupt")
    first_started, first_finish = hold("Andrew (spoken): first")
    admitting, admit_go = pause_native_admission(monkeypatch, runner, "typed")
    first = asyncio.create_task(runner.process_external_turn("first", spoken("first")))
    tasks = [first]
    try:
        await asyncio.wait_for(first_started.wait(), 10)
        tasks.append(asyncio.create_task(matrix.handle_message(typed(matrix, "typed", 1))))
        await asyncio.wait_for(admitting.wait(), 10)
        second = asyncio.create_task(runner.process_external_turn("second", spoken("second")))
        tasks.append(second)
        await asyncio.sleep(0.2)
        first_finish.set()
        assert (await asyncio.wait_for(first, 10)).answer == "answer to Andrew (spoken): first"
        await asyncio.sleep(1.0)
        admit_go.set()
        assert (await asyncio.wait_for(second, 10)).answer == "answer to Andrew (spoken): second"
        assert executed == ["Andrew (spoken): first", "typed", "Andrew (spoken): second"]
    finally:
        first_finish.set()
        admit_go.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
async def test_slow_admission_in_another_room_never_delays_a_spoken_request(monkeypatch):
    """Typed input of another Matrix room stuck before its commit must not hold up Talk to Helix."""
    other = "!other-room:eightstory.com"
    runner, matrix, executed, hold = await shared_runtime_gateway(monkeypatch, mode="interrupt")
    first_started, first_finish = hold("Andrew (spoken): first")
    admitting, admit_go = pause_native_admission(monkeypatch, runner, "other one")
    first = asyncio.create_task(runner.process_external_turn("first", spoken("first")))
    tasks = [first]
    try:
        await asyncio.wait_for(first_started.wait(), 10)
        tasks.append(asyncio.create_task(matrix.handle_message(typed(matrix, "other one", 1, other))))
        await asyncio.wait_for(admitting.wait(), 10)
        # Accepted behind "other one" (its FIFO position is fixed) but not committed yet.
        await asyncio.wait_for(matrix.handle_message(typed(matrix, "other two", 2, other)), 10)
        second = asyncio.create_task(runner.process_external_turn("second", spoken("second")))
        tasks.append(second)
        await asyncio.sleep(0.1)
        first_finish.set()
        assert (await asyncio.wait_for(second, 5)).answer == "answer to Andrew (spoken): second"
        assert "other one" not in executed
    finally:
        first_finish.set()
        admit_go.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["drained", "late"])
async def test_adapter_teardown_settles_a_waiting_spoken_request(monkeypatch, scenario):
    """Adapter teardown while a spoken request waits (retry backoff included) answers its HTTP
    caller with a terminal error at once instead of at the request timeout."""
    runner, matrix, executed, hold = await shared_runtime_gateway(monkeypatch)
    call, release = None, asyncio.Event()
    try:
        call, release = await spoken_behind_typed(runner, matrix, hold, scenario)
        await asyncio.sleep(1.5)
        await runner._bounded_adapter_teardown(matrix, Platform.MATRIX)
        with pytest.raises(ExternalTurnUnavailable) as discarded:
            await asyncio.wait_for(call, 3)
        assert discarded.value.code in {"matrix_disconnected", "turn_cancelled"}
        assert "Andrew (spoken): question" not in executed
    finally:
        release.set()
        if call is not None:
            await asyncio.gather(call, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["drained", "late"])
async def test_spoken_request_waiting_behind_typed_turn_reacts_once(monkeypatch, scenario):
    """A spoken request waiting behind a typed turn gets one 👀 and one ✅ on Matrix."""
    runner, matrix, _, hold = await shared_runtime_gateway(monkeypatch)
    call, release = None, asyncio.Event()
    try:
        call, release = await spoken_behind_typed(runner, matrix, hold, scenario)
        await asyncio.sleep(2.5)
        release.set()
        assert (await asyncio.wait_for(call, 10)).answer == "answer to Andrew (spoken): question"
        await until(lambda: "\u2705" in reactions_on(matrix, "$input"))
        await asyncio.sleep(0.2)
        assert reactions_on(matrix, "$input") == ["\U0001f440", "\u2705"]
    finally:
        release.set()
        if call is not None:
            await asyncio.gather(call, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
async def test_spoken_request_timed_out_in_compression_hold_never_runs(monkeypatch):
    """A spoken request whose HTTP timeout fires while its turn is held behind a context compression
    (a real SQLite compression lock), before any agent exists, never runs once the lock is released."""
    runner, matrix, executed, _ = await shared_runtime_gateway(monkeypatch)
    call = None
    try:
        assert (await asyncio.wait_for(runner.process_external_turn("first", spoken("first")), 10)).answer
        key = runner._session_key_for_source(typed(matrix, "-", 0).source)
        session_id = runner.session_store.peek_session_id(key)
        coordination = runner.persistence.coordination
        assert coordination.try_acquire_compression_lock(session_id=session_id, holder="test-compressor")

        def held():
            state = runner._peek_session_state(key)
            event = state.turn.event if state is not None else None
            return event is not None and event.metadata.get("external_turn_request_id") == "second"

        call = asyncio.create_task(runner.process_external_turn("second", spoken("second")))
        await until(held, 10)
        await asyncio.sleep(0.5)
        assert executed == ["Andrew (spoken): first"]  # held, not running
        call.cancel()  # what the HTTP route's timeout does
        with pytest.raises(asyncio.CancelledError):
            await call
        coordination.release_compression_lock(session_id=session_id, holder="test-compressor")
        await until(lambda: not runner._is_session_running(key), 10)
        await asyncio.sleep(0.3)
        assert executed == ["Andrew (spoken): first"]
    finally:
        if call is not None:
            await asyncio.gather(call, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["/stop", "/new"])
@pytest.mark.parametrize("scenario", ["drained", "late"])
async def test_stop_or_new_ends_spoken_requests_submitted_before_it(monkeypatch, command, scenario):
    """A spoken request waiting behind a typed turn (its question already in Matrix) never runs after
    a /stop or /new: its HTTP caller gets a terminal ``turn_stopped`` error at once."""
    runner, matrix, executed, hold = await shared_runtime_gateway(monkeypatch)
    call, release = None, asyncio.Event()
    try:
        call, release = await spoken_behind_typed(runner, matrix, hold, scenario)
        await asyncio.sleep(0.5)
        assert not call.done()
        await asyncio.wait_for(matrix.handle_message(typed(matrix, command, 9)), 10)
        with pytest.raises(ExternalTurnUnavailable) as stopped:
            await asyncio.wait_for(call, 3)
        assert stopped.value.code == "turn_stopped"
        release.set()
        await asyncio.sleep(1.0)
        assert "Andrew (spoken): question" not in executed
    finally:
        release.set()
        if call is not None:
            await asyncio.gather(call, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


def pause_first_preflight(monkeypatch, matrix):
    """Hold the first spoken request in its preflight room lookup (before it knows its conversation)."""
    entered, release = asyncio.Event(), asyncio.Event()
    original = matrix.build_trusted_turn_preflight_source

    async def paused(**kwargs):
        if not entered.is_set():
            entered.set()
            await release.wait()
        return await original(**kwargs)

    monkeypatch.setattr(matrix, "build_trusted_turn_preflight_source", paused)
    return entered, release


@pytest.mark.asyncio
@pytest.mark.parametrize("command", ["/stop", "/new"])
async def test_stop_or_new_ends_a_spoken_request_still_in_preflight(monkeypatch, command):
    """Busy conversation: a /stop or /new that lands while a spoken request is still resolving its
    room ends it."""
    runner, matrix, executed, hold = await shared_runtime_gateway(monkeypatch)
    typed_started, typed_finish = hold("first")
    entered, release = pause_first_preflight(monkeypatch, matrix)
    call = None
    try:
        await matrix.handle_message(typed(matrix, "first", 1))
        await asyncio.wait_for(typed_started.wait(), 10)
        call = asyncio.create_task(runner.process_external_turn("spoken", spoken("question")))
        await asyncio.wait_for(entered.wait(), 10)
        await asyncio.wait_for(matrix.handle_message(typed(matrix, command, 9)), 10)
        await until(lambda: runner.__dict__.get("_external_turn_stop_seq", 0) > 0, 10)  # command ran
        release.set()
        with pytest.raises(ExternalTurnUnavailable) as stopped:
            await asyncio.wait_for(call, 10)
        assert stopped.value.code == "turn_stopped"
        typed_finish.set()
        await asyncio.sleep(0.5)
        assert "Andrew (spoken): question" not in executed
    finally:
        release.set()
        typed_finish.set()
        if call is not None:
            await asyncio.gather(call, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
async def test_spoken_requests_keep_arrival_order_through_preflight(monkeypatch):
    """The first request paused in its preflight room lookup still runs before a later one."""
    runner, matrix, executed, _ = await shared_runtime_gateway(monkeypatch)
    entered, release = pause_first_preflight(monkeypatch, matrix)
    first = asyncio.create_task(runner.process_external_turn("first", spoken("first")))
    tasks = [first]
    try:
        await asyncio.wait_for(entered.wait(), 10)
        second = asyncio.create_task(runner.process_external_turn("second", spoken("second")))
        tasks.append(second)
        await asyncio.sleep(0.3)
        assert not second.done()
        release.set()
        assert (await asyncio.wait_for(first, 10)).answer == "answer to Andrew (spoken): first"
        assert (await asyncio.wait_for(second, 10)).answer == "answer to Andrew (spoken): second"
        assert executed == ["Andrew (spoken): first", "Andrew (spoken): second"]
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)


@pytest.mark.asyncio
async def test_spoken_request_runs_after_typed_text_in_the_matrix_text_batch(monkeypatch):
    """Typed text Matrix still holds in its text batch window arrived first and runs first."""
    runner, matrix, executed, _ = await shared_runtime_gateway(monkeypatch)
    assert matrix._text_batch_delay_seconds > 0
    call = None
    try:
        matrix._enqueue_text_event(typed(matrix, "typed first", 1))  # what _handle_text_message does
        call = asyncio.create_task(runner.process_external_turn("spoken", spoken("use that")))
        assert (await asyncio.wait_for(call, 10)).answer == "answer to Andrew (spoken): use that"
        await until(lambda: len(executed) == 2, 10)
        assert executed == ["typed first", "Andrew (spoken): use that"]
    finally:
        if call is not None:
            await asyncio.gather(call, return_exceptions=True)
        await matrix.cancel_background_tasks()
        await asyncio.to_thread(runner.session_store.close_all_db_handles)
