"""Trusted HTTP turns through the live Matrix adapter and native session lifecycle."""

from __future__ import annotations
import asyncio
from typing import Any, Optional, Callable, Awaitable, cast
from gateway.config import Platform
from gateway.platforms.base import MessageEvent
from gateway.session import SessionSource, build_session_key
from gateway.trusted_matrix_turn import (
    ANDREW_MATRIX_USER_ID,
    HELIX_SUPPORT_ROOM_ID,
    ExternalTurnResult,
    ExternalTurnUnavailable,
    ensure_external_turn_available,
)


def _session_key(adapter: Any, event: MessageEvent) -> str:
    extra = getattr(getattr(adapter, "config", None), "extra", None) or {}
    return build_session_key(
        event.source,
        group_sessions_per_user=extra.get("group_sessions_per_user", True),
        thread_sessions_per_user=extra.get("thread_sessions_per_user", False),
    )


class GatewayExternalTurnMixin:
    async def process_external_turn(
        self,
        request_id: str,
        event: MessageEvent,
        on_delta: Optional[Callable[[str], None]] = None,
    ) -> ExternalTurnResult:
        """Post and await one trusted turn through the live Matrix adapter."""
        ensure_external_turn_available(self)
        source = event.source
        allowed_room_id = getattr(
            getattr(self, "config", None),
            "matrix_platform_turn_allowed_room_id",
            HELIX_SUPPORT_ROOM_ID,
        )
        if (
            allowed_room_id is None
            or source is None
            or source.platform != Platform.MATRIX
            or source.chat_id != allowed_room_id
        ):
            raise ExternalTurnUnavailable(
                "room_not_allowed",
                "Target room is not allowed.",
            )

        # Spoken requests keep arrival order per room: the lock is taken before any await, as the
        # readiness check, preflight lookup and input post below can each reorder two requests.
        room_order = self.__dict__.setdefault("_external_turn_order", {}).setdefault(source.chat_id, asyncio.Lock())
        arrival = self.__dict__.get("_external_turn_stop_seq", 0)  # /stop and /new from here on end it
        await room_order.acquire()
        held = [True]

        def release_order() -> None:
            if held[0]:
                held[0] = False
                room_order.release()

        try:
            adapter = self.adapters.get(Platform.MATRIX)
            if adapter is None:
                raise ExternalTurnUnavailable("matrix_disconnected")
            readiness = getattr(adapter, "trusted_turn_readiness", None)
            if not callable(readiness):
                raise ExternalTurnUnavailable("matrix_unavailable")
            ready, reason = await cast(
                Callable[[str], Awaitable[tuple[bool, Optional[str]]]],
                readiness,
            )(source.chat_id)
            if not ready:
                raise ExternalTurnUnavailable(reason or "matrix_unavailable")
            if not callable(getattr(adapter, "_message_handler", None)):
                raise ExternalTurnUnavailable("gateway_unavailable")
            build_source = getattr(adapter, "build_source", None)
            if not callable(build_source):
                raise ExternalTurnUnavailable("matrix_unavailable")
            raw_preflight_builder = getattr(
                adapter,
                "build_trusted_turn_preflight_source",
                None,
            )
            if callable(raw_preflight_builder):
                preflight_builder = cast(
                    Callable[..., Awaitable[SessionSource]],
                    raw_preflight_builder,
                )
                preflight_source = await preflight_builder(
                    room_id=source.chat_id,
                    sender=ANDREW_MATRIX_USER_ID,
                    user_name="Andrew",
                )
            else:
                preflight_source = cast(
                    SessionSource,
                    build_source(
                        chat_id=source.chat_id,
                        chat_name=source.chat_name,
                        chat_type="group",
                        user_id=ANDREW_MATRIX_USER_ID,
                        user_name="Andrew",
                        chat_topic=source.chat_topic,
                        guild_id=source.guild_id,
                        parent_chat_id=source.parent_chat_id,
                    ),
                )
            if getattr(
                preflight_source, "profile_route_rejected", False
            ) or preflight_source.profile not in (None, "default"):
                raise ExternalTurnUnavailable("profile_scope_mismatch")
            raw_build_trusted_source = getattr(
                adapter,
                "build_trusted_turn_source",
                None,
            )
            if not callable(raw_build_trusted_source):
                raise ExternalTurnUnavailable("matrix_unavailable")
            build_trusted_source = cast(
                Callable[..., Awaitable[SessionSource]],
                raw_build_trusted_source,
            )

            futures = self.__dict__.setdefault("_external_turn_futures", {})
            if request_id in futures:
                raise ExternalTurnUnavailable(
                    "request_in_progress",
                    "A turn with this request_id is already running.",
                )
            future = asyncio.get_running_loop().create_future()
            futures[request_id] = future
            spoken_events = self.__dict__.setdefault("_external_turn_events", {})
            spoken_events[request_id] = event

            def stopped() -> None:  # a /stop or /new in this conversation since it arrived ends it
                if future.done():
                    raise cast(BaseException, future.exception())
                route = event.metadata.get("external_turn_route")
                if route is not None and self.__dict__.get("_external_turn_stops", {}).get(route, -1) >= arrival:
                    raise ExternalTurnUnavailable("turn_stopped", "Stopped by /stop or /new in this conversation.")

            spoken_text = f"Andrew (spoken): {event.text.strip()}"
            event.text = spoken_text
            event.internal = True
            event.metadata["external_turn_request_id"] = request_id
            event.metadata["external_turn_force_non_streaming"] = True
            # Its conversation for /stop and /new until the posted input's own source is built below.
            event.metadata["external_turn_route"] = self._session_key_for_source(preflight_source)
            try:
                stopped()
                ensure_external_turn_available(self)
                input_result = await adapter.send(source.chat_id, spoken_text)
                if not input_result.success or not input_result.message_id:
                    raise ExternalTurnUnavailable(
                        "matrix_input_delivery_failed",
                        "Matrix input delivery failed.",
                    )
                source = cast(
                    SessionSource,
                    await build_trusted_source(
                        room_id=source.chat_id,
                        sender=ANDREW_MATRIX_USER_ID,
                        event_id=input_result.message_id,
                        user_name="Andrew",
                    ),
                )
                if getattr(
                    source, "profile_route_rejected", False
                ) or source.profile not in (None, "default"):
                    raise ExternalTurnUnavailable("profile_scope_mismatch")
                source.profile = "default"
                source.user_id = ANDREW_MATRIX_USER_ID
                source.user_name = "Andrew"
                source._external_turn_force_non_streaming = True
                if on_delta is not None:
                    # SessionSource serializes through an explicit allowlist, so this
                    # process-local callback cannot be forged or persisted.
                    source._external_turn_stream_delta_callback = on_delta
                event.source = source
                event.message_id = input_result.message_id
                source.message_id = input_result.message_id
                session_key = _session_key(adapter, event)
                event.metadata["external_turn_route"] = self._session_key_for_source(source)
                await self._wait_for_earlier_input(adapter, event, session_key)
                stopped()
                await adapter.handle_message(event)
                release_order()
                if not getattr(event, "_gateway_accepted", False):
                    raise ExternalTurnUnavailable(
                        "gateway_rejected", "Gateway did not accept the Matrix turn."
                    )
                return await asyncio.shield(future)
            except asyncio.CancelledError:
                if (event.metadata or {}).get("external_turn_delivery_started") and not (
                    event.metadata or {}
                ).get("external_turn_delivery_finished"):
                    try:
                        return await asyncio.wait_for(
                            asyncio.shield(future),
                            timeout=5.0,
                        )
                    except TimeoutError:
                        pass
                await self._cancel_external_turn_work(event)
                raise
            finally:
                if not future.done():
                    future.cancel()
                if futures.get(request_id) is future:
                    futures.pop(request_id, None)
                if spoken_events.get(request_id) is event:
                    spoken_events.pop(request_id, None)
        finally:
            release_order()

    async def _stop_spoken_requests(self, session_key: str) -> None:
        """/stop and /new: spoken requests that arrived before the command in this conversation never
        run. Their HTTP callers get ``turn_stopped`` at once; one whose answer is already being sent
        to Matrix finishes."""
        seq = self.__dict__.get("_external_turn_stop_seq", 0)
        self.__dict__.setdefault("_external_turn_stops", {})[session_key] = seq  # requests still in preflight
        self.__dict__["_external_turn_stop_seq"] = seq + 1
        futures = self.__dict__.get("_external_turn_futures") or {}
        for request_id, event in list((self.__dict__.get("_external_turn_events") or {}).items()):
            metadata = event.metadata or {}
            if metadata.get("external_turn_route") != session_key or metadata.get("external_turn_delivery_started"):
                continue
            future = futures.get(request_id)
            if future is not None and not future.done():
                future.set_exception(ExternalTurnUnavailable(
                    "turn_stopped", "Stopped by /stop or /new in this conversation."))
            await self._cancel_external_turn_work(event, interrupt=False)  # the command stops a running turn

    async def _cancel_external_turn_work(self, event: MessageEvent, *, interrupt: bool = True) -> None:
        """Remove or interrupt only the timed-out trusted turn."""
        adapter = cast(Any, self._delivery_adapter_for(event.source))
        event.metadata["external_turn_cancelled"] = True
        if adapter is None:
            return
        session_key = _session_key(adapter, event)

        def matches(candidate: Optional[MessageEvent]) -> bool:
            return bool(
                candidate is event
                or (
                    candidate is not None
                    and (candidate.metadata or {}).get("external_turn_request_id")
                    == (event.metadata or {}).get("external_turn_request_id")
                )
            )

        pending = adapter._pending_messages.get(session_key)
        if matches(pending):
            adapter._pending_messages.pop(session_key, None)
            promoted = self._promote_queued_event(session_key, adapter, None)
            if promoted is not None:
                adapter._pending_messages[session_key] = promoted

        state = self._peek_session_state(session_key)
        if state is not None:
            state.conversation.queued_events[:] = [
                candidate
                for candidate in state.conversation.queued_events
                if not matches(candidate)
            ]

        # Only the model turn running this request: the adapter's active event can be a spoken turn
        # about to be handed back to its queue while a typed turn holds the model.
        active_state = self._peek_session_state(session_key)
        turn = active_state.turn if active_state is not None else None
        if interrupt and turn is not None and turn.agent is not None and matches(turn.running_event()):
            from agent.interrupt_compat import request_hard_interrupt
            from gateway.run import _INTERRUPT_REASON_TIMEOUT

            request_hard_interrupt(
                turn.agent, _INTERRUPT_REASON_TIMEOUT,
                tool_reason="trusted matrix turn timeout",
            )

    async def _wait_for_earlier_input(self, adapter: Any, event: MessageEvent, session_key: str) -> None:
        """A spoken request is no FIFO row, so before it enters the adapter it waits here until its
        conversation holds nothing that arrived before it: no typed text in the adapter's text batch,
        no busy input still short of its commit, no running turn, no queued or started row. Waiting
        outside the adapter sends no reactions and leaves nothing queued that a timeout or teardown
        must find. Only this conversation counts. Typed text sent after it may still run first
        (accepted). A /stop or /new ends the wait (``_stop_spoken_requests``)."""
        from gateway.session_authorities import active_authority, admission_owner
        from gateway.session_ingress_burst import inputs_pending
        from gateway.session_persistence import authority_persistence

        authority, store = active_authority(self), getattr(self, "session_store", None)
        key_of = getattr(adapter, "_event_session_key", None)  # a duck-typed adapter has no text batch
        conversation = key_of(event) if callable(key_of) else None

        def ours(key: Any) -> bool:  # batch keys add a ``:thread:`` and a ``:from:<sender>`` suffix,
            # and a sender overflow slot is a ``(key, sender)`` tuple: every sender's batch counts
            base = key[0] if isinstance(key, tuple) else key
            return isinstance(base, str) and (base == conversation or base.startswith((f"{conversation}:thread:", f"{conversation}:from:")))

        def text_batched() -> bool:  # typed text Matrix holds in its batch window (or is dispatching)
            if conversation is None:
                return False
            flushing = (k for k, task in getattr(adapter, "_pending_text_batch_tasks", {}).items() if not task.done())
            return any(map(ours, getattr(adapter, "_pending_text_batches", {}))) or any(map(ours, flushing))

        def rows_pending() -> bool:
            session_id = store.peek_session_id(session_key) if authority is not None and store is not None else None
            return bool(session_id) and authority_persistence(authority).admissions.has_pending(
                session_ids=(session_id, admission_owner(authority, session_id)),
                statuses=frozenset({"queued", "started"}),
            )

        while not (event.metadata or {}).get("external_turn_cancelled"):  # stopped: the caller raises
            ensure_external_turn_available(self)
            ready, reason = await adapter.trusted_turn_readiness(event.source.chat_id)
            if not ready:  # torn down or disconnected meanwhile
                raise ExternalTurnUnavailable(reason or "matrix_unavailable")
            # In-memory first: an earlier input is still in flight here or already a row read below.
            if not (text_batched() or inputs_pending(adapter, session_key) or self._is_session_running(session_key)
                    or await asyncio.to_thread(rows_pending)):
                return
            # ponytail: polled (up to 0.25 s extra latency); a runtime "conversation idle" signal would replace it
            await asyncio.sleep(0.25)

    def _resolve_external_turn(
        self,
        event: MessageEvent,
        *,
        answer: Optional[str] = None,
        reply_event_id: Optional[str] = None,
        error_code: Optional[str] = None,
    ) -> None:
        """Resolve the completion future after native Matrix delivery."""
        request_id = (event.metadata or {}).get("external_turn_request_id")
        if not request_id:
            return
        futures = self.__dict__.get("_external_turn_futures") or {}
        future = futures.get(request_id)
        if future is None or future.done():
            return
        if error_code or answer is None or not reply_event_id:
            future.set_exception(
                ExternalTurnUnavailable(
                    error_code or "matrix_reply_delivery_failed",
                    "Matrix reply delivery failed.",
                )
            )
            return
        future.set_result(
            ExternalTurnResult(
                answer=answer,
                input_event_id=event.message_id or "",
                reply_event_id=reply_event_id,
            )
        )
