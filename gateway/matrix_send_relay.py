"""Hand an out-of-process Matrix send to the gateway that owns the profile's crypto store.

A Matrix device has one Olm identity, and mautrix caches its ratchets in memory for the life of the
client. A second client on the same ``crypto.db`` (``hermes send``, a kanban or cron worker) advances
them behind the running gateway, whose next room-key share then reuses a spent message key: the
recipient cannot read it, nor anything sent under that room key (#102181, #141208). So while a gateway
serves the profile, it does the send, over its owner-only control socket.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
from pathlib import Path
from typing import Any, Callable, Optional

MATRIX_SEND_VERB = "matrix-send"
# The client waits longer than the handler, so a slow send is reported by the gateway that knows.
_SEND_TIMEOUT_SECONDS = 40.0
_CLIENT_TIMEOUT_SECONDS = _SEND_TIMEOUT_SECONDS + 5.0
_UNCERTAIN = "The gateway did not confirm the Matrix send; it may have gone out, so it was not retried."


def matrix_send_verb(runner: Any) -> Callable[[dict], dict]:
    """Control-socket ``matrix-send``: deliver through the live adapter of the profile at ``home``."""

    def _handler(params: dict) -> dict:
        from gateway.config import Platform
        from gateway.outbound.senders import SharedBotTargetRefused, _live_adapter, _matrix_send_core
        from gateway.run import _profile_runtime_scope

        home, thread_id = Path(str(params["home"])), params.get("thread_id")
        if runner._served_profile_for_home(home) is None:
            return {"served": False}
        with _profile_runtime_scope(home):
            try:
                _, adapter = _live_adapter(Platform.MATRIX, params["chat_id"], thread_id)
            except SharedBotTargetRefused as exc:
                return {"error": str(exc)}
            if adapter is None:
                return {"error": "The gateway is running but its Matrix connection is not up"}
            media = [(str(path), bool(voice)) for path, voice in params.get("media_files") or []]
            sent = asyncio.run_coroutine_threadsafe(
                _matrix_send_core(adapter, params["chat_id"], params["message"], media,
                                  {"thread_id": thread_id} if thread_id else None),
                runner._gateway_loop)
            try:
                return sent.result(timeout=_SEND_TIMEOUT_SECONDS)
            except concurrent.futures.TimeoutError:
                return {"error": _UNCERTAIN}

    return _handler


def relay_matrix_send(chat_id: str, message: str, media_files: list, thread_id: Optional[str]) -> Optional[dict]:
    """The owning gateway's send result, or ``None`` when no gateway serves the profile and the caller
    may connect.

    Once a gateway was reached, anything but its answer is an error: connecting anyway would open the
    second client this exists to prevent, and could send the message twice. A gateway that is there but
    cannot be reached is caught by the store's own lock (``lock_crypto_store``) when the caller connects."""
    from gateway.control_socket import query_gateway_control_checked
    from hermes_constants import get_default_hermes_root, get_hermes_home

    home, root = Path(get_hermes_home()), Path(get_default_hermes_root())
    params = {"home": str(home), "chat_id": chat_id, "message": message,
              "media_files": media_files, "thread_id": thread_id}
    # The profile's own gateway, else the root's, which serves the named profiles too.
    for owner in dict.fromkeys((home, root)):
        result, reached = query_gateway_control_checked(
            owner, MATRIX_SEND_VERB, params=params, timeout=_CLIENT_TIMEOUT_SECONDS)
        if reached and (result is None or result.get("served") is not False):
            return result if result is not None else {"error": _UNCERTAIN}
    return None
