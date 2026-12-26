"""Run one ASGI application on explicit trusted-local and VPN/LAN sockets."""

from __future__ import annotations

import socket
from collections.abc import Sequence

import uvicorn
from fastapi import FastAPI


def create_listener_sockets(
    listeners: Sequence[tuple[str, int]],
) -> tuple[socket.socket, ...]:
    if not listeners or len(set(listeners)) != len(listeners):
        raise ValueError("listeners must be a nonempty distinct sequence")
    sockets: list[socket.socket] = []
    try:
        for host, port in listeners:
            if not 1 <= port <= 65_535:
                raise ValueError("listener port must be between 1 and 65535")
            listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            exclusive = getattr(socket, "SO_EXCLUSIVEADDRUSE", None)
            if exclusive is not None:
                listener.setsockopt(socket.SOL_SOCKET, exclusive, 1)
            listener.bind((host, port))
            listener.listen(socket.SOMAXCONN)
            sockets.append(listener)
    except BaseException:
        for listener in sockets:
            listener.close()
        raise
    return tuple(sockets)


def run_listener_server(app: FastAPI, *, listeners: Sequence[tuple[str, int]]) -> None:
    sockets = create_listener_sockets(listeners)
    try:
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="info"))
        server.run(sockets=list(sockets))
    finally:
        for listener in sockets:
            listener.close()
