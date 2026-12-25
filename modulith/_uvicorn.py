"""uvicorn's timeouts for the servers modupy starts or writes a start command for."""

from __future__ import annotations

import os

# A load balancer reuses an idle connection until its own timeout. If the server
# closes it first, the request sent on it just then fails, and the client gets a
# 502. uvicorn's default is 5 s. This outlasts the 60 s of AWS and nginx without
# holding the connections of directly connected browsers for long.
KEEP_ALIVE_S = 75

# For a container only a load balancer talks to. The keep-alive outlasts the 600 s
# of Google Cloud's. Kubernetes kills a pod 30 s after the signal to stop, so a
# stream that never ends must not use up the time the consumer and the outbox need.
CONTAINER_ENV = {
    "UVICORN_TIMEOUT_KEEP_ALIVE": "620",
    "UVICORN_TIMEOUT_GRACEFUL_SHUTDOWN": "20",
}


def timeout_options(**seconds: int) -> list[str]:
    """uvicorn's ``--timeout-*`` options for ``seconds``, such as ``keep_alive=75``,
    without those whose ``UVICORN_TIMEOUT_*`` environment variable is set."""
    options: list[str] = []
    for name, value in seconds.items():
        if not os.environ.get(f"UVICORN_TIMEOUT_{name.upper()}"):
            options += [f"--timeout-{name.replace('_', '-')}", str(value)]
    return options
