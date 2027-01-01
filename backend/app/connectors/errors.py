"""Classify errors as transient (retry with backoff) or permanent (isolate / fail)."""
from __future__ import annotations

import random
import time
from typing import Callable, TypeVar

T = TypeVar("T")

_TRANSIENT_MYSQL_CODES = {1040, 1053, 1205, 1213, 2003, 2006, 2013, 2055}


def is_transient(exc: BaseException) -> bool:
    try:
        from google.api_core import exceptions as gexc

        transient = (
            gexc.Aborted, gexc.DeadlineExceeded, gexc.ServiceUnavailable, gexc.InternalServerError,
            gexc.ResourceExhausted, gexc.TooManyRequests, gexc.Unknown, gexc.GatewayTimeout, gexc.BadGateway,
        )
        if isinstance(exc, transient):
            return True
        if isinstance(exc, gexc.GoogleAPICallError):
            return False
    except ImportError:  # pragma: no cover
        pass
    try:
        import pymysql

        if isinstance(exc, pymysql.err.OperationalError):
            code = exc.args[0] if exc.args else None
            return code in _TRANSIENT_MYSQL_CODES or code is None
        if isinstance(exc, pymysql.err.InterfaceError):
            return True
    except ImportError:  # pragma: no cover
        pass
    if isinstance(exc, (ConnectionError, TimeoutError)):
        return True
    if _is_http_outage(exc) or _is_state_db_outage(exc):
        return True
    return getattr(exc, "transient", False) is True


def _is_http_outage(exc: BaseException) -> bool:
    """Cloud Storage uses requests, whose connection errors are not built-in ones."""
    from google.auth import exceptions as auth_exc
    from requests import exceptions as http_exc

    return isinstance(
        exc, (http_exc.ConnectionError, http_exc.Timeout, http_exc.ChunkedEncodingError, auth_exc.TransportError)
    )


def _is_state_db_outage(exc: BaseException) -> bool:
    from sqlalchemy import exc as sa_exc

    if not isinstance(exc, sa_exc.DBAPIError):
        return False
    text = str(exc.orig).lower()
    return bool(exc.connection_invalidated) or isinstance(exc, sa_exc.InterfaceError) or (
        isinstance(exc, sa_exc.OperationalError) and any(w in text for w in ("connection", "locked", "terminat", "timeout"))
    )


def is_row_level_error(exc: BaseException) -> bool:
    """True when the target or a converter rejected the data itself, so other rows can still succeed.

    Anything else that is permanent (missing permission, missing table, a programming error) affects every row and
    must stop the pipeline instead of sending each row to the dead-letter queue.
    """
    try:
        from google.api_core import exceptions as gexc

        if isinstance(exc, (gexc.InvalidArgument, gexc.FailedPrecondition, gexc.AlreadyExists, gexc.OutOfRange)):
            return True
        if isinstance(exc, gexc.NotFound):
            return "parent row" in str(exc).lower()  # interleaved child without its parent; a missing table is fatal
        if isinstance(exc, gexc.GoogleAPICallError):
            return False
    except ImportError:  # pragma: no cover
        pass
    return isinstance(exc, (ValueError, TypeError)) and not is_transient(exc)


class TransientError(Exception):
    transient = True


def retry_call(
    fn: Callable[[], T], *, max_retries: int, base_delay: float, max_delay: float = 30.0,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> T:
    """Bounded exponential backoff with full jitter, only for transient errors."""
    attempt = 0
    while True:
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            if not is_transient(exc) or attempt >= max_retries:
                raise
            delay = min(max_delay, base_delay * (2 ** attempt)) * (0.5 + random.random() / 2)
            attempt += 1
            if on_retry:
                on_retry(attempt, exc, delay)
            if should_stop and should_stop():
                raise
            time.sleep(delay)
