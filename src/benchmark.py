"""Wspólny runner pomiarów czasu - implementacja po ustaleniu danych i zapytań."""

import time
from collections.abc import Callable
from typing import Any


def timed_call(function: Callable[..., Any], *args, **kwargs) -> tuple[Any, float]:
    started = time.perf_counter()
    result = function(*args, **kwargs)
    elapsed = time.perf_counter() - started
    return result, elapsed
