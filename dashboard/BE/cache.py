import functools
import threading
import time

TTL_SECONDS = 300


def ttl_cache(fn):
    """Caches a route's result for TTL_SECONDS per argument set: the charts refresh every minute (5 in a benchmark),
    and each response costs several Athena queries."""
    store: dict = {}
    lock = threading.Lock()

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        key = (args, tuple(sorted(kwargs.items())))
        now = time.monotonic()
        with lock:
            hit = store.get(key)
        if hit and now - hit[0] < TTL_SECONDS:
            return hit[1]
        value = fn(*args, **kwargs)
        with lock:
            for k in [k for k, (at, _) in store.items() if now - at >= TTL_SECONDS]:
                del store[k]
            store[key] = (now, value)
        return value

    return wrapper
