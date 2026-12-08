from .http_async_polling import HttpAsyncPollingExecutionStrategy
from .http_sync import HttpSyncExecutionStrategy
from .strategy import OperatorExecutionStrategy

# Every (mode, protocol) pair a manifest can declare; OperatorManifest's own
# validation rejects any other, so a lookup here cannot miss.
STRATEGIES = {
    ("sync", "http"): HttpSyncExecutionStrategy(),
    ("async", "http"): HttpAsyncPollingExecutionStrategy(),
}


def strategy_for(mode: str, protocol: str) -> OperatorExecutionStrategy:
    return STRATEGIES[(mode, protocol)]


__all__ = [
    "OperatorExecutionStrategy",
    "HttpSyncExecutionStrategy",
    "HttpAsyncPollingExecutionStrategy",
    "STRATEGIES",
    "strategy_for",
]
