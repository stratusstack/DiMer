"""Terminal plumbing for the CLI: logging setup, dev mode and ANSI colours."""

import logging
import sys

import structlog


_DEV_MODE: bool = False


def _strip_exc_info_in_normal_mode(_, __, event_dict):
    """Remove exc_info from log events unless running in dev mode."""
    if not _DEV_MODE:
        event_dict.pop("exc_info", None)
    return event_dict


# Third-party loggers that are excessively noisy at DEBUG level.
_NOISY_LOGGERS = [
    "snowflake.connector",
    "botocore",
    "boto3",
    "urllib3",
    "asyncio",
]


def configure_logging(debug: bool) -> None:
    """Configure structlog and stdlib logging level."""
    global _DEV_MODE
    _DEV_MODE = debug

    log_level = logging.DEBUG if debug else logging.INFO
    logging.basicConfig(format="%(message)s", stream=sys.stderr, level=log_level)

    # Keep third-party libraries quiet even in dev mode.
    for name in _NOISY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)

    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="%Y-%m-%d %H:%M:%S"),
            structlog.processors.StackInfoRenderer(),
            _strip_exc_info_in_normal_mode,
            structlog.processors.format_exc_info,
            structlog.dev.ConsoleRenderer(),
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )


# ---------------------------------------------------------------------------
# ANSI colour helpers
# ---------------------------------------------------------------------------


class _C:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    GREEN = "\033[92m"
    RED = "\033[91m"
    YELLOW = "\033[93m"
    CYAN = "\033[96m"


def _green(s: str) -> str:
    return f"{_C.GREEN}{s}{_C.RESET}"


def _red(s: str) -> str:
    return f"{_C.RED}{s}{_C.RESET}"


def _yellow(s: str) -> str:
    return f"{_C.YELLOW}{s}{_C.RESET}"


def _cyan(s: str) -> str:
    return f"{_C.CYAN}{s}{_C.RESET}"


def _bold(s: str) -> str:
    return f"{_C.BOLD}{s}{_C.RESET}"


def _dim(s: str) -> str:
    return f"{_C.DIM}{s}{_C.RESET}"


def dev_mode() -> bool:
    """True when the CLI was started with ``-dev`` (full tracebacks)."""
    return _DEV_MODE
