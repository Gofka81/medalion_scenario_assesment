"""Project logging: plain milestone messages, configured once by the entry point."""

from __future__ import annotations

import logging


def setup_logging(level: int | str = logging.INFO) -> None:
    logging.basicConfig(level=level, format="%(levelname)s | %(message)s", force=True)
    for noisy in ("py4j", "pyspark"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)
