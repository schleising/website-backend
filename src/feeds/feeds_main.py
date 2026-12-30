from __future__ import annotations

import logging
from threading import Event

from task_scheduler import TaskScheduler
from utils.periodic import periodic_updates_enabled

from .feeds import Feeds


def feeds_loop(terminate_event: Event, log_level: int) -> None:
    """Start the feed worker scheduler loop."""

    logging.basicConfig(
        format="Feeds: %(asctime)s - %(levelname)s - %(message)s",
        level=log_level,
    )

    if not periodic_updates_enabled():
        logging.info("Periodic updates disabled; feeds loop exiting")
        return

    scheduler = TaskScheduler()
    Feeds(scheduler)
    scheduler.run(terminate_event)
