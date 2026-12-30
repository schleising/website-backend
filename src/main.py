import logging
from concurrent.futures import FIRST_EXCEPTION, Future, ThreadPoolExecutor, wait
from signal import SIGINT, SIGTERM, Signals, signal
from threading import Event
from time import sleep
from types import FrameType
from typing import Any

from database.index_bootstrap import ensure_backend_indexes
from dyn_dns import dyn_dns_loop
from feeds.feeds_main import feeds_loop
from football import football_loop
from utils.periodic import periodic_updates_enabled


def terminate(signal: int, _: FrameType | None) -> None:
    # Change the sig_type into a string
    match signal:
        case Signals.SIGINT:
            sig_type = "SIGINT"
        case Signals.SIGTERM:
            sig_type = "SIGTERM"
        case _:
            sig_type = "UNKNOWN"

    # Log the reason for exiting
    logging.info(f"Exiting Threads due to {sig_type}")

    # Set the terminate event
    terminate_event.set()

    # Wait for the threads to finish
    for future in futures:
        while not future.done():
            sleep(0.0001)

    # Log that the threads have exited
    logging.info("Threads Exited")


if __name__ == "__main__":
    # Initialise an empty futures array
    futures: list[Future[Any]] = []

    # Event to terminate threads
    terminate_event = Event()

    # Initialise logging
    log_level = logging.INFO
    # force=True: importing dyn_dns installs a root handler first, which
    # would otherwise make this a no-op and suppress INFO logging.
    logging.basicConfig(
        format="Backend: %(asctime)s - %(levelname)s - %(message)s",
        level=log_level,
        force=True,
    )

    # Handle SIGTERM and SIGINT
    signal(SIGTERM, terminate)
    signal(SIGINT, terminate)

    # Log that the backend is intialised
    logging.info("Backend Initialising")

    # Ensure required indexes exist before worker loops start.
    ensure_backend_indexes()

    if not periodic_updates_enabled():
        # Test environments: keep the process up (so signals still work)
        # but do not start any loop that polls external APIs.
        logging.info("Periodic updates disabled; backend idling")
        terminate_event.wait()
        logging.info("Threads Exited")
        raise SystemExit(0)

    # Submit the futures
    with ThreadPoolExecutor() as executor:
        futures.append(executor.submit(football_loop, terminate_event, log_level))
        futures.append(executor.submit(dyn_dns_loop, terminate_event, log_level))
        futures.append(executor.submit(feeds_loop, terminate_event, log_level))

        # If any of the threads raises an exception then exit to output it
        wait(futures, return_when=FIRST_EXCEPTION)

        for future in futures:
            # Print the results, including any exceptions
            print(future.result())
