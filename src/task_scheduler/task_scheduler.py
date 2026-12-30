import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Event

# Wake at least this often so a signal is noticed while the next task is far away.
_MAX_SLEEP_SECONDS = 1.0

@dataclass
class Task:
    time: datetime
    function: Callable[[], None]
    interval: timedelta | None = None

class TaskScheduler:
    def __init__(self) -> None:
        # Initialise an empty list of tasks
        self.task_list: list[Task] = []

    @staticmethod
    def _utc_task_time(time: datetime) -> datetime:
        utc_time = time.astimezone(UTC)
        if utc_time < datetime.now(UTC):
            utc_time = datetime.now(UTC)
        return utc_time

    def schedule_task(
        self, time: datetime, function: Callable[[], None], interval: timedelta | None = None
    ) -> bool:
        utc_time = self._utc_task_time(time)
        self.task_list.append(Task(utc_time, function, interval))
        logging.debug('Task added')
        return True

    def schedule_earlier_task(
        self, time: datetime, function: Callable[[], None], interval: timedelta | None = None
    ) -> bool:
        """Schedule a task, keeping at most one pending task per callback.

        If no task exists for ``function``, add one. If a task exists and the new
        time is earlier, replace it. If the new time is equal or later, ignore.
        """
        utc_time = self._utc_task_time(time)

        for index, task in enumerate(self.task_list):
            if task.function is not function:
                continue

            if utc_time >= task.time:
                logging.debug("Task ignored (existing task is earlier or equal)")
                return False

            self.task_list[index] = Task(utc_time, function, interval)
            logging.debug("Task replaced with earlier time")
            return True

        self.task_list.append(Task(utc_time, function, interval))
        logging.debug("Task added")
        return True

    def get_runnable_tasks(self) -> list[Task]:
        # Initialise an empty list of runnable tasks
        runnable_tasks:list[Task] = []

        # Check the list of tasks to see which are runnable, use a copy as we are going to remove old tasks
        for task in list(self.task_list):

            # If the task time is in the past it is runnable
            if task.time < datetime.now(UTC):

                runnable_tasks.append(task)
                self.task_list.remove(task)

                # Re-queue periodic tasks after removing the runnable one — otherwise
                # schedule_earlier_task sees the same callback still pending and ignores.
                if task.interval is not None:
                    self.schedule_earlier_task(
                        task.time + task.interval, task.function, task.interval
                    )

        return runnable_tasks

    def _seconds_until_next_task(self) -> float:
        """How long to sleep before the next task, capped so shutdown stays prompt."""

        if len(self.task_list) == 0:
            return _MAX_SLEEP_SECONDS

        now = datetime.now(UTC)
        next_time = min(task.time for task in self.task_list)
        remaining = (next_time - now).total_seconds()
        if remaining <= 0:
            # A task scheduled for "now" is not yet strictly in the past.
            return 0.001
        return min(remaining, _MAX_SLEEP_SECONDS)

    def run(self, terminate_event: Event) -> None:
        # Infinite loop until the terminate event gets set
        while not terminate_event.is_set():
            # Get the list of runnable tasks
            task_list = self.get_runnable_tasks()

            # Run the tasks
            for task in task_list:
                task.function()

            terminate_event.wait(self._seconds_until_next_task())
