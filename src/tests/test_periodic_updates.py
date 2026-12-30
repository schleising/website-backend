from __future__ import annotations

import logging
import os
import sys
import unittest
from pathlib import Path
from threading import Event
from unittest.mock import patch

BACKEND_SRC = Path(__file__).resolve().parents[1]
if str(BACKEND_SRC) not in sys.path:
    sys.path.insert(0, str(BACKEND_SRC))

from utils.periodic import periodic_updates_enabled


class PeriodicUpdatesEnabledTests(unittest.TestCase):
    def test_defaults_to_enabled_when_unset(self) -> None:
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("BACKEND_PERIODIC_UPDATES_ENABLED", None)
            self.assertTrue(periodic_updates_enabled())

    def test_truthy_values_enable(self) -> None:
        for value in ("1", "true", "TRUE", "yes", "on", " True "):
            with self.subTest(value=value), patch.dict(
                os.environ, {"BACKEND_PERIODIC_UPDATES_ENABLED": value}
            ):
                self.assertTrue(periodic_updates_enabled())

    def test_other_values_disable(self) -> None:
        for value in ("0", "false", "no", "off", "", "disabled"):
            with self.subTest(value=value), patch.dict(
                os.environ, {"BACKEND_PERIODIC_UPDATES_ENABLED": value}
            ):
                self.assertFalse(periodic_updates_enabled())


class FeedsLoopGateTests(unittest.TestCase):
    def test_loop_exits_without_constructing_worker_when_disabled(self) -> None:
        import feeds.feeds_main as feeds_main

        with (
            patch.dict(os.environ, {"BACKEND_PERIODIC_UPDATES_ENABLED": "false"}),
            patch.object(
                feeds_main,
                "Feeds",
                side_effect=AssertionError("Feeds must not be constructed"),
            ),
        ):
            feeds_main.feeds_loop(Event(), logging.INFO)

    def test_loop_starts_worker_when_explicitly_enabled(self) -> None:
        import feeds.feeds_main as feeds_main

        constructed: list[object] = []
        ran: list[bool] = []

        class FakeScheduler:
            def run(self, _terminate_event: Event) -> None:
                ran.append(True)

        def fake_feeds(scheduler: object) -> None:
            constructed.append(scheduler)

        with (
            patch.dict(os.environ, {"BACKEND_PERIODIC_UPDATES_ENABLED": "true"}),
            patch.object(feeds_main, "TaskScheduler", FakeScheduler),
            patch.object(feeds_main, "Feeds", fake_feeds),
        ):
            feeds_main.feeds_loop(Event(), logging.INFO)

        self.assertEqual(len(constructed), 1)
        self.assertEqual(ran, [True])


if __name__ == "__main__":
    unittest.main()
