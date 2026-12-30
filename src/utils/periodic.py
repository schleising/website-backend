"""Gate for the backend's regular (periodic) update loops.

The football, feeds and dyn-DNS workers poll external APIs on a schedule.
In test environments those polls must stay off so local runs do not burn
shared API rate limits alongside production. Set
``BACKEND_PERIODIC_UPDATES_ENABLED=false`` (as the test stack does) to
disable every periodic loop; a test that genuinely needs a loop to run
can opt back in by setting the variable explicitly.
"""

import os

_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})


def periodic_updates_enabled() -> bool:
    """Return whether periodic update loops may run.

    Defaults to enabled when the variable is unset, preserving production
    behaviour; any value other than 1/true/yes/on disables the loops.
    """

    return os.getenv("BACKEND_PERIODIC_UPDATES_ENABLED", "true").strip().lower() in _TRUE_VALUES
