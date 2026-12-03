from __future__ import annotations

import os

from hypothesis import settings

settings.register_profile("ci", derandomize=True, max_examples=100, deadline=None)
settings.register_profile("dev", max_examples=50, deadline=None)

profile = os.environ.get("HYPOTHESIS_PROFILE", "dev")
if profile in ("ci", "dev"):
    settings.load_profile(profile)
