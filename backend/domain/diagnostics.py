"""Compatibility alias for auditorium diagnostics."""

from domain.sweep_diagnostics import *  # noqa: F401,F403
from domain.sweep_diagnostics import (  # noqa: F401
    create_diagnosis,
    get_diagnosis_report,
    process_diagnosis,
    resume_by_room,
)
from domain.sweep_api import router  # noqa: F401
