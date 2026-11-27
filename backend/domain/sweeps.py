"""Compatibility module; reference sweep helpers live in
:mod:`domain.reference_sweeps` and the diagnosis in
:mod:`domain.sweep_diagnostics`.
"""

from domain.reference_sweeps import sweeps  # noqa: F401
from domain.sweep_diagnostics import *  # noqa: F401,F403
from domain.sweep_diagnostics import (  # noqa: F401
    create_diagnosis,
    leave_one_sweep_out,
    process_diagnosis,
)
from domain.sweep_api import router  # noqa: F401
