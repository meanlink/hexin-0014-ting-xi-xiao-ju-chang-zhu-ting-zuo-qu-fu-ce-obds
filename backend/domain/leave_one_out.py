"""Compatibility alias for leave-one-sweep-out analysis."""

from domain.sweep_diagnostics import *  # noqa: F401,F403
from domain.sweep_diagnostics import (  # noqa: F401
    compare_models,
    evaluate_model,
    leave_one_sweep_out,
    process_diagnosis,
)
from domain.sweep_api import router  # noqa: F401

leave_one_out = leave_one_sweep_out
run_leave_one_out = leave_one_sweep_out
