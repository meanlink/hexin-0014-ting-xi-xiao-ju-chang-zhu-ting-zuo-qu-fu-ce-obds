"""Compatibility alias for the sweep leave-one-out diagnosis feature."""

from domain.sweep_diagnostics import *  # noqa: F401,F403
from domain.sweep_diagnostics import (  # noqa: F401
    compare_models,
    create_diagnosis,
    evaluate_model,
    get_diagnosis_report,
    process_diagnosis,
    resume_by_room,
)
from domain.sweep_api import router  # noqa: F401

run_sweep_checks = process_diagnosis
sweep_check_report = get_diagnosis_report
