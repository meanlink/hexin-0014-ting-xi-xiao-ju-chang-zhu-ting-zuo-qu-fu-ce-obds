"""Compatibility alias for :mod:`domain.sweep_diagnostics`."""

from domain.sweep_diagnostics import *  # noqa: F401,F403
from domain.sweep_diagnostics import (  # noqa: F401
    JOB_KIND,
    build_report,
    compare_models,
    create_diagnosis,
    evaluate_model,
    get_diagnosis_report,
    leave_one_sweep_out,
    process_diagnosis,
    resume_by_room,
    run_sweep_job,
)
from domain.sweep_api import router  # noqa: F401
