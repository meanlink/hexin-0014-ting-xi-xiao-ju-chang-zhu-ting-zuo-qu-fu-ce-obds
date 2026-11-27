"""Compatibility alias for sweep impact analysis."""

from domain.sweep_diagnostics import *  # noqa: F401,F403
from domain.sweep_diagnostics import (  # noqa: F401
    compare_models,
    create_diagnosis,
    evaluate_model,
    get_diagnosis_report,
    process_diagnosis,
    sweep_impact_report,
)
from domain.sweep_api import router  # noqa: F401

analyze_sweep_impact = process_diagnosis
measure_sweep_impact = process_diagnosis
