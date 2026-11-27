from core.errors import DomainError
from domain.profiles import measure_profile
from domain.sweep_diagnostics import JOB_KIND_ALIASES, run_sweep_job


def run(conn, kind, payload, *, durable=False):
    if kind == "loop_profile":
        return measure_profile(conn, payload["room"], payload["revision"])
    if kind in JOB_KIND_ALIASES:
        return run_sweep_job(conn, payload, durable=durable)
    raise DomainError(400, "Unsupported task kind")
