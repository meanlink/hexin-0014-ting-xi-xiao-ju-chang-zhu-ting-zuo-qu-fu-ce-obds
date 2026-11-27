from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field

from core.access import allow
from core.db import transaction
from core.errors import DomainError
from domain.release_book import allocation, find_release, release

router = APIRouter(prefix="/auditoriums", tags=["现场座席分配"])

DIAGNOSTIC_REFERENCE_KEYS = (
    "diagnosis_id",
    "sweep_diagnosis_id",
    "sweep_diagnostic_id",
    "diagnostic_id",
    "sweep_check_id",
    "sweep_review_id",
    "sweep_impact_id",
    "leave_one_out_id",
)
DIAGNOSTIC_SOURCES = {
    "diagnosis",
    "sweep_diagnosis",
    "sweep_diagnostic",
    "sweep_diagnostics",
    "diagnostic",
    "leave_one_out",
    "sweep_ablation",
}


class SeatRelease(BaseModel):
    # Extra fields are accepted so a diagnostic reference sent by mistake can
    # be rejected with an actionable 409 instead of being silently ignored.
    model_config = ConfigDict(extra="allow")

    profile_id: int = Field(ge=1)
    programme: str = Field(min_length=2, max_length=100)
    zones: list[str] = Field(min_length=1, max_length=50)


def _reject_diagnostic_reference(body: SeatRelease):
    extra = body.model_extra or {}
    supplied = body.model_dump()
    if any(supplied.get(key) is not None for key in DIAGNOSTIC_REFERENCE_KEYS):
        raise DomainError(
            409,
            "Sweep diagnosis findings are diagnostic only and cannot be used "
            "to sign a seat release; sign from a current coverage profile",
        )
    source = extra.get("source") or extra.get("profile_source") or extra.get("kind")
    if isinstance(source, str) and source.lower() in DIAGNOSTIC_SOURCES:
        raise DomainError(
            409,
            "Diagnostic results cannot be used to sign seat releases",
        )


@router.post("/{room}/releases")
def sign(room: str, body: SeatRelease, reviewer=Depends(allow("admin"))):
    _reject_diagnostic_reference(body)
    with transaction() as conn:
        return release(conn, room, body.profile_id, body.programme, body.zones, reviewer["id"])


@router.get("/{room}/releases/{release_id}")
def detail(room: str, release_id: int, _member=Depends(allow())):
    with transaction() as conn:
        return find_release(conn, room, release_id)


@router.get("/{room}/releases/{release_id}/allocation")
def consume(room: str, release_id: int, _member=Depends(allow())):
    with transaction() as conn:
        return allocation(conn, room, release_id)
