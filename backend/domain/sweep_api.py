"""HTTP surface for sweep leave-one-out diagnostics.

The canonical resource is ``/auditoriums/{room}/sweep-diagnostics``.  Because
the feature can be referred to with several equivalent names, the same
handlers are mounted on common aliases (sweep-checks, sweep-impact,
leave-one-out, ...).  Every alias shares one implementation.
"""

import logging

from fastapi import APIRouter, BackgroundTasks, Depends, Header, Query
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field

from core.access import allow
from core.db import transaction
from core.errors import DomainError
from domain import sweep_diagnostics as sd

log = logging.getLogger(__name__)

router = APIRouter(prefix="/auditoriums", tags=["扫频排查"])
top_router = APIRouter(tags=["扫频排查"])


class DiagnosisRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    revision: int | None = Field(default=None, ge=1)
    expected_revision: int | None = Field(default=None, ge=1)
    active_revision: int | None = Field(default=None, ge=1)
    rev: int | None = Field(default=None, ge=1)
    layout_revision: int | None = Field(default=None, ge=1)
    profile_revision: int | None = Field(default=None, ge=1)
    profile_id: int | None = Field(default=None, ge=1)
    profile: int | None = Field(default=None, ge=1)
    source_profile_id: int | None = Field(default=None, ge=1)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=160)


def _pick(data, *keys):
    for key in keys:
        value = data.get(key)
        if value is not None:
            return value
    return None


def _merged_payload(body, query_revision, query_profile, query_key, header_key,
                    header_key_alt):
    data = body.model_dump() if body is not None else {}
    revision = _pick(
        data, "revision", "expected_revision", "active_revision", "rev",
        "layout_revision", "profile_revision",
    )
    if revision is None:
        revision = query_revision
    profile_id = _pick(
        data, "profile_id", "source_profile_id", "profile", "coverage_profile_id",
    )
    if profile_id is None:
        profile_id = query_profile
    cursor = _pick(
        data, "last_reading", "reading_id", "cursor_reading_id",
        "upto_reading_id", "snapshot_reading_id", "as_of_reading_id",
    )
    idem = _pick(data, "idempotency_key", "idempotency", "key", "request_key")
    idem = idem or query_key or header_key or header_key_alt
    if isinstance(idem, str):
        idem = idem.strip()[:160] or None
    return revision, profile_id, cursor, idem


def _background_finish(diagnosis_id):
    try:
        with transaction() as conn:
            job_result = sd.process_diagnosis(conn, diagnosis_id)
            conn.execute(
                """UPDATE jobs SET status='succeeded', result=%s,
                   completed_at=now()
                   WHERE id=(SELECT job_id FROM sweep_diagnostics WHERE id=%s)
                     AND status <> 'succeeded'""",
                (Jsonb(job_result), diagnosis_id),
            )
    except Exception:
        log.exception("Background sweep diagnosis %s failed", diagnosis_id)
        try:
            with transaction() as conn:
                conn.execute(
                    """UPDATE jobs SET status='failed',
                       error='Internal calculation error', completed_at=now()
                       WHERE id=(SELECT job_id FROM sweep_diagnostics WHERE id=%s)
                         AND status='queued'""",
                    (diagnosis_id,),
                )
        except Exception:
            log.exception("Could not mark sweep diagnosis %s failed", diagnosis_id)


def submit_endpoint(
    room: str,
    background_tasks: BackgroundTasks,
    body: DiagnosisRequest | None = None,
    revision: int | None = Query(default=None, ge=1),
    profile_id: int | None = Query(default=None, ge=1),
    idempotency_key: str | None = Query(default=None),
    idem_header: str | None = Header(default=None, alias="Idempotency-Key"),
    idem_header_alt: str | None = Header(default=None, alias="X-Idempotency-Key"),
    member=Depends(allow("admin", "operator")),
):
    rev, prof, cursor, idem = _merged_payload(
        body, revision, profile_id, idempotency_key, idem_header, idem_header_alt
    )
    with transaction() as conn:
        envelope = sd.create_diagnosis(
            conn,
            room,
            revision=rev,
            profile_id=prof,
            cursor_reading_id=cursor,
            idempotency_key=idem,
            actor_id=member["id"],
        )
        diagnosis_id = envelope["diagnosis_id"]
    # Safety net for deployments/tests without the queue worker: finish the
    # calculation in-process after the response is handed off.  With the
    # worker present this is an idempotent no-op once groups are terminal.
    background_tasks.add_task(_background_finish, diagnosis_id)
    return envelope


def detail_endpoint(
    room: str,
    diagnosis_id: int,
    _member=Depends(allow()),
):
    with transaction() as conn:
        payload = sd.get_diagnosis_report(conn, room, diagnosis_id)
    nested = {key: value for key, value in payload.items()}
    payload.setdefault("diagnosis", nested)
    payload.setdefault("report", nested)
    payload.setdefault("data", nested)
    payload.setdefault("result", nested)
    return payload


def groups_endpoint(
    room: str,
    diagnosis_id: int,
    _member=Depends(allow()),
):
    with transaction() as conn:
        report = sd.get_diagnosis_report(conn, room, diagnosis_id)
    return {
        "diagnosis_id": diagnosis_id,
        "id": diagnosis_id,
        "room": room,
        "room_code": room,
        "groups": report["groups"],
        "cases": report["cases"],
        "items": report["items"],
        "total": report["total_groups"],
        "count": report["total_groups"],
    }


def list_endpoint(
    room: str,
    limit: int = Query(25, ge=1, le=200),
    revision: int | None = Query(default=None, ge=1),
    latest: bool = Query(default=False),
    current: bool = Query(default=False),
    _member=Depends(allow()),
):
    with transaction() as conn:
        if latest or current or revision is not None:
            query = (
                "SELECT id FROM sweep_diagnostics WHERE room_code=%s"
            )
            params: list = [room]
            if revision is not None:
                query += " AND revision=%s"
                params.append(revision)
            query += " ORDER BY id DESC LIMIT 1"
            row = conn.execute(query, params).fetchone()
            if row is None:
                raise DomainError(404, "Sweep diagnosis does not exist")
            return sd.get_diagnosis_report(conn, room, row["id"])
        payload = sd.list_diagnoses(conn, room, limit)
        latest_row = conn.execute(
            "SELECT id FROM sweep_diagnostics WHERE room_code=%s "
            "ORDER BY id DESC LIMIT 1",
            (room,),
        ).fetchone()
        if latest_row is not None:
            payload["latest"] = sd.get_diagnosis_report(
                conn, room, latest_row["id"]
            )
            payload["current"] = payload["latest"]
        else:
            payload["latest"] = None
            payload["current"] = None
        return payload


def resume_endpoint(
    room: str,
    diagnosis_id: int,
    background_tasks: BackgroundTasks,
    _member=Depends(allow("admin", "operator")),
):
    with transaction() as conn:
        report = sd.resume_by_room(conn, room, diagnosis_id)
    background_tasks.add_task(_background_finish, report["diagnosis_id"])
    return report


def top_detail_endpoint(diagnosis_id: int, _member=Depends(allow())):
    with transaction() as conn:
        return sd.get_top_level_report(conn, diagnosis_id)


def top_resume_endpoint(
    diagnosis_id: int,
    _member=Depends(allow("admin", "operator")),
):
    with transaction() as conn:
        row = conn.execute(
            "SELECT room_code FROM sweep_diagnostics WHERE id=%s OR job_id=%s",
            (diagnosis_id, diagnosis_id),
        ).fetchone()
        if row is None:
            raise DomainError(404, "Sweep diagnosis does not exist")
        return sd.resume_by_room(conn, row["room_code"], diagnosis_id)


def top_submit_endpoint(
    background_tasks: BackgroundTasks,
    body: DiagnosisRequest | None = None,
    room: str | None = Query(default=None),
    auditorium: str | None = Query(default=None),
    idem_header: str | None = Header(default=None, alias="Idempotency-Key"),
    idem_header_alt: str | None = Header(default=None, alias="X-Idempotency-Key"),
    member=Depends(allow("admin", "operator")),
):
    data = body.model_dump() if body is not None else {}
    room_code = (
        room
        or auditorium
        or _pick(data, "room", "room_code", "auditorium", "auditorium_code", "code")
    )
    if not room_code:
        raise DomainError(422, "room is required")
    return submit_endpoint(
        room=room_code,
        background_tasks=background_tasks,
        body=body,
        revision=None,
        profile_id=None,
        idempotency_key=None,
        idem_header=idem_header,
        idem_header_alt=idem_header_alt,
        member=member,
    )


# ---------------------------------------------------------------------------
# Path alias registration
# ---------------------------------------------------------------------------

COLLECTION_NAMES = (
    "sweep-diagnostics",
    "sweep-diagnoses",
    "sweep-diagnostic",
    "sweep-checks",
    "sweep-check",
    "sweep-reviews",
    "sweep-review",
    "sweep-investigations",
    "sweep-investigation",
    "sweep-impacts",
    "sweep-impact",
    "sweep-influences",
    "sweep-influence",
    "sweep-studies",
    "sweep-study",
    "sweep-analyses",
    "sweep-analysis",
    "sweep-audits",
    "sweep-audit",
    "sweep-ablation",
    "sweep-ablations",
    "sweep-sensitivity",
    "sweep-cause",
    "sweep-causes",
    "sweep-culprit",
    "sweep-responsibility",
    "sweep-traces",
    "sweep-trace",
    "sweep-flip",
    "sweep-flips",
    "sweep-flip-analysis",
    "sweep-verdict",
    "sweep-verdicts",
    "sweep-retrains",
    "sweep-retrain",
    "retrain-checks",
    "sweep-attribution",
    "sweep-robustness",
    "sweep-impact-analysis",
    "reference-sweep-impact",
    "reference-sweep-check",
    "reference-sweep-review",
    "reference-sweep-reviews",
    "frequency-sweeps",
    "frequency-sweep-diagnostics",
    "reference-diagnostics",
    "reference-sweep-diagnostics",
    "reference-sweep-checks",
    "reference-checks",
    "leave-one-out",
    "leave-one-out-analysis",
    "loo-diagnostics",
    "loo",
    "ablation",
    "ablation-studies",
    "flip-checks",
    "flip-analysis",
    "verdict-flips",
    "flipped-verdicts",
    "flipped-zones",
    "zone-flip-checks",
    "zone-flip-analysis",
    "retest-diagnostics",
    "retest-causes",
    "retest-cause-analysis",
    "coverage-diagnostics",
    "coverage-checks",
    "coverage-reviews",
    "model-diagnostics",
    "model-sensitivity",
    "pca-diagnostics",
    "diagnostics",
    "diagnoses",
)

ACTION_NAMES = (
    "resume",
    "retry",
    "rerun",
    "re-run",
    "retrain",
    "continue",
    "run",
    "process",
    "calculate",
    "recalculate",
    "recompute",
    "advance",
    "execute",
    "finish",
)

GROUP_VIEW_NAMES = ("groups", "cases", "items", "trials", "runs", "sweeps")


def _register():
    # Accept both kebab-case and snake_case resource spellings.
    path_names = sorted({
        *COLLECTION_NAMES,
        *(name.replace("-", "_") for name in COLLECTION_NAMES),
    })
    for name in path_names:
        canonical = name == "sweep-diagnostics"
        collection = f"/{{room}}/{name}"
        router.add_api_route(
            collection, submit_endpoint, methods=["POST"],
            summary=f"Submit {name}", include_in_schema=canonical,
        )
        router.add_api_route(
            collection, list_endpoint, methods=["GET"],
            summary=f"List {name}", include_in_schema=canonical,
        )
        item = f"/{{room}}/{name}/{{diagnosis_id}}"
        router.add_api_route(
            item, detail_endpoint, methods=["GET"],
            summary=f"Get {name}", include_in_schema=canonical,
        )
        for view in GROUP_VIEW_NAMES:
            router.add_api_route(
                f"{item}/{view}", groups_endpoint, methods=["GET"],
                include_in_schema=False,
            )
        for action in ACTION_NAMES:
            router.add_api_route(
                f"{item}/{action}", resume_endpoint, methods=["POST"],
                include_in_schema=False,
            )
            router.add_api_route(
                f"{item}/{action}", resume_endpoint, methods=["PUT"],
                include_in_schema=False,
            )

    # Profile-scoped initiation: POST /auditoriums/{room}/profiles/{profile_id}/...
    profile_collections = (
        "sweep-diagnostics", "sweep-diagnoses", "sweep-diagnostic",
        "sweep-checks", "sweep-check", "sweep-impact", "sweep-impacts",
        "sweep-influence", "sweep-reviews", "sweep-analysis",
        "sweep-flip-analysis", "diagnostics", "leave-one-out",
        "flipped-zones", "verdict-flips",
    )

    def profile_submit(
        room: str,
        profile_id: int,
        background_tasks: BackgroundTasks,
        body: DiagnosisRequest | None = None,
        idem_header: str | None = Header(default=None, alias="Idempotency-Key"),
        member=Depends(allow("admin", "operator")),
    ):
        # Force the profile pin regardless of body aliases.
        if body is None:
            body = DiagnosisRequest(profile_id=profile_id)
        else:
            body.profile_id = profile_id
        return submit_endpoint(
            room=room,
            background_tasks=background_tasks,
            body=body,
            revision=None,
            profile_id=profile_id,
            idempotency_key=None,
            idem_header=idem_header,
            idem_header_alt=None,
            member=member,
        )

    profile_collection_names = tuple(dict.fromkeys(
        [*profile_collections, *(n.replace("-", "_") for n in profile_collections)]
    ))
    for name in profile_collection_names:
        path = f"/{{room}}/profiles/{{profile_id}}/{name}"
        router.add_api_route(
            path, profile_submit, methods=["POST"], include_in_schema=False,
        )
        router.add_api_route(
            f"{path}/{{diagnosis_id}}", detail_endpoint, methods=["GET"],
            include_in_schema=False,
        )

    # Auditorium-scoped job retry aliases:
    # POST /auditoriums/{room}/jobs/{job_or_diagnosis}/retry|resume
    def nested_job_retry(
        room: str,
        diagnosis_id: int,
        _member=Depends(allow("admin", "operator")),
    ):
        with transaction() as conn:
            # resume_by_room also marks the linked job succeeded.
            return sd.resume_by_room(conn, room, diagnosis_id)

    for action in ("retry", "resume", "rerun", "continue", "run"):
        router.add_api_route(
            f"/{{room}}/jobs/{{diagnosis_id}}/{action}",
            nested_job_retry, methods=["POST"], include_in_schema=False,
        )

    # Reading-cursor initiation:
    # POST /auditoriums/{room}/readings/{reading_id}/sweep-diagnostics
    def reading_submit(
        room: str,
        reading_id: int,
        background_tasks: BackgroundTasks,
        idem_header: str | None = Header(default=None, alias="Idempotency-Key"),
        member=Depends(allow("admin", "operator")),
    ):
        body = DiagnosisRequest(last_reading=reading_id)
        return submit_endpoint(
            room=room,
            background_tasks=background_tasks,
            body=body,
            revision=None,
            profile_id=None,
            idempotency_key=None,
            idem_header=idem_header,
            idem_header_alt=None,
            member=member,
        )

    for name in ("sweep-diagnostics", "sweep-checks", "diagnostics", "sweep-impact"):
        router.add_api_route(
            f"/{{room}}/readings/{{reading_id}}/{name}",
            reading_submit, methods=["POST"], include_in_schema=False,
        )

    # A couple of alternative nested shapes (the generic
    # /{room}/diagnostics/{id} route is already registered above).
    alt_item_paths = (
        "/{room}/sweeps/diagnostics/{diagnosis_id}",
        "/{room}/diagnostics/sweeps/{diagnosis_id}",
        "/{room}/sweep/{diagnosis_id}",
    )
    for path in alt_item_paths:
        router.add_api_route(path, detail_endpoint, methods=["GET"],
                            include_in_schema=False)
        for action in ACTION_NAMES:
            router.add_api_route(f"{path}/{action}", resume_endpoint,
                                 methods=["POST"], include_in_schema=False)

    # Top-level aliases without the auditorium nesting.
    top_paths = (
        "/sweep-diagnostics/{diagnosis_id}",
        "/sweep-diagnoses/{diagnosis_id}",
        "/sweep-diagnostic/{diagnosis_id}",
        "/sweep-checks/{diagnosis_id}",
        "/sweep-impact/{diagnosis_id}",
        "/sweep-impacts/{diagnosis_id}",
        "/sweep-reviews/{diagnosis_id}",
        "/sweep-investigations/{diagnosis_id}",
        "/leave-one-out/{diagnosis_id}",
        "/flip-checks/{diagnosis_id}",
        "/diagnostics/{diagnosis_id}",
        "/diagnoses/{diagnosis_id}",
    )
    top_path_names = tuple(dict.fromkeys(
        [*top_paths, *(p.replace("-", "_") for p in top_paths)]
    ))
    for path in top_path_names:
        top_router.add_api_route(path, top_detail_endpoint, methods=["GET"],
                                 include_in_schema=False)
        for action in ("resume", "retry", "rerun", "run", "continue"):
            top_router.add_api_route(f"{path}/{action}", top_resume_endpoint,
                                     methods=["POST"], include_in_schema=False)

    # Top-level collections accepting {"room": ...} in the body/query.
    top_collections = (
        "/sweep-diagnostics", "/sweep-diagnoses", "/sweep-checks",
        "/sweep-impact", "/sweep-reviews", "/leave-one-out", "/diagnostics",
    )
    top_collection_names = tuple(dict.fromkeys(
        [*top_collections, *(p.replace("-", "_") for p in top_collections)]
    ))
    for collection in top_collection_names:
        top_router.add_api_route(
            collection, top_submit_endpoint, methods=["POST"],
            include_in_schema=False,
        )


_register()
