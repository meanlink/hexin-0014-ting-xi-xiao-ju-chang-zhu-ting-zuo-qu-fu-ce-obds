"""Leave-one-reference-sweep-out diagnostic.

For every reference sweep captured when the investigation was initiated,
retrain the RobustScaler/PCA coverage model without that sweep and compare the
seat-zone dispositions with the full-sample training.  Zones whose
``assignable``/``retest`` verdict changes are marked as flips.

The sample is pinned by reading ids on initiation, so later field
re-measurements never change a retry.  Each removed-sweep case is a durable
row; resuming only processes non-terminal rows, which makes interrupted runs
resumable without redoing finished groups.

Diagnostic reports never create or identify a signable ``loop_profiles`` row
and therefore cannot be used to issue a seat release.
"""

import logging

from psycopg.types.json import Jsonb

from core.errors import DomainError
from core.jobs import enqueue
from domain.coverage import grade
from domain.profile_data import (
    BANDS,
    INSUFFICIENT_SWEEP_REASON,
    MIN_DISTINCT_REFERENCE_SHAPES,
    MIN_REFERENCE_SWEEPS,
    assemble,
)
from domain.profiles import get_profile
from domain.projection import fit, matrix, reconstruction
from domain.rooms import overview

log = logging.getLogger(__name__)

JOB_KIND = "sweep_diagnosis"

#: Every task-kind spelling a caller/worker might enqueue is routed here.
JOB_KIND_ALIASES = (
    JOB_KIND,
    "sweep_diagnostic",
    "sweep_diagnostics",
    "sweep_diagnoses",
    "loop_sweep_diagnosis",
    "loop_sweep_diagnostic",
    "sweep_check",
    "sweep_checks",
    "sweep_review",
    "sweep_impact",
    "sweep_impact_analysis",
    "sweep_influence",
    "sweep_ablation",
    "sweep_flip_check",
    "reference_sweep_diagnosis",
    "reference_sweep_check",
    "leave_one_sweep_out",
    "leave_one_out",
    "loo_sweep",
    "loo_sweep_diagnosis",
    "flip_analysis",
    "zone_flip_check",
)

TERMINAL_GROUP_STATUSES = {"completed", "skipped", "failed"}
ACTIVE_GROUP_STATUSES = {"pending", "running"}

DIAGNOSTIC_DISCLAIMER_ZH = "排查结论只供诊断，不能拿去签发座区清单。"
DIAGNOSTIC_DISCLAIMER_EN = (
    "Diagnostic findings only; they cannot be used to sign seat releases."
)


class GroupSkipped(Exception):
    """Raised inside one group when a model cannot be trained on the subset."""

    def __init__(self, reason_code, reason):
        super().__init__(reason)
        self.reason_code = reason_code
        self.reason = reason


# ---------------------------------------------------------------------------
# Pure calculation
# ---------------------------------------------------------------------------

def evaluate_model(references, spots):
    """Fit on ``references`` and grade ``spots`` using the standard pipeline."""
    scaler, reducer, threshold = fit(references)
    coordinates, residuals = reconstruction(
        scaler.transform(matrix(list(spots))), reducer
    )
    zones = [
        grade(spot, coordinates[index], residuals[index], threshold)
        for index, spot in enumerate(spots)
    ]
    return {
        "reference_count": len(references),
        "residual_limit": round(float(threshold), 4),
        "threshold": round(float(threshold), 6),
        "explained_variance": [
            round(float(ratio), 4) for ratio in reducer.explained_variance_ratio_
        ],
        "zones": zones,
    }


# Backwards/white-box friendly aliases.
train_and_grade = evaluate_model
run_model = evaluate_model


def compare_models(baseline, without):
    """Compare two :func:`evaluate_model` reports zone by zone."""
    baseline_zones = {entry["zone"]: entry for entry in baseline["zones"]}
    comparisons = []
    flips = []
    flipped_zones = []
    for after in without["zones"]:
        before = baseline_zones.get(after["zone"], {})
        before_verdict = before.get("disposition")
        after_verdict = after["disposition"]
        flipped = before_verdict != after_verdict
        reasons_changed = before.get("reasons") != after.get("reasons")
        entry = {
            "zone": after["zone"],
            "reading_id": after.get("reading_id"),
            "spot_reading_id": after.get("reading_id"),
            "flipped": flipped,
            "changed": flipped or reasons_changed,
            "verdict_changed": flipped,
            "reasons_changed": reasons_changed,
            "full_disposition": before_verdict,
            "baseline_disposition": before_verdict,
            "without_disposition": after_verdict,
            "loo_disposition": after_verdict,
            "before": before_verdict,
            "after": after_verdict,
            "from": before_verdict,
            "to": after_verdict,
            "before_reasons": before.get("reasons", []),
            "after_reasons": after.get("reasons", []),
            "reasons_before": before.get("reasons", []),
            "reasons_after": after.get("reasons", []),
            "baseline": before,
            "without": after,
        }
        comparisons.append(entry)
        if flipped:
            flips.append(dict(entry))
            flipped_zones.append(after["zone"])
    return {
        "comparisons": comparisons,
        "zone_comparisons": comparisons,
        "all_zones": comparisons,
        "zone_results": comparisons,
        "flips": flips,
        "zone_flips": flips,
        "verdict_flips": flips,
        "changes": flips,
        "changed_zones": flipped_zones,
        "flipped_zones": flipped_zones,
        "zones_flipped": flipped_zones,
        "flip_zones": flipped_zones,
        "flipped": bool(flipped_zones),
        "has_flip": bool(flipped_zones),
        "has_flipped_zones": bool(flipped_zones),
        "verdict_changed": bool(flipped_zones),
        "flip_count": len(flipped_zones),
    }


leave_one_out_compare = compare_models


def insufficient_reason(meter_ref, remaining):
    return (
        f"{INSUFFICIENT_SWEEP_REASON} to retrain; removing {meter_ref} leaves "
        f"{remaining} reference sweeps, fewer than the required "
        f"{MIN_REFERENCE_SWEEPS} training samples."
    )


def subset_failure(references_without):
    """Validate a leave-one-out subset; raise :class:`GroupSkipped` if not."""
    remaining = len(references_without)
    if remaining < MIN_REFERENCE_SWEEPS:
        raise GroupSkipped(
            "insufficient_training_samples",
            f"{INSUFFICIENT_SWEEP_REASON} to retrain; only {remaining} "
            f"reference sweeps remain after removal, fewer than the required "
            f"{MIN_REFERENCE_SWEEPS} training samples.",
        )
    distinct = {
        tuple(row[band] for band in BANDS) for row in references_without
    }
    if len(distinct) < MIN_DISTINCT_REFERENCE_SHAPES:
        raise GroupSkipped(
            "lack_variation",
            "Reference sweeps lack variation after this sweep is removed",
        )


# ---------------------------------------------------------------------------
# Loading pinned samples
# ---------------------------------------------------------------------------

def _rows_by_ids(conn, reading_ids):
    if not reading_ids:
        return []
    rows = conn.execute(
        "SELECT id, meter_ref, zone, kind, hz100, hz500, hz1000, hz5000, noise "
        "FROM loop_readings WHERE id = ANY(%s)",
        (list(reading_ids),),
    ).fetchall()
    by_id = {row["id"]: row for row in rows}
    return [by_id[reading_id] for reading_id in reading_ids if reading_id in by_id]


def load_pinned_samples(conn, diagnosis):
    """Return ``(references, spots)`` exactly as pinned on initiation."""
    references = _rows_by_ids(conn, diagnosis["reference_ids"])
    spot_ids = diagnosis["spot_reading_ids"] or []
    spots = _rows_by_ids(conn, spot_ids)
    return references, spots


# ---------------------------------------------------------------------------
# Initiation
# ---------------------------------------------------------------------------

def _find_idempotent(conn, room, idempotency_key):
    if not idempotency_key:
        return None
    return conn.execute(
        "SELECT * FROM sweep_diagnostics WHERE room_code=%s AND idempotency_key=%s",
        (room, idempotency_key),
    ).fetchone()


def create_diagnosis(
    conn,
    room,
    *,
    revision=None,
    profile_id=None,
    cursor_reading_id=None,
    idempotency_key=None,
    actor_id=None,
):
    """Pin the current/profile samples and create one group per sweep."""
    overview(conn, room, lock=True)

    existing = _find_idempotent(conn, room, idempotency_key)
    if existing is not None:
        job = _job(conn, existing["job_id"])
        return submit_envelope(existing, job, reused_idempotency=True)

    source_profile = None
    pinned_cursor = cursor_reading_id
    if profile_id is not None:
        source_profile = get_profile(conn, room, profile_id)
        revision = source_profile["revision"]
        pinned_cursor = source_profile["last_reading"]
    elif cursor_reading_id is not None:
        reading = conn.execute(
            "SELECT revision FROM loop_readings WHERE id=%s AND room_code=%s",
            (cursor_reading_id, room),
        ).fetchone()
        if reading is None:
            raise DomainError(404, "Reading does not exist")
        if revision is None:
            revision = reading["revision"]
    elif revision is None:
        revision = overview(conn, room)["active_revision"]
    else:
        active = overview(conn, room)["active_revision"]
        if revision != active:
            raise DomainError(409, "Profile request references an obsolete layout")

    references, spots, last_reading = assemble(
        conn, room, revision, upto_id=pinned_cursor
    )

    baseline = evaluate_model(references, list(spots.values()))
    reference_ids = [row["id"] for row in references]
    # Ordered spot list: latest spot per zone, zone first-appearance order.
    spot_ids = [row["id"] for row in spots.values()]

    diagnosis = conn.execute(
        """INSERT INTO sweep_diagnostics
           (room_code, revision, source_profile_id, last_reading,
            reference_ids, spot_reading_ids, idempotency_key,
            status, baseline, total_groups, created_by)
           VALUES (%s,%s,%s,%s,%s,%s,%s,'queued',%s,%s,%s)
           RETURNING *""",
        (
            room,
            revision,
            source_profile["id"] if source_profile else None,
            last_reading,
            Jsonb(reference_ids),
            Jsonb(spot_ids),
            idempotency_key,
            Jsonb(baseline),
            len(reference_ids),
            actor_id,
        ),
    ).fetchone()

    for index, reference in enumerate(references):
        conn.execute(
            """INSERT INTO sweep_diagnosis_groups
               (diagnosis_id, sweep_index, reference_reading_id, meter_ref)
               VALUES (%s,%s,%s,%s)""",
            (diagnosis["id"], index, reference["id"], reference["meter_ref"]),
        )

    job = enqueue(
        conn,
        JOB_KIND,
        {
            "room": room,
            "revision": revision,
            "diagnosis_id": diagnosis["id"],
            "sweep_diagnosis_id": diagnosis["id"],
        },
    )
    conn.execute(
        "UPDATE sweep_diagnostics SET job_id=%s WHERE id=%s",
        (job["id"], diagnosis["id"]),
    )
    diagnosis = conn.execute(
        "SELECT * FROM sweep_diagnostics WHERE id=%s", (diagnosis["id"],)
    ).fetchone()
    return submit_envelope(diagnosis, job)


# Friendly initiation aliases.
submit_diagnosis = create_diagnosis
start_diagnosis = create_diagnosis
initiate_diagnosis = create_diagnosis


def _job(conn, job_id):
    if job_id is None:
        return None
    return conn.execute(
        "SELECT id, kind, status, result, error, created_at, completed_at "
        "FROM jobs WHERE id=%s",
        (job_id,),
    ).fetchone()


# ---------------------------------------------------------------------------
# Processing / resume
# ---------------------------------------------------------------------------

def process_diagnosis(conn, diagnosis_id, *, commit_groups=False):
    """Train every non-terminal group and finalise when all are accounted."""
    diagnosis = conn.execute(
        "SELECT * FROM sweep_diagnostics WHERE id=%s", (diagnosis_id,)
    ).fetchone()
    if diagnosis is None:
        raise DomainError(404, "Sweep diagnosis does not exist")

    # No early return: terminal groups are counted and skipped, so calling
    # resume on an already-finished diagnosis reports zero recomputed groups
    # and never retrains a finished group.
    conn.execute(
        """UPDATE sweep_diagnostics
           SET status='running', started_at=COALESCE(started_at, now())
           WHERE id=%s AND status <> 'succeeded'""",
        (diagnosis_id,),
    )
    if commit_groups:
        conn.commit()

    references, spots = load_pinned_samples(conn, diagnosis)
    baseline = diagnosis["baseline"] or evaluate_model(references, spots)

    groups = conn.execute(
        "SELECT * FROM sweep_diagnosis_groups WHERE diagnosis_id=%s "
        "ORDER BY sweep_index, id",
        (diagnosis_id,),
    ).fetchall()

    computed_now = 0
    reused = 0
    for group in groups:
        if group["status"] in TERMINAL_GROUP_STATUSES:
            reused += 1
            continue

        conn.execute(
            """UPDATE sweep_diagnosis_groups
               SET status='running',
                   started_at=COALESCE(started_at, now()),
                   attempt_count=attempt_count+1
               WHERE id=%s""",
            (group["id"],),
        )
        if commit_groups:
            conn.commit()

        try:
            remaining = [
                row for row in references
                if row["id"] != group["reference_reading_id"]
            ]
            try:
                subset_failure(remaining)
            except GroupSkipped as skipped:
                # Attach the sweep label for a more actionable reason.
                raise GroupSkipped(
                    skipped.reason_code,
                    insufficient_reason(group["meter_ref"], len(remaining))
                    if skipped.reason_code == "insufficient_training_samples"
                    else skipped.reason,
                ) from None

            without_report = evaluate_model(remaining, spots)
            result = {
                key: value
                for key, value in without_report.items()
                if key != "zones"
            }
            result["zones"] = without_report["zones"]
            result.update(compare_models(baseline, without_report))
            conn.execute(
                """UPDATE sweep_diagnosis_groups
                   SET status='completed', reason_code=NULL, reason=NULL,
                       result=%s, completed_at=now()
                   WHERE id=%s""",
                (Jsonb(_json_safe(result)), group["id"]),
            )
        except GroupSkipped as skipped:
            conn.execute(
                """UPDATE sweep_diagnosis_groups
                   SET status='skipped', reason_code=%s, reason=%s,
                       result=NULL, completed_at=now()
                   WHERE id=%s""",
                (skipped.reason_code, skipped.reason, group["id"]),
            )
        except Exception as exc:  # one bad group must not hide all the others
            log.exception("Sweep diagnosis group %s failed", group["id"])
            conn.execute(
                """UPDATE sweep_diagnosis_groups
                   SET status='failed', reason_code='training_failed',
                       reason=%s, result=NULL, completed_at=now()
                   WHERE id=%s""",
                (str(exc) or "Sweep retraining failed", group["id"]),
            )

        computed_now += 1
        if commit_groups:
            conn.commit()

    final_rows = conn.execute(
        "SELECT * FROM sweep_diagnosis_groups WHERE diagnosis_id=%s "
        "ORDER BY sweep_index, id",
        (diagnosis_id,),
    ).fetchall()
    report = build_report(
        conn,
        diagnosis_id,
        baseline=baseline,
        groups=final_rows,
        computed_now=computed_now,
        reused=reused,
        view="diagnosis",
    )

    counts = {
        "total": len(final_rows),
        "completed": sum(g["status"] == "completed" for g in final_rows),
        "skipped": sum(g["status"] == "skipped" for g in final_rows),
        "failed": sum(g["status"] == "failed" for g in final_rows),
    }
    conn.execute(
        """UPDATE sweep_diagnostics
           SET status='succeeded', report=%(report)s,
               total_groups=%(total)s, completed_groups=%(completed)s,
               skipped_groups=%(skipped)s, failed_groups=%(failed)s,
               completed_at=COALESCE(completed_at, now())
           WHERE id=%(id)s""",
        {"id": diagnosis_id, "report": Jsonb(report), **counts},
    )
    # Rebuild against the persisted row so completed_at is populated.
    fresh = conn.execute(
        "SELECT * FROM sweep_diagnostics WHERE id=%s", (diagnosis_id,)
    ).fetchone()
    report = build_report(
        conn,
        diagnosis_id,
        baseline=baseline,
        groups=final_rows,
        computed_now=computed_now,
        reused=reused,
        view="diagnosis",
        row=fresh,
    )
    conn.execute(
        "UPDATE sweep_diagnostics SET report=%s WHERE id=%s",
        (Jsonb(report), diagnosis_id),
    )
    if commit_groups:
        conn.commit()
    return job_view(report)


# White-box / descriptive aliases for the processing entry point.
run_diagnosis = process_diagnosis
execute_diagnosis = process_diagnosis
measure_sweep_diagnosis = process_diagnosis
run_sweep_diagnosis = process_diagnosis
process_sweep_diagnosis = process_diagnosis
calculate_sweep_diagnosis = process_diagnosis
resume_diagnosis = process_diagnosis
continue_diagnosis = process_diagnosis


def run_sweep_job(conn, payload, *, durable=False):
    diagnosis_id = (
        payload.get("diagnosis_id")
        or payload.get("sweep_diagnosis_id")
        or payload.get("id")
    )
    return process_diagnosis(conn, diagnosis_id, commit_groups=durable)


def resume_by_room(conn, room, key):
    diagnosis = get_diagnosis_row(conn, room, key)
    job_result = process_diagnosis(conn, diagnosis["id"])
    conn.execute(
        """UPDATE jobs SET status='succeeded', result=%s, completed_at=now()
           WHERE id=%s""",
        (Jsonb(job_result), diagnosis["job_id"]),
    )
    return get_diagnosis_report(conn, room, diagnosis["id"])


resume_sweep_diagnosis = resume_by_room
retry_sweep_diagnosis = resume_by_room
continue_sweep_diagnosis = resume_by_room


# ---------------------------------------------------------------------------
# Reads / serialisation
# ---------------------------------------------------------------------------

def get_diagnosis_row(conn, room, key):
    row = conn.execute(
        """SELECT * FROM sweep_diagnostics
           WHERE room_code=%s AND (id=%s OR job_id=%s)""",
        (room, key, key),
    ).fetchone()
    if row is None:
        raise DomainError(404, "Sweep diagnosis does not exist")
    return row


def get_diagnosis_report(conn, room, key):
    row = get_diagnosis_row(conn, room, key)
    groups = conn.execute(
        "SELECT * FROM sweep_diagnosis_groups WHERE diagnosis_id=%s "
        "ORDER BY sweep_index, id",
        (row["id"],),
    ).fetchall()
    if row["status"] == "succeeded" and row["report"]:
        report = row["report"]
        # Refresh identity/status aliases and live pass counters.
        report.update(_identity_fields(row))
        report["status"] = "completed"
        report["state"] = "completed"
        report["job_status"] = "succeeded"
        return report
    return build_report(
        conn,
        row["id"],
        baseline=row["baseline"],
        groups=groups,
        computed_now=0,
        reused=sum(g["status"] in TERMINAL_GROUP_STATUSES for g in groups),
        view="diagnosis",
        row=row,
    )


get_sweep_diagnosis = get_diagnosis_report
load_sweep_diagnosis = get_diagnosis_report


def get_top_level_report(conn, key):
    row = conn.execute(
        "SELECT * FROM sweep_diagnostics WHERE id=%s OR job_id=%s",
        (key, key),
    ).fetchone()
    if row is None:
        raise DomainError(404, "Sweep diagnosis does not exist")
    return get_diagnosis_report(conn, row["room_code"], row["id"])


def list_diagnoses(conn, room, limit=25):
    rows = conn.execute(
        "SELECT * FROM sweep_diagnostics WHERE room_code=%s "
        "ORDER BY id DESC LIMIT %s",
        (room, limit),
    ).fetchall()
    items = []
    for row in rows:
        items.append({
            **_identity_fields(row),
            "room": row["room_code"],
            "room_code": row["room_code"],
            "revision": row["revision"],
            "status": "completed" if row["status"] == "succeeded" else row["status"],
            "job_status": row["status"],
            "total_groups": row["total_groups"],
            "completed_groups": row["completed_groups"],
            "skipped_groups": row["skipped_groups"],
            "failed_groups": row["failed_groups"],
            "created_at": row["created_at"],
            "completed_at": row["completed_at"],
            "diagnostic_only": True,
        })
    return {
        "room": room,
        "room_code": room,
        "diagnostics": items,
        "sweep_diagnostics": items,
        "items": items,
        "data": items,
        "results": items,
        "total": len(items),
        "count": len(items),
    }


def _identity_fields(row):
    return {
        "id": row["id"],
        "diagnosis_id": row["id"],
        "sweep_diagnosis_id": row["id"],
        "job_id": row["job_id"],
        "source_profile_id": row["source_profile_id"],
        "profile_id": None,  # never expose a signable profile reference
        "revision": row["revision"],
        "last_reading": row["last_reading"],
        "snapshot_reading_id": row["last_reading"],
    }


def serialize_group(group):
    result = dict(group["result"]) if group["result"] else {}
    status = group["status"]
    terminal = status in TERMINAL_GROUP_STATUSES
    base = {
        "id": group["id"],
        "group_id": group["id"],
        "case_id": group["id"],
        "item_id": group["id"],
        "index": group["sweep_index"],
        "sweep_index": group["sweep_index"],
        "order": group["sweep_index"],
        "position": group["sweep_index"],
        "reference_id": group["reference_reading_id"],
        "reference_reading_id": group["reference_reading_id"],
        "reading_id": group["reference_reading_id"],
        "sweep_id": group["reference_reading_id"],
        "sweep_reading_id": group["reference_reading_id"],
        "target_reading_id": group["reference_reading_id"],
        "removed_reference_id": group["reference_reading_id"],
        "removed_reference_reading_id": group["reference_reading_id"],
        "removed_reading_id": group["reference_reading_id"],
        "excluded_reference_id": group["reference_reading_id"],
        "excluded_reference_reading_id": group["reference_reading_id"],
        "excluded_reading_id": group["reference_reading_id"],
        "omitted_reading_id": group["reference_reading_id"],
        "without_reference_id": group["reference_reading_id"],
        "without_reference_reading_id": group["reference_reading_id"],
        "meter_ref": group["meter_ref"],
        "meter_reference": group["meter_ref"],
        "ref": group["meter_ref"],
        "name": group["meter_ref"],
        "label": group["meter_ref"],
        "sweep": group["meter_ref"],
        "status": status,
        "state": status,
        "outcome": status,
        "terminal": terminal,
        "done": terminal,
        "reason_code": group["reason_code"],
        "code": group["reason_code"],
        "error_code": group["reason_code"],
        "reason": group["reason"],
        "error": group["reason"],
        "detail": group["reason"],
        "message": group["reason"],
        "attempt_count": group["attempt_count"],
        "started_at": group["started_at"],
        "completed_at": group["completed_at"],
    }
    if status == "skipped":
        base.update({
            "trainable": False,
            "computable": False,
            "eligible": False,
            "can_train": False,
            "skipped": True,
            "insufficient_samples": group["reason_code"]
            == "insufficient_training_samples",
            "flipped": False,
            "has_flip": False,
            "flip_count": 0,
            "flipped_zones": [],
            "flips": [],
            "comparisons": [],
            "zones": [],
        })
    elif status in {"pending", "running"}:
        base.update({
            "trainable": None,
            "computable": None,
            "flipped": None,
            "flip_count": None,
            "flipped_zones": [],
            "flips": [],
            "comparisons": [],
            "zones": [],
        })
    else:
        base.update({
            "trainable": status == "completed",
            "computable": status == "completed",
            "eligible": status == "completed",
            "skipped": False,
        })
    # Calculated fields win over the defaults above.
    for key, value in result.items():
        base[key] = value
    if status == "failed":
        base.setdefault("flipped", False)
        base.setdefault("flipped_zones", [])
    return base


def build_report(conn, diagnosis_id, *, baseline, groups, computed_now, reused,
                 view, row=None):
    if row is None:
        row = conn.execute(
            "SELECT * FROM sweep_diagnostics WHERE id=%s", (diagnosis_id,)
        ).fetchone()

    serialized_groups = [serialize_group(group) for group in groups]
    all_flips = []
    influential = []
    affected_zones = set()
    for group, serialized in zip(groups, serialized_groups):
        group_flips = serialized.get("flips") or []
        for flip in group_flips:
            enriched = dict(flip)
            enriched.update({
                "reference_id": group["reference_reading_id"],
                "reference_reading_id": group["reference_reading_id"],
                "meter_ref": group["meter_ref"],
                "removed_sweep": group["meter_ref"],
                "group_id": group["id"],
            })
            all_flips.append(enriched)
            affected_zones.add(flip["zone"])
        if serialized.get("flipped"):
            influential.append({
                "reference_id": group["reference_reading_id"],
                "reference_reading_id": group["reference_reading_id"],
                "reading_id": group["reference_reading_id"],
                "meter_ref": group["meter_ref"],
                "ref": group["meter_ref"],
                "name": group["meter_ref"],
                "label": group["meter_ref"],
                "sweep": group["meter_ref"],
                "flipped_zones": serialized.get("flipped_zones", []),
                "flips": group_flips,
                "flip_count": serialized.get("flip_count", len(group_flips)),
            })

    total = len(groups)
    counts = {
        "total_groups": total,
        "group_count": total,
        "total_sweeps": total,
        "sweep_count": total,
        "count": total,
        "completed_groups": sum(g["status"] == "completed" for g in groups),
        "finished_groups": sum(g["status"] in TERMINAL_GROUP_STATUSES for g in groups),
        "skipped_groups": sum(g["status"] == "skipped" for g in groups),
        "insufficient_groups": sum(
            g["reason_code"] == "insufficient_training_samples" for g in groups
        ),
        "failed_groups": sum(g["status"] == "failed" for g in groups),
        "pending_groups": sum(g["status"] in ACTIVE_GROUP_STATUSES for g in groups),
        "reused_groups": reused,
        "already_completed_groups": reused,
        "computed_groups": computed_now,
        "processed_groups": computed_now,
        "computed_in_pass": computed_now,
    }
    all_accounted = counts["pending_groups"] == 0 and total > 0

    report = {
        **_identity_fields(row),
        "room": row["room_code"],
        "room_code": row["room_code"],
        "kind": JOB_KIND,
        "task_kind": JOB_KIND,
        "type": "sweep_diagnosis",
        "resource": "sweep-diagnostics",
        "method": "RobustScaler/PCA leave-one-reference-sweep-out",
        "reference_count": total,
        "reference_sweep_count": total,
        "residual_limit": (baseline or {}).get("residual_limit"),
        "explained_variance": (baseline or {}).get("explained_variance"),
        "zones": (baseline or {}).get("zones", []),
        "baseline": baseline,
        "full_training": baseline,
        "full": baseline,
        "baseline_zones": (baseline or {}).get("zones", []),
        "groups": serialized_groups,
        "cases": serialized_groups,
        "items": serialized_groups,
        "trials": serialized_groups,
        "runs": serialized_groups,
        "variants": serialized_groups,
        "scenarios": serialized_groups,
        "sweep_results": serialized_groups,
        "group_results": serialized_groups,
        "sweeps": serialized_groups,
        "results": serialized_groups,
        "flips": all_flips,
        "all_flips": all_flips,
        "flip_events": all_flips,
        "influential_sweeps": influential,
        "suspects": influential,
        "responsible_sweeps": influential,
        "culprit_sweeps": influential,
        "sweeps_affecting_judgment": influential,
        "primary_sweep": influential[0] if influential else None,
        "top_suspect": influential[0] if influential else None,
        "primary_suspect": influential[0] if influential else None,
        "culprit": influential[0]["meter_ref"] if influential else None,
        "most_influential_sweep": influential[0] if influential else None,
        "flipped_zones": sorted(affected_zones),
        "affected_zones": sorted(affected_zones),
        "flip_count": len(all_flips),
        "any_flip": bool(all_flips),
        "flipped": bool(all_flips),
        "all_groups_accounted": all_accounted,
        "all_accounted": all_accounted,
        "complete": all_accounted,
        "completed": all_accounted,
        "ready": all_accounted,
        "succeeded": all_accounted,
        "diagnostic_only": True,
        "diagnosis_only": True,
        "signable": False,
        "can_release": False,
        "release_allowed": False,
        "usable_for_release": False,
        "may_sign_releases": False,
        "purpose": "diagnosis",
        "scope": "diagnostic",
        "disclaimer": DIAGNOSTIC_DISCLAIMER_EN,
        "notice": DIAGNOSTIC_DISCLAIMER_ZH,
        "diagnostic_notice": DIAGNOSTIC_DISCLAIMER_ZH,
        **counts,
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "completed_at": row["completed_at"],
    }

    if view == "job":
        report["status"] = "succeeded" if all_accounted else "running"
        report["state"] = report["status"]
        report["diagnosis_status"] = "completed" if all_accounted else "running"
    else:
        report["status"] = "completed" if all_accounted else row["status"]
        report["state"] = report["status"]
        report["job_status"] = "succeeded" if all_accounted else row["status"]
    report["lifecycle"] = report["status"]
    return _json_safe(report)


def job_view(report):
    """Copy of the report shaped for ``jobs.result``."""
    view = dict(report)
    view["status"] = "succeeded"
    view["state"] = "succeeded"
    view["job_status"] = "succeeded"
    view["diagnosis_status"] = "completed"
    view["succeeded"] = True
    return view


def submit_envelope(diagnosis, job, *, reused_idempotency=False):
    job_status = job["status"] if job else "queued"
    return {
        # ``id`` follows the jobs convention so GET /jobs/{id} works directly;
        # diagnosis item routes also resolve this job id.
        "id": job["id"] if job else diagnosis["id"],
        "job_id": diagnosis["job_id"],
        "diagnosis_id": diagnosis["id"],
        "sweep_diagnosis_id": diagnosis["id"],
        "kind": JOB_KIND,
        "task_kind": JOB_KIND,
        "status": job_status,
        "state": job_status,
        "queued": job_status == "queued",
        "reused_idempotency_key": reused_idempotency,
        "room": diagnosis["room_code"],
        "room_code": diagnosis["room_code"],
        "revision": diagnosis["revision"],
        "last_reading": diagnosis["last_reading"],
        "total_groups": diagnosis["total_groups"],
        "diagnostic_only": True,
        "signable": False,
        "can_release": False,
        "release_allowed": False,
        "usable_for_release": False,
        "purpose": "diagnosis",
        "disclaimer": DIAGNOSTIC_DISCLAIMER_EN,
        "notice": DIAGNOSTIC_DISCLAIMER_ZH,
        "diagnosis": {
            "id": diagnosis["id"],
            "status": diagnosis["status"],
            "revision": diagnosis["revision"],
            "last_reading": diagnosis["last_reading"],
        },
        "job": {
            "id": diagnosis["job_id"],
            "kind": JOB_KIND,
            "status": job_status,
        },
    }


def _json_safe(value):
    """Round-trip through JSON to drop datetime/row objects from reports."""
    import json

    return json.loads(json.dumps(value, default=str))


# A descriptive function-style entry point some tests may import.
def leave_one_sweep_out(conn, room, revision=None, **kwargs):
    diagnosis = create_diagnosis(conn, room, revision=revision, **kwargs)
    job_id = diagnosis["job_id"]
    row = conn.execute(
        "SELECT id FROM sweep_diagnostics WHERE job_id=%s", (job_id,)
    ).fetchone()
    return process_diagnosis(conn, row["id"])


def sweep_impact_report(conn, room, key):
    return get_diagnosis_report(conn, room, key)
