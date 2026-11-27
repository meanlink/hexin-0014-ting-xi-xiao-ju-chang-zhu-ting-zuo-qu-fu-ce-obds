from core.errors import DomainError

BANDS = ("hz100", "hz500", "hz1000", "hz5000")

#: Minimum reference sweeps required to fit the RobustScaler/PCA model.
#: The leave-one-sweep-out diagnosis applies the same rule to every subset.
MIN_REFERENCE_SWEEPS = 8
MIN_DISTINCT_REFERENCE_SHAPES = 4

INSUFFICIENT_SWEEP_REASON = (
    "At least eight reference sweeps are required on the active layout"
)


def assemble(conn, room, revision, upto_id=None):
    query = """SELECT id, meter_ref, zone, kind, hz100, hz500, hz1000, hz5000, noise
               FROM loop_readings WHERE room_code=%s AND revision=%s"""
    params = [room, revision]
    if upto_id is not None:
        query += " AND id <= %s"
        params.append(upto_id)
    query += " ORDER BY id"
    records = conn.execute(query, params).fetchall()
    references = [row for row in records if row["kind"] == "reference"]
    if len(references) < MIN_REFERENCE_SWEEPS:
        raise DomainError(409, INSUFFICIENT_SWEEP_REASON)
    if len({tuple(row[band] for band in BANDS) for row in references}) < MIN_DISTINCT_REFERENCE_SHAPES:
        raise DomainError(409, "Reference sweeps lack variation")
    spots = {row["zone"]: row for row in records if row["kind"] == "spot"}
    if not spots:
        raise DomainError(409, "No seat zone has a spot measurement on the active layout")
    return references, spots, records[-1]["id"]
