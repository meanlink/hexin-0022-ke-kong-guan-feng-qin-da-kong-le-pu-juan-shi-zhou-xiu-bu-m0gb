from core.errors import DomainError

from domain import roll_archive

ANCHOR_FIELDS = "id, beat_ms, scan_mm, source"


def readings(conn, roll_id):
    return conn.execute(
        f"SELECT {ANCHOR_FIELDS} FROM timing_anchors "
        "WHERE roll_id=%s AND withdrawn_at IS NULL ORDER BY beat_ms",
        (roll_id,),
    ).fetchall()


def snapshot(conn, calibration_id, roll_id):
    rows = readings(conn, roll_id)
    with conn.cursor() as batch:
        batch.executemany(
            "INSERT INTO calibration_anchor_snapshots"
            "(calibration_id, anchor_id, beat_ms, scan_mm, source, ordinal) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            [
                (calibration_id, row["id"], row["beat_ms"], row["scan_mm"], row["source"], ordinal)
                for ordinal, row in enumerate(rows)
            ],
        )
    return rows


def snapshot_readings(conn, calibration_id):
    return conn.execute(
        "SELECT anchor_id AS id, beat_ms, scan_mm, source "
        "FROM calibration_anchor_snapshots WHERE calibration_id=%s ORDER BY ordinal",
        (calibration_id,),
    ).fetchall()


def record(conn, roll_id, anchor):
    roll = roll_archive.lock_open(conn, roll_id)
    if anchor.beat_ms > roll["duration_ms"] or anchor.scan_mm > roll["stock_length_mm"]:
        raise DomainError(422, "Anchor must be on the score and within the paper roll")
    if conn.execute(
        "SELECT count(*) AS n FROM timing_anchors WHERE roll_id=%s AND withdrawn_at IS NULL",
        (roll_id,),
    ).fetchone()["n"] >= 2048:
        raise DomainError(409, "This roll already has 2048 timing anchors")
    result = conn.execute(
        "INSERT INTO timing_anchors(roll_id, beat_ms, scan_mm, source) "
        "VALUES (%s, %s, %s, %s) RETURNING id, beat_ms, scan_mm, source",
        (roll_id, anchor.beat_ms, anchor.scan_mm, anchor.source),
    ).fetchone()
    return {**result, "revision": roll_archive.bump_revision(conn, roll_id)}


def withdraw(conn, roll_id, anchor_id):
    # 拟合排队或运算期间技师照常撤回：只做软删除并推进测绘版本，
    # 已受理的拟合单保留快照，不受此处撤回影响。
    roll_archive.lock_open(conn, roll_id)
    result = conn.execute(
        "UPDATE timing_anchors SET withdrawn_at=now() "
        "WHERE roll_id=%s AND id=%s AND withdrawn_at IS NULL "
        "RETURNING id, beat_ms, scan_mm, source, withdrawn_at",
        (roll_id, anchor_id),
    ).fetchone()
    if result is None:
        raise DomainError(404, "Timing anchor not found on this roll")
    return {**result, "revision": roll_archive.bump_revision(conn, roll_id)}
