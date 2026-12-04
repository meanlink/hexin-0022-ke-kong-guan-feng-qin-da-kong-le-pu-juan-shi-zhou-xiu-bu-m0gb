from core.errors import DomainError
from core.jobs import enqueue, reset_queued

from domain import anchors, isotonic_warp, roll_archive, warp_store

TASK = "roll_fit"


def schedule(conn, roll_id):
    roll = roll_archive.lock_open(conn, roll_id)
    revision = roll["survey_revision"]
    previous = warp_store.by_revision(conn, roll_id, revision)
    if previous is not None:
        # 同一测绘版本的申请复用既有拟合单，排队/运算中的重复请求不新增单据。
        return previous
    job = enqueue(conn, TASK, {"roll_id": roll_id, "revision": revision})
    calibration = warp_store.create(conn, roll_id, revision, job["id"])
    # 受理时对当前读数拍快照；之后技师撤回锚点不影响本单，撤掉的点仍可从快照查到。
    anchors.snapshot(conn, calibration["id"], roll_id)
    return calibration


def retry(conn, calibration_id):
    calibration = warp_store.get(conn, calibration_id)
    job = conn.execute("SELECT id, status FROM jobs WHERE id=%s", (calibration["job_id"],)).fetchone()
    if job is None:
        raise DomainError(404, "Job not found")
    if job["status"] == "queued":
        raise DomainError(409, "The fitting job is already waiting in the queue")
    if calibration["state"] in {"usable", "needs_survey"}:
        raise DomainError(409, "The fitting order already has an archived result")
    # 运算中断（worker 崩溃留下 running）或失败后，用原任务、原拟合单重新入队。
    # 同一快照决定同一结果，即便旧 worker 晚些时候写完，结论也一致，不会产生第二张拟合单。
    reset_queued(conn, job["id"])
    warp_store.reset_for_retry(conn, calibration_id)
    return warp_store.get(conn, calibration_id)


def execute(conn, roll_id, revision):
    roll = roll_archive.get(conn, roll_id)
    entry = warp_store.by_revision(conn, roll_id, revision)
    if entry is None:
        raise DomainError(404, "Calibration order not found")
    calibration_id = entry["id"]
    # 始终按受理时的读数快照计算；晚出的结果照常留档，不因测绘已改动而丢弃。
    observed = anchors.snapshot_readings(conn, calibration_id)
    warp = isotonic_warp.fit(observed, roll["duration_ms"])
    warp_store.save(conn, calibration_id, len(observed), warp)
    return {
        "calibration_id": calibration_id,
        "state": "usable" if warp.issue is None else "needs_survey",
        "anchor_count": len(observed),
        "weighted_rmse_mm": warp.weighted_rmse_mm,
        "issue": warp.issue,
    }


def detail(conn, calibration_id):
    entry = warp_store.get(conn, calibration_id)
    snapshot = conn.execute(
        "SELECT s.anchor_id AS id, s.beat_ms, s.scan_mm, s.source, "
        "(a.withdrawn_at IS NOT NULL) AS withdrawn "
        "FROM calibration_anchor_snapshots s "
        "LEFT JOIN timing_anchors a ON a.id=s.anchor_id "
        "WHERE s.calibration_id=%s ORDER BY s.ordinal",
        (calibration_id,),
    ).fetchall()
    return {**entry, "knots": warp_store.knots(conn, calibration_id), "anchor_snapshot": snapshot}
