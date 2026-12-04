from core import queue_worker
from core.db import transaction
from domain import calibration as calibration_domain

from conftest import USABLE_ANCHORS, add_anchors, make_roll


def claim_and_run():
    job = queue_worker.claim_next()
    assert job is not None
    queue_worker.perform(job)
    return job


def test_snapshot_freeze_and_withdrawn_anchor_traceable(client, roles):
    headers = roles["operator"]
    roll_id = make_roll(client, headers)
    add_anchors(client, headers, roll_id, USABLE_ANCHORS)

    scheduled = client.post(f"/rolls/{roll_id}/calibrations", headers=headers)
    assert scheduled.status_code == 202
    calibration = scheduled.json()
    calibration_id = calibration["id"]
    assert calibration["revision"] == 6
    assert calibration["state"] == "queued"

    with transaction() as conn:
        snapshot_count = conn.execute(
            "SELECT count(*) AS n FROM calibration_anchor_snapshots WHERE calibration_id=%s",
            (calibration_id,),
        ).fetchone()["n"]
    assert snapshot_count == 6

    # 同一测绘版本重复申请：直接复用，不新增拟合单。
    duplicate = client.post(f"/rolls/{roll_id}/calibrations", headers=headers)
    assert duplicate.status_code == 202
    assert duplicate.json()["id"] == calibration_id

    # 排队期间撤回锚点：原拟合单保留快照，测绘版本照常推进（新版本另开新单是后话）。
    withdrawn = client.delete(f"/rolls/{roll_id}/anchors/2", headers=headers)
    assert withdrawn.status_code == 200
    assert withdrawn.json()["revision"] == 7

    claim_and_run()

    detail = client.get(f"/calibrations/{calibration_id}", headers=headers).json()
    assert detail["state"] == "usable"
    assert detail["anchor_count"] == 6
    assert len(detail["anchor_snapshot"]) == 6
    flagged = [row for row in detail["anchor_snapshot"] if row["withdrawn"]]
    assert len(flagged) == 1 and flagged[0]["id"] == 2

    survey = client.get(f"/rolls/{roll_id}/survey", headers=headers).json()
    assert len(survey["anchors"]) == 5

    # 撤回后同一节拍可以重新录入（部分唯一索引只约束有效锚点）。
    re_add = client.post(
        f"/rolls/{roll_id}/anchors",
        headers=headers,
        json={"beat_ms": 1500, "scan_mm": 121, "source": "scan"},
    )
    assert re_add.status_code == 201
    assert client.delete(f"/rolls/{roll_id}/anchors/2", headers=headers).status_code == 404


def test_interrupted_running_job_recovers_without_new_order(client, roles):
    headers = roles["operator"]
    roll_id = make_roll(client, headers, accession="OR-TEST-02")
    add_anchors(client, headers, roll_id, USABLE_ANCHORS)
    calibration_id = client.post(f"/rolls/{roll_id}/calibrations", headers=headers).json()["id"]

    # worker 领取后崩溃：任务停在 running，拟合单仍是 queued。
    job = queue_worker.claim_next()
    job_status = client.get(f"/jobs/{job['id']}", headers=headers).json()
    assert job_status["status"] == "running"

    retry = client.post(f"/calibrations/{calibration_id}/retry", headers=headers)
    assert retry.status_code == 202
    assert retry.json()["id"] == calibration_id
    assert client.get(f"/jobs/{job['id']}", headers=headers).json()["status"] == "queued"

    claim_and_run()
    detail = client.get(f"/calibrations/{calibration_id}", headers=headers).json()
    assert detail["state"] == "usable"

    with transaction() as conn:
        job_count = conn.execute(
            "SELECT count(*) AS n FROM jobs j JOIN roll_calibrations c ON c.job_id=j.id WHERE c.id=%s",
            (calibration_id,),
        ).fetchone()["n"]
        order_count = conn.execute(
            "SELECT count(*) AS n FROM roll_calibrations WHERE roll_id=%s", (roll_id,)
        ).fetchone()["n"]
    assert job_count == 1 and order_count == 1


def test_failed_job_retry_keeps_same_order(client, roles, monkeypatch):
    headers = roles["operator"]
    roll_id = make_roll(client, headers, accession="OR-TEST-03")
    add_anchors(client, headers, roll_id, USABLE_ANCHORS)
    calibration_id = client.post(f"/rolls/{roll_id}/calibrations", headers=headers).json()["id"]

    def boom(*_args, **_kwargs):
        raise RuntimeError("worker died mid-fit")

    monkeypatch.setattr(calibration_domain.isotonic_warp, "fit", boom)
    job = queue_worker.claim_next()
    queue_worker.perform(job)
    assert client.get(f"/jobs/{job['id']}", headers=headers).json()["status"] == "failed"

    monkeypatch.undo()
    retry = client.post(f"/calibrations/{calibration_id}/retry", headers=headers)
    assert retry.status_code == 202 and retry.json()["id"] == calibration_id
    claim_and_run()
    assert client.get(f"/calibrations/{calibration_id}", headers=headers).json()["state"] == "usable"


def test_retry_guards(client, roles):
    headers = roles["operator"]
    roll_id = make_roll(client, headers, accession="OR-TEST-04")
    add_anchors(client, headers, roll_id, USABLE_ANCHORS)
    calibration_id = client.post(f"/rolls/{roll_id}/calibrations", headers=headers).json()["id"]

    # 还在排队的任务不能重试。
    assert client.post(f"/calibrations/{calibration_id}/retry", headers=headers).status_code == 409
    claim_and_run()
    # 已有留档结果的拟合单不能再重试。
    assert client.post(f"/calibrations/{calibration_id}/retry", headers=headers).status_code == 409
    # viewer 无权发起或重试。
    assert client.post(f"/rolls/{roll_id}/calibrations", headers=roles["viewer"]).status_code == 403
    assert client.post(f"/calibrations/{calibration_id}/retry", headers=roles["viewer"]).status_code == 403


def test_late_result_is_archived_but_cannot_open_draft(client, roles):
    headers = roles["operator"]
    roll_id = make_roll(client, headers, accession="OR-TEST-05")
    add_anchors(client, headers, roll_id, USABLE_ANCHORS)
    calibration_id = client.post(f"/rolls/{roll_id}/calibrations", headers=headers).json()["id"]

    # worker 已领取（running），运算期间测绘发生变化，随后原 worker 才把结果写完。
    job = queue_worker.claim_next()
    client.delete(f"/rolls/{roll_id}/anchors/3", headers=headers)
    queue_worker.perform(job)

    # 晚出的结果照常留档：单据、节点和快照都查得到。
    detail = client.get(f"/calibrations/{calibration_id}", headers=headers).json()
    assert detail["state"] == "usable"
    assert detail["revision"] == 6
    assert len(detail["knots"]) == 6

    # 锚点改过，旧单不能用来开草单。
    blocked = client.post(
        "/punch-orders",
        headers=headers,
        json={
            "calibration_id": calibration_id,
            "reference": "PO-LATE-01",
            "cues": [{"beat_ms": 3000, "track": 1}],
        },
    )
    assert blocked.status_code == 409


def _make_usable_calibration(client, headers, accession):
    roll_id = make_roll(client, headers, accession=accession)
    add_anchors(client, headers, roll_id, USABLE_ANCHORS)
    calibration_id = client.post(f"/rolls/{roll_id}/calibrations", headers=headers).json()["id"]
    claim_and_run()
    assert client.get(f"/calibrations/{calibration_id}", headers=headers).json()["state"] == "usable"
    return roll_id, calibration_id


def test_tear_revision_keeps_curve_but_blocks_stale_draft_and_new_draft_avoids(client, roles):
    headers = roles["operator"]
    roll_id, calibration_id = _make_usable_calibration(client, headers, "OR-TEST-06")

    first = client.post(
        "/punch-orders",
        headers=headers,
        json={
            "calibration_id": calibration_id,
            "reference": "PO-TEAR-01",
            "cues": [
                {"beat_ms": 3000, "track": 1},
                {"beat_ms": 3500, "track": 4},
            ],
        },
    )
    assert first.status_code == 201
    first_order = first.json()
    assert first_order["tear_revision"] == 0
    assert first_order["masked_count"] == 0

    # 补记裂口：测绘版本不动，曲线仍是当前曲线。
    tear = client.post(
        f"/rolls/{roll_id}/tears",
        headers=headers,
        json={"from_mm": 285, "to_mm": 295, "first_track": 3, "last_track": 5, "note": "尾段新裂口"},
    )
    assert tear.status_code == 201
    assert tear.json()["tear_revision"] == 1
    roll = client.get(f"/rolls/{roll_id}/survey", headers=headers).json()["roll"]
    assert roll["survey_revision"] == 6 and roll["tear_revision"] == 1
    assert client.get(f"/calibrations/{calibration_id}", headers=headers).json()["state"] == "usable"

    # 锚点/裂口改过之后旧草单不能签发。
    stale_sign = client.post(
        f"/punch-orders/{first_order['id']}/sign",
        headers=roles["admin"],
        json={"acknowledged_masks": 0},
    )
    assert stale_sign.status_code == 409

    # 同一条当前曲线开新草单，按新裂口避让：3500 ms 第 4 轨落在裂口上被遮蔽。
    second = client.post(
        "/punch-orders",
        headers=headers,
        json={
            "calibration_id": calibration_id,
            "reference": "PO-TEAR-02",
            "cues": [
                {"beat_ms": 3000, "track": 1},
                {"beat_ms": 3500, "track": 4},
            ],
        },
    )
    assert second.status_code == 201
    new_order = second.json()
    assert new_order["tear_revision"] == 1
    assert new_order["masked_count"] == 1 and new_order["punch_count"] == 1
    masked = [p for p in new_order["positions"] if p["mask_id"] is not None]
    assert masked and masked[0]["track"] == 4 and masked[0]["mask_note"] == "尾段新裂口"

    signed = client.post(
        f"/punch-orders/{new_order['id']}/sign",
        headers=roles["admin"],
        json={"acknowledged_masks": 1},
    )
    assert signed.status_code == 200 and signed.json()["state"] == "signed"

    manifest = client.get(f"/punch-orders/{new_order['id']}/manifest.csv", headers=roles["viewer"])
    assert manifest.status_code == 200
    lines = manifest.text.strip().splitlines()
    assert len(lines) == 2 and "3000" in lines[1]
