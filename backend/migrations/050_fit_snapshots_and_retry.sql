-- 规则落地：
-- 1. 锚点撤回改为软删除，拟合受理时对当时读数拍快照，撤掉的点仍可从原拟合单查到。
-- 2. 拟合任务可中断恢复，重试复用原拟合单，不新增单据。
-- 3. 撕损登记不再推进测绘版本，改用独立的 tear_revision；草单按当前曲线避让最新裂口，
--    裂口再变后旧草单不得签发。

-- 任务增加 running 态，worker 领取后置位；崩溃留下的 running 任务可重新入队。
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('queued', 'running', 'succeeded', 'failed'));

-- 锚点软删除：撤回只打标记，保留读数供历史拟合单追溯。
ALTER TABLE timing_anchors ADD COLUMN withdrawn_at timestamptz;
ALTER TABLE timing_anchors DROP CONSTRAINT timing_anchors_roll_id_beat_ms_key;
CREATE UNIQUE INDEX timing_anchors_active_beat_ux
    ON timing_anchors(roll_id, beat_ms) WHERE withdrawn_at IS NULL;

-- 拟合受理时的锚点读数快照。
CREATE TABLE calibration_anchor_snapshots (
    calibration_id bigint NOT NULL REFERENCES roll_calibrations(id) ON DELETE CASCADE,
    anchor_id bigint NOT NULL,
    beat_ms integer NOT NULL CHECK (beat_ms >= 0),
    scan_mm double precision NOT NULL CHECK (scan_mm >= 0),
    source text NOT NULL CHECK (source IN ('pin', 'scan')),
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    PRIMARY KEY (calibration_id, ordinal)
);
CREATE INDEX calibration_anchor_snapshots_anchor_idx
    ON calibration_anchor_snapshots(anchor_id);

-- 裂口版本独立于测绘版本：补记裂口不使已拟合曲线失效。
ALTER TABLE rolls ADD COLUMN tear_revision integer NOT NULL DEFAULT 0 CHECK (tear_revision >= 0);
ALTER TABLE punch_orders ADD COLUMN tear_revision integer NOT NULL DEFAULT 0;
