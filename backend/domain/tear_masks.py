from core.errors import DomainError

from domain import roll_archive


def for_roll(conn, roll_id):
    return conn.execute(
        "SELECT id, from_mm, to_mm, first_track, last_track, note "
        "FROM tear_masks WHERE roll_id=%s ORDER BY from_mm, id",
        (roll_id,),
    ).fetchall()


def record(conn, roll_id, tear):
    roll = roll_archive.lock_open(conn, roll_id)
    if not tear.from_mm < tear.to_mm <= roll["stock_length_mm"]:
        raise DomainError(422, "Tear must span a positive interval on the paper")
    if not tear.first_track <= tear.last_track <= roll["tracks"]:
        raise DomainError(422, "Tear tracks must be ordered and fit the roll")
    if conn.execute("SELECT count(*) AS n FROM tear_masks WHERE roll_id=%s", (roll_id,)).fetchone()["n"] >= 512:
        raise DomainError(409, "This roll already has 512 registered tear masks")
    result = conn.execute(
        "INSERT INTO tear_masks(roll_id, from_mm, to_mm, first_track, last_track, note) "
        "VALUES (%s, %s, %s, %s, %s, %s) RETURNING id, from_mm, to_mm, first_track, last_track, note",
        (roll_id, tear.from_mm, tear.to_mm, tear.first_track, tear.last_track, tear.note),
    ).fetchone()
    # 裂口独立版本：补记裂口不动测绘版本，当前曲线继续可用，但旧草单按新裂口避让重开。
    return {**result, "tear_revision": roll_archive.bump_tear_revision(conn, roll_id)}
