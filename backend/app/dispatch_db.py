"""投递库的持久化与升级。

旧版本把领取节点、令牌和到期时刻直接写在 ``deliveries`` 的一行里。这里保留
那几列作为旧客户端的兼容镜像，同时把每一次领取都写进 ``leases``；一个投递
可以有多代租约，但任一时刻最多只有一代处于 ``active``。

升级逻辑必须满足几个约束：

* 旧库可以直接打开，不需要人工先改表；
* 已经完成（``done=1``）的旧记录不会被重新放回待领；
* 重跑迁移不会为同一条旧领取再生成一份租约；
* 旧的签收令牌只在它对应的那一代租约仍然有效时才可以成功；
* 成功的签收、送达凭据和代次历史都不会因为再次迁移而消失。

模块同时提供从另一个 SQLite 文件导入 ``deliveries`` 的能力，供部署时先复制
旧库、再切换写入方的流程使用。
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterator

SCHEMA_VERSION = 2

LEASE_ACTIVE = "active"
LEASE_ACKNOWLEDGED = "acknowledged"
LEASE_EXPIRED = "expired"
LEASE_SUPERSEDED = "superseded"

DEFAULT_LEASE_SECONDS = 60


def database_path() -> Path:
    return Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))


def connect(path: str | Path | None = None, *, readonly: bool = False) -> sqlite3.Connection:
    target = Path(path) if path is not None else database_path()
    if not readonly:
        target.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(target, timeout=10)
    else:
        conn = sqlite3.connect(f"file:{target}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None
    return conn


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}


def _add_column(conn: sqlite3.Connection, table: str, definition: str) -> None:
    name = definition.split()[0]
    if name not in _columns(conn, table):
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {definition}")


def ensure_schema(conn: sqlite3.Connection) -> None:
    """在调用方已经开启的事务里建表 / 补列。"""
    existed = bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='deliveries'"
        ).fetchone()
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS deliveries ("
        "id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, "
        "message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, "
        "done INTEGER NOT NULL DEFAULT 0)"
    )
    # 只兼容旧版本自己建的表；新表在上面的 CREATE 中已经完整。
    if existed:
        _add_column(conn, "deliveries", "worker TEXT")
        _add_column(conn, "deliveries", "token TEXT")
        _add_column(conn, "deliveries", "expires REAL")
        _add_column(conn, "deliveries", "done INTEGER NOT NULL DEFAULT 0")

    conn.execute(
        "CREATE TABLE IF NOT EXISTS leases ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "delivery_id INTEGER NOT NULL, "
        "generation INTEGER NOT NULL, "
        "worker TEXT, token TEXT, "
        "issued_at REAL NOT NULL, expires_at REAL NOT NULL, "
        "state TEXT NOT NULL, acknowledged_at REAL, "
        "delivered INTEGER NOT NULL DEFAULT 0, "
        "source TEXT NOT NULL DEFAULT 'claim', "
        "legacy_id INTEGER, created_at REAL NOT NULL, "
        "UNIQUE(delivery_id, generation))"
    )
    # 同一个投递只允许一个当时有效的行使资格。SQLite 的部分唯一索引会把
    # 并发领取挡在事务之外，而不是只靠先查后写。
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS leases_one_active "
        "ON leases(delivery_id) WHERE state='active'"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS leases_delivery_generation "
        "ON leases(delivery_id, generation)"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS leases_delivery_token "
        "ON leases(delivery_id, token) WHERE token IS NOT NULL"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS receipts ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "delivery_id INTEGER NOT NULL UNIQUE, "
        "lease_id INTEGER, reference TEXT NOT NULL, "
        "worker TEXT, token TEXT, generation INTEGER, "
        "delivered INTEGER NOT NULL DEFAULT 1, "
        "delivered_at REAL NOT NULL, "
        "source TEXT NOT NULL, detail TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS legacy_migrations ("
        "delivery_id INTEGER PRIMARY KEY, legacy_token TEXT, "
        "legacy_worker TEXT, legacy_expires REAL, legacy_done INTEGER, "
        "lease_id INTEGER, imported_at REAL NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS dispatch_state ("
        "key TEXT PRIMARY KEY, value TEXT NOT NULL)"
    )
    if get_state(conn, "schema_version") is None:
        set_state(conn, "schema_version", str(SCHEMA_VERSION))
    if get_state(conn, "cutover_state") is None:
        # 单一服务直接打开旧库时的默认值：不额外阻挡已经符合事实的领取。
        set_state(conn, "cutover_state", "active")
    if get_state(conn, "confirmation_seconds") is None:
        set_state(conn, "confirmation_seconds", "0")
    if get_state(conn, "confirmation_until") is None:
        set_state(conn, "confirmation_until", "0")


def get_state(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM dispatch_state WHERE key=?", (key,)).fetchone()
    return row["value"] if row else None


def set_state(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO dispatch_state(key,value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )


def state_value(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    value = get_state(conn, key)
    return default if value is None else value


def next_generation(conn: sqlite3.Connection, delivery_id: int) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(generation), 0) AS value FROM leases WHERE delivery_id=?",
        (delivery_id,),
    ).fetchone()
    return int(row["value"]) + 1


def lease_for_token(
    conn: sqlite3.Connection, delivery_id: int, token: str | None
) -> sqlite3.Row | None:
    if not token:
        return None
    return conn.execute(
        "SELECT * FROM leases WHERE delivery_id=? AND token=?", (delivery_id, token)
    ).fetchone()


def receipt_for(conn: sqlite3.Connection, delivery_id: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM receipts WHERE delivery_id=?", (delivery_id,)
    ).fetchone()


def record_receipt(
    conn: sqlite3.Connection,
    *,
    delivery_id: int,
    lease_id: int | None,
    reference: str,
    worker: str | None,
    token: str | None,
    generation: int | None,
    delivered_at: float,
    source: str,
    detail: str | None = None,
) -> sqlite3.Row:
    """写入或更新唯一的一份实际送达凭据。已成功送达的事实不被降级。"""
    existing = receipt_for(conn, delivery_id)
    if existing is None:
        conn.execute(
            "INSERT INTO receipts(delivery_id,lease_id,reference,worker,token,"
            "generation,delivered,delivered_at,source,detail) "
            "VALUES (?,?,?,?,?,?,1,?,?,?)",
            (
                delivery_id,
                lease_id,
                reference,
                worker,
                token,
                generation,
                delivered_at,
                source,
                detail,
            ),
        )
    else:
        conn.execute(
            "UPDATE receipts SET lease_id=COALESCE(lease_id,?), "
            "worker=COALESCE(worker,?), token=COALESCE(token,?), "
            "generation=COALESCE(generation,?), delivered=1, "
            "delivered_at=MIN(delivered_at,?), "
            "source=CASE WHEN ? IN ('ack','legacy-mirror') THEN ? ELSE source END, "
            "detail=COALESCE(detail,?) WHERE delivery_id=?",
            (
                lease_id,
                worker,
                token,
                generation,
                delivered_at,
                source,
                source,
                detail,
                delivery_id,
            ),
        )
    row = receipt_for(conn, delivery_id)
    assert row is not None
    return row


def expire_stale_leases(conn: sqlite3.Connection, now: float) -> None:
    conn.execute(
        "UPDATE leases SET state=? WHERE state=? AND expires_at<=?",
        (LEASE_EXPIRED, LEASE_ACTIVE, now),
    )


def supersede_active_leases(
    conn: sqlite3.Connection, delivery_id: int, *, except_lease: int | None = None
) -> None:
    if except_lease is None:
        conn.execute(
            "UPDATE leases SET state=? WHERE delivery_id=? AND state=?",
            (LEASE_SUPERSEDED, delivery_id, LEASE_ACTIVE),
        )
    else:
        conn.execute(
            "UPDATE leases SET state=? WHERE delivery_id=? AND state=? AND id<>?",
            (LEASE_SUPERSEDED, delivery_id, LEASE_ACTIVE, except_lease),
        )


@dataclass
class MigrationStats:
    scanned: int = 0
    copied: int = 0
    leases_imported: int = 0
    acknowledged: int = 0
    receipts: int = 0
    skipped: int = 0
    conflicts: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "scanned": self.scanned,
            "copied": self.copied,
            "leases_imported": self.leases_imported,
            "acknowledged": self.acknowledged,
            "receipts": self.receipts,
            "skipped": self.skipped,
            "conflicts": list(self.conflicts),
        }


def _legacy_values(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    keys = row.keys() if hasattr(row, "keys") else row
    value = lambda name: row[name] if name in keys else None  # noqa: E731
    token = value("token")
    if token is not None:
        token = str(token).strip() or None
    expires = value("expires")
    try:
        expires = float(expires) if expires is not None else None
    except (TypeError, ValueError):
        expires = None
    return {
        "reference": value("reference"),
        "message": value("message"),
        "worker": value("worker"),
        "token": token,
        "expires": expires,
        "done": bool(value("done")),
    }


def _insert_legacy_lease(
    conn: sqlite3.Connection,
    *,
    delivery_id: int,
    worker: str | None,
    token: str | None,
    expires: float | None,
    now: float,
    state: str,
    delivered: bool,
    source: str,
) -> sqlite3.Row:
    generation = next_generation(conn, delivery_id)
    # 旧版本没有保存领取时刻，用到期时刻反推一个合理的签发时刻。
    issued = min(now, expires - DEFAULT_LEASE_SECONDS) if expires is not None else now
    conn.execute(
        "INSERT INTO leases(delivery_id,generation,worker,token,issued_at,expires_at,"
        "state,acknowledged_at,delivered,source,legacy_id,created_at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            delivery_id,
            generation,
            worker,
            token,
            issued,
            expires if expires is not None else now,
            state,
            now if delivered else None,
            1 if delivered else 0,
            source,
            delivery_id,
            now,
        ),
    )
    row = lease_for_token(conn, delivery_id, token)
    # token 为空时无法按 token 反查，直接按投递 + 最新代次取回。
    if row is None:
        row = conn.execute(
            "SELECT * FROM leases WHERE delivery_id=? ORDER BY generation DESC LIMIT 1",
            (delivery_id,),
        ).fetchone()
    assert row is not None
    return row


def _legacy_lease_without_token(
    conn: sqlite3.Connection, delivery_id: int
) -> sqlite3.Row | None:
    """没有 token 的旧式租约（极少见），用于保证重复导入不会重复建代次。"""
    return conn.execute(
        "SELECT * FROM leases WHERE delivery_id=? AND token IS NULL "
        "AND source LIKE 'legacy%' ORDER BY generation DESC LIMIT 1",
        (delivery_id,),
    ).fetchone()


def _find_legacy_lease(
    conn: sqlite3.Connection, delivery_id: int, token: str | None
) -> sqlite3.Row | None:
    if token is None:
        return _legacy_lease_without_token(conn, delivery_id)
    return lease_for_token(conn, delivery_id, token)


def _find_imported_lease(
    conn: sqlite3.Connection, delivery_id: int
) -> sqlite3.Row | None:
    """已经由迁移写入、但 token 可能被旧兼容镜像覆盖过的租约。"""
    return conn.execute(
        "SELECT * FROM leases WHERE delivery_id=? AND legacy_id IS NOT NULL "
        "ORDER BY generation DESC LIMIT 1",
        (delivery_id,),
    ).fetchone()


def import_legacy_delivery(
    conn: sqlite3.Connection,
    delivery: sqlite3.Row | dict[str, Any],
    *,
    now: float,
    source_label: str = "legacy",
    stats: MigrationStats | None = None,
    legacy: dict[str, Any] | None = None,
    strict_token: bool = False,
) -> None:
    """把一条旧式 ``deliveries`` 记录并入租约表。

    该函数只读取旧行，不发放新的领取资格。旧行里没有 token 且未完成的投递
    不会产生租约；同一条旧领取（相同 token）无论执行多少次迁移都只会对应
    一份租约，因此重跑迁移不会为 D41 之类的旧记录新发一份资格。

    ``legacy`` 用于显式给出来自源库的旧式字段；``strict_token`` 表示即使目标
    库的兼容镜像列已经被新服务改写，也必须严格按旧 token 对应旧代次。
    """
    stats = stats or MigrationStats()
    delivery_id = int(delivery["id"])
    reference = str(delivery["reference"])
    legacy = _legacy_values(delivery) if legacy is None else legacy
    token = legacy["token"]
    worker = legacy["worker"]
    expires = legacy["expires"]
    done = legacy["done"]

    existing = _find_legacy_lease(conn, delivery_id, token)
    if existing is None and strict_token:
        # 重复迁移同一份源库：只允许认回那条确实由旧扫入生成的租约。
        imported = _find_imported_lease(conn, delivery_id)
        if imported is not None and (token is None or imported["token"] == token):
            existing = imported
    if existing is None and not strict_token:
        # 就地升级时兼容镜像可能已被新服务改写；若旧 token 已经对应送达
        # 凭据，直接走凭据分支。
        existing = _find_imported_lease(conn, delivery_id)
        if existing is not None and token is not None and existing["token"] != token:
            existing = None

    target_done = bool(
        conn.execute(
            "SELECT done FROM deliveries WHERE id=?", (delivery_id,)
        ).fetchone()["done"]
    )

    stats.scanned += 1
    if done and not target_done:
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (delivery_id,))
        target_done = True

    receipt = receipt_for(conn, delivery_id)

    # 目标库已经有真实送达凭据：陈旧副本（done=0）不能让旧代次重新有效，
    # 也不能改写凭据。若旧副本同时带有 done=1，只在这一代历史上记下签收
    # 事实，送达凭据仍以先落盘的那一份为准。
    if receipt is not None:
        if done and existing is not None and existing["state"] != LEASE_ACKNOWLEDGED:
            conn.execute(
                "UPDATE leases SET state=?, acknowledged_at=COALESCE(acknowledged_at,?), "
                "delivered=1 WHERE id=?",
                (LEASE_ACKNOWLEDGED, now, existing["id"]),
            )
        stats.skipped += 1
    elif token is None and not (done and (worker is not None or expires is not None)):
        # 旧行从未被领取过，等新服务正常发放即可。
        stats.skipped += 1
    elif done or target_done:
        if existing is None:
            existing = _insert_legacy_lease(
                conn,
                delivery_id=delivery_id,
                worker=worker,
                token=token,
                expires=expires,
                now=now,
                state=LEASE_ACKNOWLEDGED,
                delivered=True,
                source=f"{source_label}-done",
            )
            stats.leases_imported += 1
        else:
            conn.execute(
                "UPDATE leases SET state=?, acknowledged_at=COALESCE(acknowledged_at,?), "
                "delivered=1 WHERE id=?",
                (LEASE_ACKNOWLEDGED, now, existing["id"]),
            )
        lease_id = existing["id"]
        # 送达事实落盘后，任何别的代次都不再拥有行使资格。
        supersede_active_leases(conn, delivery_id, except_lease=lease_id)
        if receipt_for(conn, delivery_id) is None:
            record_receipt(
                conn,
                delivery_id=delivery_id,
                lease_id=lease_id,
                reference=reference,
                worker=worker or existing["worker"],
                token=token or existing["token"],
                generation=existing["generation"],
                delivered_at=(
                    float(existing["acknowledged_at"])
                    if existing["acknowledged_at"] is not None
                    else now
                ),
                source=f"{source_label}-done",
                detail="旧库已完成记录",
            )
            stats.receipts += 1
    elif existing is not None:
        # 同一份旧领取重复导入：只把已知的代次刷新到当前事实，不新增租约。
        if existing["state"] != LEASE_ACKNOWLEDGED:
            if (expires or 0) > now:
                # 旧写入方重新领取过：旧 token 会被替换，这一代因此失效。
                if existing["state"] == LEASE_ACTIVE:
                    conn.execute(
                        "UPDATE leases SET worker=?, expires_at=? WHERE id=?",
                        (worker, expires, existing["id"]),
                    )
                stats.skipped += 1
            else:
                conn.execute(
                    "UPDATE leases SET state=? WHERE id=? AND state=?",
                    (LEASE_EXPIRED, existing["id"], LEASE_ACTIVE),
                )
                stats.skipped += 1
        else:
            stats.skipped += 1
    else:
        legacy_issued = min(now, expires - DEFAULT_LEASE_SECONDS) if expires is not None else now
        current = conn.execute(
            "SELECT * FROM leases WHERE delivery_id=? AND state=? "
            "ORDER BY generation DESC LIMIT 1",
            (delivery_id, LEASE_ACTIVE),
        ).fetchone()
        if (expires or 0) <= now:
            state = LEASE_EXPIRED
        elif current is not None and current["issued_at"] >= legacy_issued:
            # 新服务已经发出更晚的、真实的领取结果；这份旧领取只能是历史。
            state = LEASE_SUPERSEDED
        else:
            # 旧写入方在切换前（或待确认期内）先领取的，才是当时有效的资格。
            supersede_active_leases(conn, delivery_id)
            state = LEASE_ACTIVE
        _insert_legacy_lease(
            conn,
            delivery_id=delivery_id,
            worker=worker,
            token=token,
            expires=expires,
            now=now,
            state=state,
            delivered=False,
            source=source_label,
        )
        if state == LEASE_ACTIVE:
            conn.execute(
                "UPDATE deliveries SET worker=?, token=?, expires=? WHERE id=?",
                (worker, token, expires, delivery_id),
            )
        stats.leases_imported += 1

    conn.execute(
        "INSERT INTO legacy_migrations(delivery_id,legacy_token,legacy_worker,"
        "legacy_expires,legacy_done,lease_id,imported_at) VALUES (?,?,?,?,?,?,?) "
        "ON CONFLICT(delivery_id) DO UPDATE SET legacy_token=excluded.legacy_token, "
        "legacy_worker=excluded.legacy_worker, legacy_expires=excluded.legacy_expires, "
        "legacy_done=excluded.legacy_done, lease_id=excluded.lease_id, "
        "imported_at=excluded.imported_at",
        (
            delivery_id,
            token,
            worker,
            expires,
            1 if (done or target_done) else 0,
            (
                found["id"]
                if (found := _find_legacy_lease(conn, delivery_id, token)) is not None
                else None
            ),
            now,
        ),
    )


def import_self_legacy(conn: sqlite3.Connection, now: float | None = None) -> MigrationStats:
    """导入当前库 ``deliveries`` 上的旧式镜像字段。

    每次事务都会调用它，因此旧服务（仍以旧库为写入方）留下的新状态也会被
    发现；相同 token 的重复导入是幂等的。只处理尚未有租约 / 凭据记录的
    行，避免每次事务都回头重扫历史。

    注意：调用方必须在旧式镜像刚刚被旧服务改写时才有意义，所以这里仍会
    扫描所有 ``done=0`` 且尚无租约的行，以及所有 ``done=1`` 但尚无凭据的行。
    """
    now = time.time() if now is None else now
    stats = MigrationStats()
    rows = conn.execute(
        "SELECT d.id,d.reference,d.message,d.worker,d.token,d.expires,d.done "
        "FROM deliveries d "
        "WHERE (d.done=1 AND NOT EXISTS "
        "       (SELECT 1 FROM receipts r WHERE r.delivery_id=d.id)) "
        "   OR (d.done=0 AND d.token IS NOT NULL AND NOT EXISTS "
        "       (SELECT 1 FROM leases l WHERE l.delivery_id=d.id AND l.token=d.token)) "
        "   OR (d.done=0 AND d.token IS NULL AND d.worker IS NOT NULL AND NOT EXISTS "
        "       (SELECT 1 FROM leases l WHERE l.delivery_id=d.id)) "
        "ORDER BY d.id"
    ).fetchall()
    for row in rows:
        import_legacy_delivery(conn, row, now=now, source_label="legacy", stats=stats)
    return stats


def _copy_deliveries(
    target: sqlite3.Connection,
    source_rows: list[sqlite3.Row],
    stats: MigrationStats,
) -> None:
    """把源库的 deliveries 合并进目标库。

    目标库自己已经发放过新租约（``source='claim'``）或已有送达凭据时，说明
    切换已经发生；此时源库可能是一份陈旧副本。陈旧副本只能补充“已完成”
    事实，不能把目标库的镜像列 / 领取状态降级。
    """
    for row in source_rows:
        existing = target.execute(
            "SELECT * FROM deliveries WHERE reference=?", (row["reference"],)
        ).fetchone()
        if existing is None:
            try:
                target.execute(
                    "INSERT INTO deliveries(id,reference,message,worker,token,expires,done) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (
                        row["id"],
                        row["reference"],
                        row["message"],
                        row["worker"],
                        row["token"],
                        row["expires"],
                        int(bool(row["done"])),
                    ),
                )
            except sqlite3.IntegrityError:
                # 源 id 在目标库已被别的编号占用时，保留业务编号重新分配 id。
                target.execute(
                    "INSERT INTO deliveries(reference,message,worker,token,expires,done) "
                    "VALUES (?,?,?,?,?,?)",
                    (
                        row["reference"],
                        row["message"],
                        row["worker"],
                        row["token"],
                        row["expires"],
                        int(bool(row["done"])),
                    ),
                )
            stats.copied += 1
        else:
            if existing["message"] != row["message"]:
                stats.conflicts.append(
                    f"{row['reference']}: 源消息与目标消息不一致，保留目标消息"
                )
            ahead = bool(
                target.execute(
                    "SELECT 1 FROM leases WHERE delivery_id=? AND source='claim' LIMIT 1",
                    (existing["id"],),
                ).fetchone()
                or receipt_for(target, existing["id"]) is not None
            )
            if ahead:
                # done 只能被提升，不能被陈旧副本降级。
                target.execute(
                    "UPDATE deliveries SET done=MAX(done,?) WHERE id=?",
                    (int(bool(row["done"])), existing["id"]),
                )
            else:
                # 旧库在切换前仍是写入方，镜像列以源库为准；done 仍然只能
                # 被提升。若目标库已经自己发过租约或已有凭据，则走上面的
                # 保守分支，避免陈旧副本覆盖新事实。
                target.execute(
                    "UPDATE deliveries SET worker=?, token=?, expires=?, "
                    "done=MAX(done,?) WHERE id=?",
                    (
                        row["worker"],
                        row["token"],
                        row["expires"],
                        int(bool(row["done"])),
                        existing["id"],
                    ),
                )
    return None



def connection_path(conn: sqlite3.Connection) -> Path | None:
    row = conn.execute("PRAGMA database_list").fetchone()
    if row is None or not row["file"]:
        return None
    try:
        return Path(row["file"]).resolve()
    except OSError:
        return None


def migrate_from_source(
    target: sqlite3.Connection,
    source_path: str | Path | None,
    *,
    now: float | None = None,
) -> MigrationStats:
    """从另一份旧 SQLite 库复制投递并迁移其领取信息。

    ``source_path=None`` 表示只迁移当前库里的旧式镜像列。
    """
    now = time.time() if now is None else now
    if source_path is None:
        return import_self_legacy(target, now)

    source_path = Path(source_path)
    if not source_path.exists():
        raise FileNotFoundError(str(source_path))

    source = connect(source_path, readonly=True)
    try:
        has_deliveries = source.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='deliveries'"
        ).fetchone()
        if not has_deliveries:
            raise ValueError(f"源库 {source_path} 中没有 deliveries 表")
        if Path(source_path).resolve() == connection_path(target):
            # 源文件就是当前库（就地升级）：迁移函数会自行识别第一次运行与
            # 之后的重复运行。
            stats = import_self_legacy(target, now)
        else:
            source_rows = source.execute(
                "SELECT id,reference,message,worker,token,expires,done "
                "FROM deliveries ORDER BY id"
            ).fetchall()
            stats = MigrationStats()
            _copy_deliveries(target, source_rows, stats)
        source_rows = source.execute(
            "SELECT id,reference,message,worker,token,expires,done "
            "FROM deliveries ORDER BY id"
        ).fetchall()
        for source_row in source_rows:
            target_row = target.execute(
                "SELECT * FROM deliveries WHERE reference=?",
                (source_row["reference"],),
            ).fetchone()
            if target_row is None:
                continue
            import_legacy_delivery(
                target,
                target_row,
                now=now,
                source_label="legacy",
                stats=stats,
                legacy=_legacy_values(source_row),
                strict_token=True,
            )
        return stats
    finally:
        source.close()


def set_cutover(
    conn: sqlite3.Connection,
    mode: str,
    *,
    confirmation_seconds: float = 0,
    now: float | None = None,
) -> dict[str, Any]:
    now = time.time() if now is None else now
    if mode not in {"copy", "confirm", "active"}:
        raise ValueError(f"未知切换状态：{mode}")
    set_state(conn, "cutover_state", mode)
    set_state(conn, "confirmation_seconds", str(max(0.0, float(confirmation_seconds))))
    until = (
        now + max(0.0, float(confirmation_seconds))
        if mode == "confirm"
        else 0.0
    )
    set_state(conn, "confirmation_until", str(until))
    return cutover_status(conn, now=now)


def cutover_status(conn: sqlite3.Connection, *, now: float | None = None) -> dict[str, Any]:
    now = time.time() if now is None else now
    until = float(state_value(conn, "confirmation_until", "0") or 0)
    state = state_value(conn, "cutover_state", "active")
    if state == "confirm" and until <= now:
        state = "active"
    legacy_open = until > now
    return {
        "state": state,
        "stored_state": state_value(conn, "cutover_state", "active"),
        "confirmation_seconds": float(state_value(conn, "confirmation_seconds", "0") or 0),
        "confirmation_until": until,
        "confirmation_open": legacy_open,
        # 待确认期 / 切换前，旧库仍是写入方；旧 token 的签收优先于新领取。
        "legacy_writer": state in {"copy", "confirm"} or legacy_open,
        "schema_version": int(state_value(conn, "schema_version", "0") or 0),
    }


@contextmanager
def database(
    *,
    path: str | Path | None = None,
    auto_migrate: bool = True,
) -> Iterator[sqlite3.Connection]:
    """开启一个写事务；建表、旧数据导入和业务写入在同一事务里完成。"""
    conn = connect(path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        ensure_schema(conn)
        if auto_migrate:
            import_self_legacy(conn)
        yield conn
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()
