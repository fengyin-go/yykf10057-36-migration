"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

The queue keeps the original ``deliveries`` columns as a compatibility mirror for
older claim / acknowledge clients, but the authoritative claim state lives in
``leases``: every acquisition is a new generation, and a delivery can only have
one active generation at a time.  See :mod:`app.dispatch_db` for the upgrade and
migration rules.
"""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import time
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app import dispatch_db
from app.dispatch_db import LEASE_ACKNOWLEDGED, LEASE_ACTIVE, LEASE_EXPIRED

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

DEFAULT_LEASE_SECONDS = dispatch_db.DEFAULT_LEASE_SECONDS


@contextmanager
def database():
    """向后兼容的旧入口：打开一个已经完成升级的写事务。"""
    with dispatch_db.database() as conn:
        yield conn


def public(row) -> dict[str, Any]:
    """向后兼容的展示辅助函数。"""
    with dispatch_db.database() as conn:
        return _delivery_public(conn, row)


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class MigrationRequest(BaseModel):
    source: str | None = Field(
        default=None,
        description="旧库路径；留空表示只迁移当前库 deliveries 上的旧式字段",
    )


class CutoverRequest(BaseModel):
    state: str = Field(description="copy / confirm / active")
    confirmation_seconds: float = Field(default=0, ge=0, le=86400)


class ReconcileRequest(BaseModel):
    references: list[str] = Field(min_length=1, max_length=500)


def _now() -> float:
    return time.time()


def _active_lease(conn, delivery_id: int) -> Any:
    return conn.execute(
        "SELECT * FROM leases WHERE delivery_id=? AND state=? ORDER BY generation DESC",
        (delivery_id, LEASE_ACTIVE),
    ).fetchone()


def _delivery_public(conn, row, *, now: float | None = None) -> dict[str, Any]:
    now = _now() if now is None else now
    receipt = dispatch_db.receipt_for(conn, row["id"])
    if row["done"] or receipt is not None:
        state = "已完成"
        worker = (receipt["worker"] if receipt is not None else None) or row["worker"]
    else:
        active = _active_lease(conn, row["id"])
        if active is not None and active["expires_at"] > now:
            state = "执行中"
            worker = active["worker"]
        else:
            state = "待领取"
            worker = None
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=worker,
    )


def _lease_public(row) -> dict[str, Any]:
    return dict(
        generation=row["generation"],
        worker=row["worker"],
        token=row["token"],
        issued_at=row["issued_at"],
        expires_at=row["expires_at"],
        state=row["state"],
        acknowledged_at=row["acknowledged_at"],
        delivered=bool(row["delivered"]),
        source=row["source"],
    )


def _lease_history(conn, delivery_id: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM leases WHERE delivery_id=? ORDER BY generation",
        (delivery_id,),
    ).fetchall()
    return [_lease_public(row) for row in rows]


def _delivery_by_id(conn, delivery_id: int):
    return conn.execute("SELECT * FROM deliveries WHERE id=?", (delivery_id,)).fetchone()


def _delivery_by_reference(conn, reference: str):
    return conn.execute(
        "SELECT * FROM deliveries WHERE reference=?", (reference,)
    ).fetchone()


def _lease_for_token(conn, delivery_id: int, token: str):
    return conn.execute(
        "SELECT * FROM leases WHERE delivery_id=? AND token=?",
        (delivery_id, token),
    ).fetchone()


def _receipt_public(conn, delivery_id: int) -> dict[str, Any] | None:
    row = dispatch_db.receipt_for(conn, delivery_id)
    if row is None:
        return None
    return dict(
        reference=row["reference"],
        delivered=bool(row["delivered"]),
        delivered_at=row["delivered_at"],
        worker=row["worker"],
        generation=row["generation"],
        token=row["token"],
        source=row["source"],
        detail=row["detail"],
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with dispatch_db.database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return _delivery_public(conn, row)


@router.get("/jobs")
def jobs():
    with dispatch_db.database() as conn:
        return [
            _delivery_public(conn, row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.get("/jobs/{job_id}")
def job_detail(job_id: int):
    with dispatch_db.database() as conn:
        row = _delivery_by_id(conn, job_id)
        if row is None:
            raise HTTPException(404, "投递不存在")
        detail = _delivery_public(conn, row)
        detail["leases"] = _lease_history(conn, job_id)
        detail["receipt"] = _receipt_public(conn, job_id)
        return detail


@router.get("/jobs/{job_id}/leases")
def job_leases(job_id: int):
    """回查一个投递的各代领取资格，包括已经失效的代次。"""
    with dispatch_db.database() as conn:
        row = _delivery_by_id(conn, job_id)
        if row is None:
            raise HTTPException(404, "投递不存在")
        return {
            "id": job_id,
            "reference": row["reference"],
            "current": _delivery_public(conn, row),
            "leases": _lease_history(conn, job_id),
            "receipt": _receipt_public(conn, job_id),
        }


@router.post("/claim")
def claim(item: Lease):
    with dispatch_db.database() as conn:
        now = _now()
        status = dispatch_db.cutover_status(conn, now=now)
        if status["state"] == "copy":
            # 旧库仍然是写入方；副本只接收旧服务留下的既成事实。
            raise HTTPException(409, "迁移副本尚未切换，暂不发放新租约")
        legacy_writer = bool(status["legacy_writer"])

        dispatch_db.expire_stale_leases(conn, now)
        base = (
            "SELECT d.id FROM deliveries d "
            "WHERE d.done=0 "
            "AND NOT EXISTS (SELECT 1 FROM receipts r WHERE r.delivery_id=d.id) "
            "AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.delivery_id=d.id "
            "                AND l.state=? AND l.expires_at>?) "
        )
        # 旧写入方仍可能送来签收的投递：只要旧领取还没到期，就保持它的
        # 行使资格，不另发一份。旧的、已过期的领取仍可被实际重新派发。
        legacy_guard = (
            " AND NOT EXISTS (SELECT 1 FROM leases l2 WHERE l2.delivery_id=d.id "
            "                 AND l2.source='legacy' AND l2.delivered=0 AND l2.expires_at>?) "
        )
        if legacy_writer:
            row = conn.execute(
                base + legacy_guard + "ORDER BY d.id LIMIT 1",
                (LEASE_ACTIVE, now, now),
            ).fetchone()
        else:
            row = conn.execute(
                base + "ORDER BY d.id LIMIT 1",
                (LEASE_ACTIVE, now),
            ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        delivery_id = row["id"]
        token = uuid4().hex
        expires = now + DEFAULT_LEASE_SECONDS
        generation = dispatch_db.next_generation(conn, delivery_id)
        # 到期 / 崩溃的设备不会再和新的行使资格并存。
        dispatch_db.supersede_active_leases(conn, delivery_id)
        try:
            conn.execute(
                "INSERT INTO leases(delivery_id,generation,worker,token,issued_at,"
                "expires_at,state,delivered,source,created_at) "
                "VALUES (?,?,?,?,?,?,?,0,'claim',?)",
                (
                    delivery_id,
                    generation,
                    item.worker,
                    token,
                    now,
                    expires,
                    LEASE_ACTIVE,
                    now,
                ),
            )
        except Exception as error:  # 部分唯一索引挡住了并发领取
            if "UNIQUE" in str(error).upper():
                raise HTTPException(409, "该投递已被其他节点领取") from error
            raise
        # 兼容镜像：旧客户端仍然按 deliveries 上的 token 签收。
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, expires, delivery_id),
        )
        return dict(id=delivery_id, token=token, expires=expires, generation=generation)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with dispatch_db.database() as conn:
        row = _delivery_by_id(conn, job_id)
        if row is None:
            raise HTTPException(404, "投递不存在")
        now = _now()
        lease = _lease_for_token(conn, job_id, receipt.token)
        delivered = dispatch_db.receipt_for(conn, job_id)
        # 旧客户端的 token 可能只留在 deliveries 镜像列上（例如旧服务在切换前
        # 刚刚领取），也可能已经作为送达凭据落盘。
        token_is_known = bool(
            lease is not None
            or row["token"] == receipt.token
            or (delivered is not None and delivered["token"] == receipt.token)
        )
        if not token_is_known:
            raise HTTPException(409, "租约已失效，重新领取后确认")

        if delivered is not None:
            # 已经有真实送达凭据。同一 token 的重复回执是幂等的；另一代节点
            # 不能把别人的送达改写成自己的成功签收。
            if delivered["token"] not in (None, receipt.token) and (
                lease is None or lease["id"] != delivered["lease_id"]
            ):
                raise HTTPException(409, "该投递已由其他节点签收")
            conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
            return dict(id=job_id, state="已完成")

        if row["done"]:
            # 旧库上的完成标记，升级时可能还没来得及落凭据；补一份可核对的
            # 送达凭据，完成事实本身不消失。若这份完成标记属于另一份旧
            # 领取，旧 token 已被后来的领取替换，不能借它签收。
            if lease is None and row["token"] != receipt.token:
                raise HTTPException(409, "租约已失效，重新领取后确认")
            lease_id = lease["id"] if lease is not None else None
            if lease is not None and lease["state"] != LEASE_ACKNOWLEDGED:
                conn.execute(
                    "UPDATE leases SET state=?, acknowledged_at=?, delivered=1 "
                    "WHERE id=?",
                    (LEASE_ACKNOWLEDGED, now, lease["id"]),
                )
            dispatch_db.supersede_active_leases(conn, job_id, except_lease=lease_id)
            dispatch_db.record_receipt(
                conn,
                delivery_id=job_id,
                lease_id=lease_id,
                reference=row["reference"],
                worker=lease["worker"] if lease is not None else row["worker"],
                token=receipt.token,
                generation=lease["generation"] if lease is not None else None,
                delivered_at=now,
                source="legacy-mirror",
                detail="旧式完成标记",
            )
            return dict(id=job_id, state="已完成")

        if lease is None:
            raise HTTPException(409, "租约已失效，重新领取后确认")
        if lease["state"] != LEASE_ACTIVE or lease["expires_at"] <= now:
            if lease["state"] == LEASE_ACTIVE:
                conn.execute(
                    "UPDATE leases SET state=? WHERE id=?", (LEASE_EXPIRED, lease["id"])
                )
            raise HTTPException(409, "租约已失效，重新领取后确认")

        conn.execute(
            "UPDATE leases SET state=?, acknowledged_at=?, delivered=1 WHERE id=?",
            (LEASE_ACKNOWLEDGED, now, lease["id"]),
        )
        # 只有一个在当时有效的行使资格；成功的这一代胜出。
        dispatch_db.supersede_active_leases(conn, job_id, except_lease=lease["id"])
        conn.execute(
            "UPDATE deliveries SET done=1, worker=?, token=?, "
            "expires=MAX(COALESCE(expires,0),?) WHERE id=?",
            (lease["worker"], receipt.token, now, job_id),
        )
        dispatch_db.record_receipt(
            conn,
            delivery_id=job_id,
            lease_id=lease["id"],
            reference=row["reference"],
            worker=lease["worker"],
            token=receipt.token,
            generation=lease["generation"],
            delivered_at=now,
            source="ack",
        )
        return dict(id=job_id, state="已完成", generation=lease["generation"])


@router.get("/receipts/{reference}")
def lookup_receipt(reference: str):
    """按原业务编号定位送达凭据；复核报告据此确认该项确实已处置。"""
    with dispatch_db.database() as conn:
        row = _delivery_by_reference(conn, reference)
        if row is None:
            raise HTTPException(404, "投递不存在")
        receipt = _receipt_public(conn, row["id"])
        return {
            "id": row["id"],
            "reference": row["reference"],
            "delivered": receipt is not None and receipt["delivered"],
            "receipt": receipt,
            "current": _delivery_public(conn, row),
            "leases": _lease_history(conn, row["id"]),
        }


@router.post("/reconcile")
def reconcile(payload: ReconcileRequest):
    """批量核对源台账中的编号，只有找到真实送达凭据才算已处置。"""
    with dispatch_db.database() as conn:
        items: list[dict[str, Any]] = []
        for reference in payload.references:
            row = _delivery_by_reference(conn, reference)
            if row is None:
                items.append(
                    dict(reference=reference, found=False, resolved=False, receipt=None)
                )
                continue
            receipt = _receipt_public(conn, row["id"])
            items.append(
                dict(
                    reference=reference,
                    found=True,
                    resolved=bool(receipt and receipt["delivered"]),
                    delivery_id=row["id"],
                    state=_delivery_public(conn, row)["state"],
                    receipt=receipt,
                )
            )
        unresolved = [item["reference"] for item in items if not item["resolved"]]
        return {
            "ok": not unresolved,
            "total": len(items),
            "resolved": len(items) - len(unresolved),
            "unresolved": unresolved,
            "items": items,
        }


@router.post("/maintenance/migrate")
def migrate(payload: MigrationRequest):
    """把旧库并入租约表；重复执行是幂等的。"""
    source = Path(payload.source).expanduser() if payload.source else None
    try:
        with dispatch_db.database() as conn:
            stats = dispatch_db.migrate_from_source(conn, source)
            return {"ok": True, "source": str(source) if source else None,
                    "stats": stats.as_dict(),
                    "cutover": dispatch_db.cutover_status(conn)}
    except FileNotFoundError:
        raise HTTPException(404, f"源库不存在：{source}")
    except ValueError as error:
        raise HTTPException(422, str(error))


@router.post("/maintenance/sync")
def sync(payload: MigrationRequest):
    """切换 / 待确认期间增量导入源库；幂等，可反复调用。"""
    return migrate(payload)


@router.post("/maintenance/cutover")
def cutover(payload: CutoverRequest):
    try:
        with dispatch_db.database() as conn:
            return dispatch_db.set_cutover(
                conn,
                payload.state,
                confirmation_seconds=payload.confirmation_seconds,
            )
    except ValueError as error:
        raise HTTPException(422, str(error))


@router.get("/maintenance/status")
def maintenance_status():
    with dispatch_db.database() as conn:
        deliveries = conn.execute(
            "SELECT COUNT(*) AS n, SUM(done) AS done FROM deliveries"
        ).fetchone()
        leases = conn.execute(
            "SELECT state, COUNT(*) AS n FROM leases GROUP BY state"
        ).fetchall()
        return {
            "cutover": dispatch_db.cutover_status(conn),
            "deliveries": {"total": deliveries["n"] or 0, "done": deliveries["done"] or 0},
            "leases": {row["state"]: row["n"] for row in leases},
            "receipts": conn.execute("SELECT COUNT(*) AS n FROM receipts").fetchone()["n"],
        }
