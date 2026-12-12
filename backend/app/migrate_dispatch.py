"""部署用的投递库升级 / 核对命令。

示例::

    # 把旧库复制并升级到新库（旧库仍是写入方，副本暂不发放新租约）
    python -m app.migrate_dispatch --source runtime/old-dispatch.sqlite3 \
        --target runtime/dispatch.sqlite3 --cutover copy

    # 服务重启后核对 D41 等源台账失败项
    python -m app.migrate_dispatch --target runtime/dispatch.sqlite3 \
        --verify D41 D42 --cutover confirm --confirmation-seconds 120

    # 确认旧服务不再写入，正式启用新租约
    python -m app.migrate_dispatch --target runtime/dispatch.sqlite3 --cutover active
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import time

from app import dispatch_db


def _open_target(path: str | None):
    if path:
        return dispatch_db.database(path=Path(path))
    return dispatch_db.database()


def _receipt(conn, reference: str) -> dict:
    row = conn.execute(
        "SELECT * FROM deliveries WHERE reference=?", (reference,)
    ).fetchone()
    if row is None:
        return {"reference": reference, "found": False, "delivered": False}
    receipt = dispatch_db.receipt_for(conn, row["id"])
    leases = conn.execute(
        "SELECT generation,state,worker,expires_at,acknowledged_at,delivered "
        "FROM leases WHERE delivery_id=? ORDER BY generation",
        (row["id"],),
    ).fetchall()
    return {
        "reference": reference,
        "found": True,
        "delivery_id": row["id"],
        "done": bool(row["done"]),
        "delivered": bool(receipt and receipt["delivered"]),
        "receipt": dict(receipt) if receipt is not None else None,
        "leases": [dict(lease) for lease in leases],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="升级投递库并把旧领取迁移为租约代次")
    parser.add_argument("--source", help="旧 SQLite 库路径；省略则只迁移目标库里的旧式字段")
    parser.add_argument("--target", help="新库路径；省略则使用 DISPATCH_DB")
    parser.add_argument(
        "--cutover",
        choices=["copy", "confirm", "active"],
        help="迁移后的切换状态；copy 不发放新租约，confirm 进入待确认期",
    )
    parser.add_argument(
        "--confirmation-seconds",
        type=float,
        default=0,
        help="待确认期长度，用于等待旧节点签收落盘",
    )
    parser.add_argument(
        "--verify",
        nargs="+",
        default=[],
        metavar="REFERENCE",
        help="按业务编号核对送达凭据",
    )
    parser.add_argument("--json", action="store_true", help="以 JSON 输出")
    args = parser.parse_args(argv)

    if args.source and not Path(args.source).exists():
        parser.error(f"源库不存在：{args.source}")
    if args.confirmation_seconds < 0:
        parser.error("--confirmation-seconds 不能为负")

    started = time.time()
    result: dict = {"source": args.source, "target": args.target}
    with _open_target(args.target) as conn:
        if args.source:
            stats = dispatch_db.migrate_from_source(conn, Path(args.source))
            result["migration"] = stats.as_dict()
        if args.cutover:
            result["cutover"] = dispatch_db.set_cutover(
                conn, args.cutover, confirmation_seconds=args.confirmation_seconds
            )
        else:
            result["cutover"] = dispatch_db.cutover_status(conn)
        result["status"] = {
            "deliveries": dict(
                conn.execute(
                    "SELECT COUNT(*) AS total, COALESCE(SUM(done),0) AS done FROM deliveries"
                ).fetchone()
            ),
            "leases": {
                row["state"]: row["n"]
                for row in conn.execute(
                    "SELECT state, COUNT(*) AS n FROM leases GROUP BY state"
                )
            },
            "receipts": conn.execute("SELECT COUNT(*) AS n FROM receipts").fetchone()["n"],
        }
        if args.verify:
            result["verify"] = [_receipt(conn, ref) for ref in args.verify]
    result["elapsed_seconds"] = round(time.time() - started, 3)

    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
    else:
        if "migration" in result:
            print("迁移统计:", json.dumps(result["migration"], ensure_ascii=False))
        print("切换状态:", json.dumps(result["cutover"], ensure_ascii=False))
        print("库状态:", json.dumps(result["status"], ensure_ascii=False))
        unresolved = 0
        for item in result.get("verify", []):
            mark = "已送达" if item.get("delivered") else "未送达"
            if not item.get("delivered"):
                unresolved += 1
            print(f"{item['reference']}: {mark}")
            for lease in item.get("leases", []):
                print(
                    "  代次 {generation}: {state} worker={worker} "
                    "acknowledged_at={acknowledged_at}".format(**lease)
                )
        if unresolved:
            print(f"仍有 {unresolved} 项缺少送达凭据", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
