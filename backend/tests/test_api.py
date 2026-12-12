"""Verify the same contracts served by uvicorn, using an isolated registry and queue."""

import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from app import dispatch_db
from app.dispatch_feature import (
    CutoverRequest,
    Delivery,
    Lease,
    MigrationRequest,
    Receipt,
    ReconcileRequest,
    acknowledge,
    claim,
    cutover,
    enqueue,
    job_leases,
    jobs,
    lookup_receipt,
    migrate,
    reconcile,
)
from app.intake_fields import PAYLOADS
from fastapi import HTTPException
from pydantic import ValidationError


def legacy_database(path: Path, rows) -> None:
    """按旧版本的表结构写一份投递库。"""
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, "
            "message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, "
            "done INTEGER NOT NULL DEFAULT 0)"
        )
        conn.executemany(
            "INSERT INTO deliveries VALUES (?,?,?,?,?,?,?)",
            rows,
        )
        conn.commit()
    finally:
        conn.close()


class DispatchTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.directory = Path(temp)
        self.enterContext(
            patch.dict(
                os.environ, {"DISPATCH_DB": str(self.directory / "deliveries.db")}
            )
        )

    def test_acknowledgement_and_replay(self):
        delivery = Delivery(reference="example", message="检查回执")
        original = enqueue(delivery)
        lease = claim(Lease(worker="one"))
        self.assertEqual(lease["id"], original["id"])
        with self.assertRaises(HTTPException) as error:
            acknowledge(original["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(original["id"], Receipt(token=lease["token"]))
        self.assertEqual(enqueue(delivery)["state"], "已完成")
        self.assertEqual(len(jobs()), 1)

    def test_field_contracts_match_openapi(self):
        for key, model in PAYLOADS.items():
            with self.subTest(key=key):
                schema = model.model_json_schema()
                values = {field: "记录" for field in schema["required"]}
                self.assertEqual(
                    model(**values).model_dump(by_alias=True, exclude_none=True), values
                )
                with self.assertRaises(ValidationError):
                    model(**(values | {"未知字段": "无效"}))
                with self.assertRaises(ValidationError):
                    model()

    def test_expired_claim_can_be_redispatched_and_generations_are_queryable(self):
        now = time.time()
        legacy = self.directory / "old.db"
        legacy_database(
            legacy,
            [(1, "D42", "旧领取已过期", "old-node", "old-token", now - 300, 0)],
        )
        migrate(MigrationRequest(source=str(legacy)))
        redispatch = claim(Lease(worker="fresh-node"))
        self.assertEqual(redispatch["id"], 1)
        leases = job_leases(1)["leases"]
        self.assertEqual([lease["generation"] for lease in leases], [1, 2])
        self.assertEqual(leases[0]["state"], "expired")
        self.assertEqual(leases[1]["state"], "active")
        with self.assertRaises(HTTPException):
            acknowledge(1, Receipt(token="old-token"))

    def test_completed_legacy_record_stays_done_and_migration_is_idempotent(self):
        now = time.time()
        legacy = self.directory / "old.db"
        legacy_database(
            legacy,
            [
                (1, "D41", "已确认送达", "old-node", "done-token", now - 10, 1),
                (2, "D40", "从未领取", None, None, None, 0),
            ],
        )
        first = migrate(MigrationRequest(source=str(legacy)))["stats"]
        second = migrate(MigrationRequest(source=str(legacy)))["stats"]
        self.assertEqual(first["leases_imported"], 1)
        self.assertEqual(second["leases_imported"], 0)
        self.assertEqual(len(job_leases(1)["leases"]), 1)
        self.assertEqual(lookup_receipt("D41")["delivered"], True)
        # D41 已完成，不会回到待领；唯一可领取的是从未领取过的 D40。
        lease = claim(Lease(worker="new-node"))
        self.assertEqual(lease["id"], 2)
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="new-node"))
        self.assertEqual(error.exception.status_code, 409)

    def test_old_ack_survives_cutover_and_reconciles_by_reference(self):
        now = time.time()
        legacy = self.directory / "old.db"
        legacy_database(
            legacy,
            [(1, "D41", "切换前已领取", "old-node", "live-token", now + 30, 0)],
        )
        migrate(MigrationRequest(source=str(legacy)))
        cutover(CutoverRequest(state="confirm", confirmation_seconds=30))
        # 旧租约仍在本确认期内有效：不另发资格。
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="new-node"))
        self.assertEqual(error.exception.status_code, 409)
        # 旧节点带着原 token 签收，切换后这个事实仍然保留。
        result = acknowledge(1, Receipt(token="live-token"))
        self.assertEqual(result["state"], "已完成")
        report = reconcile(ReconcileRequest(references=["D41", "MISSING"]))
        self.assertEqual(report["resolved"], 1)
        self.assertEqual(report["unresolved"], ["MISSING"])
        self.assertEqual(report["items"][0]["receipt"]["reference"], "D41")
        self.assertTrue(report["items"][0]["receipt"]["delivered"])
        self.assertEqual(job_leases(1)["leases"][0]["state"], "acknowledged")

    def test_copy_state_does_not_issue_new_leases(self):
        legacy = self.directory / "old.db"
        legacy_database(legacy, [(1, "D50", "等待切换", None, None, None, 0)])
        migrate(MigrationRequest(source=str(legacy)))
        cutover(CutoverRequest(state="copy"))
        with self.assertRaises(HTTPException):
            claim(Lease(worker="new-node"))
        cutover(CutoverRequest(state="active"))
        self.assertEqual(claim(Lease(worker="new-node"))["id"], 1)
