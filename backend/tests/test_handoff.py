"""过期租约接办与救援接续测试。

场景：甲班在租约有效时已到场并签过到场证明，随后上传掉线、租约过期；
乙班接手同一事件，尚不能确认甲是否实际到场。分别覆盖：
A. 甲的到场证明先归档，乙再接手；
B. 乙先提交现场核实，稍后才收到带时间/事件/原轮次的甲证明。
并校验响应时长取值、补解救权限、待核缺项、旧请求重放护栏与跨事件隔离。
"""
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app import dispatch_feature as df
from app.dispatch_feature import (
    Attestation,
    Delivery,
    Lease,
    Receipt,
    RescueIn,
    acknowledge,
    handoff_overview,
    list_attestations,
    record_rescue,
    response_time,
    submit_attestation as attestation,
    claim,
    enqueue,
)

BASE_TS = 1_764_900_000.0  # 固定时钟，避免真实等待 60 秒租约


class HandoffTestCase(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "handoff.db")})
        )
        self.clock = self.enterContext(patch.object(df.time, "time", return_value=BASE_TS))
        self.event = "RADIO-017"

    def advance(self, seconds):
        self.clock.return_value += seconds
        return self.clock.return_value

    def enqueue_event(self, reference=None):
        return enqueue(Delivery(reference=reference or self.event, message="电梯困人救援"))

    def claim_as(self, worker):
        return claim(Lease(worker=worker))

    # ---- 次序 A：甲证明先归档 -------------------------------------------------
    def test_order_a_proof_archived_before_handoff(self):
        job = self.enqueue_event()
        jid = job["id"]

        # 甲领取第 1 轮租约并在有效期内到场、签署到场证明（含到场时间）。
        lease_a = self.claim_as("甲班")
        self.assertEqual(lease_a["round"], 1)
        arrive_a = self.advance(500)
        proof = attestation(jid, Attestation(
            token=lease_a["token"], round=1, kind=df.PROOF_ON_SITE,
            event_ref=self.event, arrived_at=arrive_a, evidence="甲班现场签到单",
        ))
        self.assertTrue(proof["ok"])
        self.assertEqual(proof["attestation"]["status"], "已归档")
        self.assertEqual(proof["attestation"]["worker"], "甲班")

        # 掉线后租约过期；乙接手，开启第 2 轮，持有人切到乙。
        self.advance(61)
        lease_b = self.claim_as("乙班")
        self.assertEqual(lease_b["round"], 2)
        self.assertEqual(enqueue(Delivery(reference=self.event, message="电梯困人救援"))["worker"], "乙班")

        overview = handoff_overview(jid)
        self.assertTrue(overview["data_sufficient"])
        self.assertEqual(overview["current_holder"], "乙班")
        self.assertTrue(overview["lease_active"])
        # 资料齐全时仅缺解救记录。
        self.assertEqual([m["item"] for m in overview["missing"]], ["解救记录"])

        # 响应时长取自最早实际到场——甲的第 1 轮到场证明，而非乙接手时间。
        rt = response_time(jid)
        self.assertTrue(rt["available"])
        self.assertEqual(rt["source_round"], 1)
        self.assertEqual(rt["source_worker"], "甲班")
        self.assertEqual(rt["source_kind"], df.PROOF_ON_SITE)
        self.assertEqual(rt["response_seconds"], 500)

        # 甲的过期凭据不能录入解救。
        with self.assertRaises(HTTPException) as err:
            record_rescue(jid, RescueIn(token=lease_a["token"], detail="甲尝试补解救"))
        self.assertEqual(err.exception.status_code, 409)
        # 当前持租人乙可以登记解救（在乙的 60 秒租约窗口内）。
        self.advance(30)
        rescue = record_rescue(jid, RescueIn(token=lease_b["token"], detail="乙班解困完成"))
        self.assertTrue(rescue["ok"])
        self.assertEqual(rescue["rescue"]["worker"], "乙班")
        self.assertEqual(handoff_overview(jid)["missing"], [])

    # ---- 次序 B：乙先现场核实，甲证明稍后到达 ---------------------------------
    def test_order_b_onsite_verify_first_then_late_proof(self):
        job = self.enqueue_event()
        jid = job["id"]

        # 甲领取但掉线，未留下任何可查资料；租约过期后乙接手。
        lease_a = self.claim_as("甲班")
        self.advance(61)
        lease_b = self.claim_as("乙班")
        self.assertEqual(lease_b["round"], 2)

        # 乙第一次查询资料不足，但仍被允许继续现场处置。
        overview = handoff_overview(jid)
        self.assertTrue(overview["can_proceed"])
        self.assertFalse(overview["data_sufficient"])
        self.assertEqual(overview["rescue_eligible_worker"], "乙班")
        missing_items = {m["item"] for m in overview["missing"]}
        self.assertIn("到场事实", missing_items)
        self.assertIn("解救记录", missing_items)

        # 乙先提交自己的现场核实（当前有效租约，60 秒窗口内）。
        arrive_b = self.advance(20)
        verify = attestation(jid, Attestation(
            token=lease_b["token"], round=2, kind=df.VERIFY_ON_SITE,
            event_ref=self.event, arrived_at=arrive_b, evidence="乙班到场核实记录",
        ))
        self.assertEqual(verify["attestation"]["worker"], "乙班")
        self.assertEqual(verify["attestation"]["kind"], df.VERIFY_ON_SITE)

        # 稍后收到甲带时间、事件、原轮次的证明：与乙的核实分开存储。
        # 到场证明只校验原轮次 token，即使乙租约已过期也能交回历史事实。
        self.advance(41)
        # 甲的实际到场时间早于乙（甲在自己的租约窗口内到场，掉线后才补传）。
        arrive_a = BASE_TS + 40
        proof = attestation(jid, Attestation(
            token=lease_a["token"], round=1, kind=df.PROOF_ON_SITE,
            event_ref=self.event, arrived_at=arrive_a, evidence="甲班补传签到单",
        ))
        self.assertEqual(proof["attestation"]["worker"], "甲班")
        kinds = {(a["round"], a["kind"], a["worker"]) for a in list_attestations(jid)}
        self.assertEqual(kinds, {
            (1, df.PROOF_ON_SITE, "甲班"),
            (2, df.VERIFY_ON_SITE, "乙班"),
        })

        # 响应时长改取最早实际到场（甲），来源信息可追溯。
        rt = response_time(jid)
        self.assertEqual(rt["source_round"], 1)
        self.assertEqual(rt["source_worker"], "甲班")
        self.assertEqual(rt["arrived_at"], arrive_a)

    # ---- 资料不足的证明先以待核归档，补全时间后升级 -----------------------------
    def test_incomplete_proof_is_pending_and_completable(self):
        job = self.enqueue_event()
        jid = job["id"]
        lease_a = self.claim_as("甲班")
        self.advance(61)
        lease_b = self.claim_as("乙班")

        # 乙先收到缺时间的甲证明：可交回事实，但标记待核、不算实际到场。
        partial = attestation(jid, Attestation(
            token=lease_a["token"], round=1, kind=df.PROOF_ON_SITE,
            event_ref=self.event, arrived_at=None, evidence="只有签名没有时间",
        ))
        self.assertEqual(partial["attestation"]["status"], "待核")
        overview = handoff_overview(jid)
        pending = [m for m in overview["missing"] if m["item"] == "到场证明待核"]
        self.assertEqual(pending[0]["round"], 1)
        self.assertEqual(pending[0]["missing_fields"], ["arrived_at"])
        self.assertFalse(response_time(jid)["available"])

        # 补全时间后同轮次同类型请求升级原记录，不新增重复条目。
        full = attestation(jid, Attestation(
            token=lease_a["token"], round=1, kind=df.PROOF_ON_SITE,
            event_ref=self.event, arrived_at=BASE_TS + 300, evidence="补全时间",
        ))
        self.assertFalse(full["replayed"])
        self.assertEqual(full["attestation"]["status"], "已归档")
        self.assertEqual(len(list_attestations(jid)), 1)
        self.assertEqual(response_time(jid)["response_seconds"], 300)

    # ---- 重放护栏：旧请求不能改回持有人、不能误清新租约 -------------------------
    def test_stale_replay_does_not_change_holder_or_lease(self):
        job = self.enqueue_event()
        jid = job["id"]
        lease_a = self.claim_as("甲班")
        arrive = self.advance(100)
        first = attestation(jid, Attestation(
            token=lease_a["token"], round=1, kind=df.PROOF_ON_SITE,
            event_ref=self.event, arrived_at=arrive, evidence="原始证明",
        ))
        self.advance(61)
        lease_b = self.claim_as("乙班")

        # 重放甲的旧到场请求：幂等返回原记录，持有人仍是乙，租约仍是第 2 轮。
        replay = attestation(jid, Attestation(
            token=lease_a["token"], round=1, kind=df.PROOF_ON_SITE,
            event_ref=self.event, arrived_at=arrive, evidence="原始证明",
        ))
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["attestation"]["id"], first["attestation"]["id"])
        overview = handoff_overview(jid)
        self.assertEqual(overview["current_holder"], "乙班")
        self.assertEqual(overview["current_round"], 2)
        self.assertTrue(overview["lease_active"])

        # 甲的旧 token 回执也被拒绝，任务不会被旧凭据完成。
        with self.assertRaises(HTTPException) as err:
            acknowledge(jid, Receipt(token=lease_a["token"]))
        self.assertEqual(err.exception.status_code, 409)
        # 甲的过期 token 不能做现场核实。
        with self.assertRaises(HTTPException) as err:
            attestation(jid, Attestation(
                token=lease_a["token"], round=1, kind=df.VERIFY_ON_SITE,
                event_ref=self.event, arrived_at=arrive,
            ))
        self.assertEqual(err.exception.status_code, 409)
        # 乙的新租约仍有效，可正常登记解救。
        self.assertTrue(record_rescue(jid, RescueIn(token=lease_b["token"]))["ok"])

    # ---- 同梯另一次救援的证明不能混入 -----------------------------------------
    def test_other_event_attestation_cannot_mix_in(self):
        job = self.enqueue_event("RADIO-017")
        other = self.enqueue_event("RADIO-018")
        lease = self.claim_as("甲班")  # 领到最早入队的 RADIO-017
        lease_other = self.claim_as("甲班")  # 再领 RADIO-018

        # 事件编号不匹配：拒绝混入。
        with self.assertRaises(HTTPException) as err:
            attestation(job["id"], Attestation(
                token=lease["token"], round=1, kind=df.PROOF_ON_SITE,
                event_ref="RADIO-018", arrived_at=BASE_TS + 10,
            ))
        self.assertEqual(err.exception.status_code, 409)
        # 正确归档到另一事件后，两个事件的凭据互不串扰。
        attestation(other["id"], Attestation(
            token=lease_other["token"], round=1, kind=df.PROOF_ON_SITE,
            event_ref="RADIO-018", arrived_at=BASE_TS + 10,
        ))
        self.assertEqual(list_attestations(job["id"]), [])
        self.assertEqual(len(list_attestations(other["id"])), 1)
        self.assertFalse(response_time(job["id"])["available"])
        self.assertTrue(response_time(other["id"])["available"])

    # ---- 伪造轮次与错误 token 被拒绝 ------------------------------------------
    def test_forged_round_and_token_rejected(self):
        job = self.enqueue_event()
        jid = job["id"]
        lease = self.claim_as("甲班")
        # 不存在的未来轮次。
        with self.assertRaises(HTTPException):
            attestation(jid, Attestation(
                token=lease["token"], round=9, kind=df.PROOF_ON_SITE,
                event_ref=self.event, arrived_at=BASE_TS,
            ))
        # 原轮次但 token 不符。
        with self.assertRaises(HTTPException):
            attestation(jid, Attestation(
                token="forged-token", round=1, kind=df.PROOF_ON_SITE,
                event_ref=self.event, arrived_at=BASE_TS,
            ))
        self.assertEqual(list_attestations(jid), [])

    # ---- 解救重放幂等 ---------------------------------------------------------
    def test_rescue_replay_is_idempotent(self):
        job = self.enqueue_event()
        jid = job["id"]
        lease = self.claim_as("乙班")
        first = record_rescue(jid, RescueIn(token=lease["token"], detail="首次解救"))
        replay = record_rescue(jid, RescueIn(token=lease["token"], detail="重放"))
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["rescue"]["id"], first["rescue"]["id"])
        self.assertEqual(len(handoff_overview(jid)["rescues"]), 1)


if __name__ == "__main__":
    unittest.main()
