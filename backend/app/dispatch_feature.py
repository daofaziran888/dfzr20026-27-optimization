"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

过期租约被接办后保留完整轮次历史：
- 每次领取生成新轮次（round），旧轮次进入 lease_history，持有人不再被覆盖式抹掉；
- 到场证明（历史轮次事实，过期凭据可交回）与现场核实（当前持租人核实）分表分类存储；
- 解救只允许当前有效租约录入，过期凭据一律拒绝；
- 所有写操作按 (事件, 轮次, 类型) 幂等，重放旧请求不改变当前持有人与租约。
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

PROOF_ON_SITE = "到场证明"
VERIFY_ON_SITE = "现场核实"
ATTESTATION_KINDS = (PROOF_ON_SITE, VERIFY_ON_SITE)


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Attestation(BaseModel):
    """到场事实凭据：到场证明（可来自历史轮次）或现场核实（仅当前持租人）。"""

    token: str = Field(min_length=1, max_length=100)
    round: int = Field(ge=1, description="凭据签署时的租约轮次（原轮次）")
    kind: str = Field(description="到场证明 或 现场核实")
    event_ref: str = Field(min_length=1, max_length=100, description="所属事件编号，必须与投递编号一致")
    arrived_at: float | None = Field(default=None, description="实际到场时间（epoch 秒），缺失时作待核处理")
    evidence: str = Field(default="", max_length=2000, description="证明材料摘要")
    worker: str | None = Field(default=None, max_length=100, description="到场人；凭历史租约可校验时以租约记录为准")


class RescueIn(BaseModel):
    """解救登记：只有当前有效租约的持有人可以录入。"""

    token: str = Field(min_length=1, max_length=100)
    detail: str = Field(default="", max_length=2000)
    rescue_at: float | None = Field(default=None, description="解救完成时间（epoch 秒）")


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            _ensure_columns(conn)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS lease_history ("
                "id INTEGER PRIMARY KEY,"
                "job_id INTEGER NOT NULL,"
                "round INTEGER NOT NULL,"
                "worker TEXT NOT NULL,"
                "token TEXT NOT NULL,"
                "leased_at REAL NOT NULL,"
                "expires REAL NOT NULL,"
                "released_at REAL,"
                "UNIQUE(job_id, round)"
                ")"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS attestations ("
                "id INTEGER PRIMARY KEY,"
                "job_id INTEGER NOT NULL,"
                "round INTEGER NOT NULL,"
                "kind TEXT NOT NULL,"
                "worker TEXT NOT NULL,"
                "event_ref TEXT NOT NULL,"
                "arrived_at REAL,"
                "evidence TEXT NOT NULL DEFAULT '',"
                "status TEXT NOT NULL DEFAULT '已归档',"
                "created_at REAL NOT NULL,"
                "UNIQUE(job_id, round, kind)"
                ")"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS rescue_actions ("
                "id INTEGER PRIMARY KEY,"
                "job_id INTEGER NOT NULL,"
                "round INTEGER NOT NULL,"
                "worker TEXT NOT NULL,"
                "detail TEXT NOT NULL DEFAULT '',"
                "rescue_at REAL,"
                "created_at REAL NOT NULL,"
                "UNIQUE(job_id, round)"
                ")"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _ensure_columns(conn):
    """为旧库补列：轮次与入队时间。"""
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
    if "round" not in columns:
        conn.execute("ALTER TABLE deliveries ADD COLUMN round INTEGER NOT NULL DEFAULT 1")
    if "created_at" not in columns:
        conn.execute("ALTER TABLE deliveries ADD COLUMN created_at REAL")


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        round=row["round"] or 1,
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        now = time.time()
        conn.execute(
            "INSERT INTO deliveries(reference,message,round,created_at) VALUES (?,?,1,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, now),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id,round FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        expires = now + 60
        prior = conn.execute(
            "SELECT COUNT(*) AS c FROM lease_history WHERE job_id=?", (row["id"],)
        ).fetchone()["c"]
        # 首次领取即第 1 轮；过期接办才开启下一轮。
        next_round = 1 if prior == 0 else (row["round"] or 1) + 1
        # 旧轮次收尾进历史，再开启新轮次；历史事实（到场证明等）不受影响。
        conn.execute(
            "UPDATE lease_history SET released_at=? WHERE job_id=? AND released_at IS NULL",
            (now, row["id"]),
        )
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=?,round=? WHERE id=?",
            (item.worker, token, expires, next_round, row["id"]),
        )
        conn.execute(
            "INSERT INTO lease_history(job_id,round,worker,token,leased_at,expires) "
            "VALUES (?,?,?,?,?,?)",
            (row["id"], next_round, item.worker, token, now, expires),
        )
        return dict(id=row["id"], token=token, expires=expires, round=next_round)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")


def _attestation_dict(row):
    return dict(
        id=row["id"],
        round=row["round"],
        kind=row["kind"],
        worker=row["worker"],
        event_ref=row["event_ref"],
        arrived_at=row["arrived_at"],
        evidence=row["evidence"],
        status=row["status"],
        created_at=row["created_at"],
    )


@router.post("/jobs/{job_id}/attestation")
def submit_attestation(job_id: int, item: Attestation):
    """归档到场事实。

    到场证明允许历史轮次凭旧 token 交回（token 只用于校验原轮次身份，不恢复任何租约权利）；
    现场核实必须是当前有效租约持有人。重放同一 (事件, 轮次, 类型) 请求幂等返回，
    绝不修改当前持有人或租约。
    """
    if item.kind not in ATTESTATION_KINDS:
        raise HTTPException(422, detail="凭据类型必须是「到场证明」或「现场核实」")
    with database() as conn:
        now = time.time()
        job = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if job is None:
            raise HTTPException(404, "投递不存在")
        # 事件隔离：同梯另一次救援的证明不得混入本事件。
        if job["reference"] != item.event_ref:
            raise HTTPException(409, detail="证明所属事件与该投递不一致，已拒绝混入")
        if item.round > (job["round"] or 1):
            raise HTTPException(409, detail="轮次不存在，无法归档")

        worker = item.worker
        if item.kind == VERIFY_ON_SITE:
            # 现场核实是当前租约下的动作：必须持当前有效 token。
            if (
                item.round != job["round"]
                or job["token"] != item.token
                or (job["expires"] or 0) <= now
            ):
                raise HTTPException(409, detail="现场核实需要当前有效租约，过期凭据不能核实")
            worker = job["worker"]
        else:
            # 到场证明：在租约历史中校验“原轮次 + 原 token”，过期也允许交回事实。
            history = conn.execute(
                "SELECT * FROM lease_history WHERE job_id=? AND round=? AND token=?",
                (job_id, item.round, item.token),
            ).fetchone()
            if history is None:
                raise HTTPException(409, detail="凭据与原轮次租约不符，无法归档到场证明")
            worker = history["worker"]

        existing = conn.execute(
            "SELECT * FROM attestations WHERE job_id=? AND round=? AND kind=?",
            (job_id, item.round, item.kind),
        ).fetchone()
        if existing is not None:
            if existing["status"] == "待核" and item.arrived_at is not None:
                # 稍后补全时间/材料的证明：只升级该条待核记录，仍不触碰租约。
                conn.execute(
                    "UPDATE attestations SET arrived_at=?,evidence=?,status='已归档' WHERE id=?",
                    (item.arrived_at, item.evidence, existing["id"]),
                )
                row = conn.execute(
                    "SELECT * FROM attestations WHERE id=?", (existing["id"],)
                ).fetchone()
                return dict(ok=True, replayed=False, attestation=_attestation_dict(row))
            # 纯重放：原样返回，持有人与租约保持不变。
            return dict(ok=True, replayed=True, attestation=_attestation_dict(existing))

        status = "已归档" if item.arrived_at is not None else "待核"
        cur = conn.execute(
            "INSERT INTO attestations(job_id,round,kind,worker,event_ref,arrived_at,"
            "evidence,status,created_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (job_id, item.round, item.kind, worker, item.event_ref, item.arrived_at,
             item.evidence, status, now),
        )
        row = conn.execute("SELECT * FROM attestations WHERE id=?", (cur.lastrowid,)).fetchone()
        return dict(ok=True, replayed=False, attestation=_attestation_dict(row))


@router.get("/jobs/{job_id}/attestations")
def list_attestations(job_id: int):
    with database() as conn:
        if conn.execute("SELECT 1 FROM deliveries WHERE id=?", (job_id,)).fetchone() is None:
            raise HTTPException(404, "投递不存在")
        rows = conn.execute(
            "SELECT * FROM attestations WHERE job_id=? ORDER BY round, id", (job_id,)
        ).fetchall()
        return [_attestation_dict(row) for row in rows]


@router.post("/jobs/{job_id}/rescue")
def record_rescue(job_id: int, item: RescueIn):
    """登记解救：仅当前有效租约持有人可录入；过期凭据不能录入之后的解救。"""
    with database() as conn:
        now = time.time()
        job = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if job is None:
            raise HTTPException(404, "投递不存在")
        if job["token"] != item.token or (job["expires"] or 0) <= now:
            raise HTTPException(409, detail="租约无效或已过期，过期凭据不能录入解救，请由当前持租人登记")
        existing = conn.execute(
            "SELECT * FROM rescue_actions WHERE job_id=? AND round=?",
            (job_id, job["round"]),
        ).fetchone()
        if existing is not None:
            return dict(ok=True, replayed=True, rescue=_rescue_dict(existing))
        cur = conn.execute(
            "INSERT INTO rescue_actions(job_id,round,worker,detail,rescue_at,created_at) "
            "VALUES (?,?,?,?,?,?)",
            (job_id, job["round"], job["worker"], item.detail, item.rescue_at, now),
        )
        row = conn.execute("SELECT * FROM rescue_actions WHERE id=?", (cur.lastrowid,)).fetchone()
        return dict(ok=True, replayed=False, rescue=_rescue_dict(row))


def _rescue_dict(row):
    return dict(
        id=row["id"],
        round=row["round"],
        worker=row["worker"],
        detail=row["detail"],
        rescue_at=row["rescue_at"],
        created_at=row["created_at"],
    )


@router.get("/jobs/{job_id}/handoff")
def handoff_overview(job_id: int):
    """接办视图：资料不足也明确可继续现场处置，并列出待核缺项与当前可补救人。"""
    with database() as conn:
        job = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if job is None:
            raise HTTPException(404, "投递不存在")
        now = time.time()
        attestations = [
            _attestation_dict(row)
            for row in conn.execute(
                "SELECT * FROM attestations WHERE job_id=? ORDER BY round, id", (job_id,)
            )
        ]
        rescues = [
            _rescue_dict(row)
            for row in conn.execute(
                "SELECT * FROM rescue_actions WHERE job_id=? ORDER BY round, id", (job_id,)
            )
        ]
        confirmed = [a for a in attestations if a["status"] == "已归档"]
        missing: list[dict] = []
        for attestation in attestations:
            if attestation["status"] == "待核":
                gap = [name for name in ("arrived_at",) if attestation.get(name) is None]
                missing.append({
                    "item": "到场证明待核",
                    "round": attestation["round"],
                    "worker": attestation["worker"],
                    "missing_fields": gap,
                })
        if not confirmed:
            missing.append({"item": "到场事实", "reason": "尚无含到场时间的已归档证明或核实"})
        if not rescues:
            missing.append({"item": "解救记录", "reason": "解救尚未登记"})

        lease_active = bool(job["token"]) and (job["expires"] or 0) > now
        return {
            "event_ref": job["reference"],
            "current_round": job["round"] or 1,
            "current_holder": job["worker"],
            "lease_active": lease_active,
            "lease_expires": job["expires"],
            "can_proceed": True,
            "data_sufficient": bool(confirmed),
            "rescue_eligible_worker": job["worker"] if lease_active else None,
            "attestations": attestations,
            "rescues": rescues,
            "missing": missing,
        }


@router.get("/jobs/{job_id}/response-time")
def response_time(job_id: int):
    """响应时长取最早一次已归档实际到场，并注明取自哪个轮次/班组/凭据类型。"""
    with database() as conn:
        job = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if job is None:
            raise HTTPException(404, "投递不存在")
        source = conn.execute(
            "SELECT * FROM attestations WHERE job_id=? AND status='已归档' "
            "AND arrived_at IS NOT NULL ORDER BY arrived_at, round LIMIT 1",
            (job_id,),
        ).fetchone()
        if source is None:
            return {
                "event_ref": job["reference"],
                "available": False,
                "reason": "尚无含到场时间的已归档到场事实，响应时长待核",
            }
        baseline = job["created_at"]
        result = {
            "event_ref": job["reference"],
            "available": True,
            "source_round": source["round"],
            "source_worker": source["worker"],
            "source_kind": source["kind"],
            "arrived_at": source["arrived_at"],
            "event_started_at": baseline,
        }
        if baseline is not None:
            result["response_seconds"] = round(source["arrived_at"] - baseline, 2)
            result["response_minutes"] = round((source["arrived_at"] - baseline) / 60, 2)
        return result
