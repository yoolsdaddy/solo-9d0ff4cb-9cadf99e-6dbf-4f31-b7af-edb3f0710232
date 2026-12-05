"""State machine that recovers an etcd cluster from a NOSPACE alarm.

Recovery steps, all performed live against the running cluster:

  1. snapshot the current cluster revision and count live keys;
  2. compact history up to the latest revision (drops superseded revisions);
  3. defragment each member individually (boltdb reclaims free pages);
  4. re-measure every member's real db size against the configured quota;
  5. disarm the NOSPACE alarm cluster-wide;
  6. write a unique probe key and read it back - the write is the real proof
     that the quota-enforcement gate is open again;
  7. re-count keys to show the existing key space is preserved.

The alarm is only cleared once *every* reachable member is below quota. A
missing member keeps the alarm in place and the run ends in BLOCKED with the
offending member named, so the operator can fix it and press retry - every
step is idempotent and safe to re-run.
"""
from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .etcd_client import EtcdClient, EtcdError

STATE_IDLE = "idle"
STATE_RUNNING = "running"
STATE_RECOVERED = "recovered"
STATE_BLOCKED = "blocked"
STATE_FAILED = "failed"


@dataclass
class RecoveryState:
    state: str = STATE_IDLE
    started_at: float = 0.0
    finished_at: float = 0.0
    steps: list[dict[str, Any]] = field(default_factory=list)
    summary: str = ""
    probe_key: str = ""
    probe_value: str = ""
    probe_readback_ok: bool = False
    nospace_after: bool = False
    stuck_members: list[dict[str, Any]] = field(default_factory=list)
    member_sizes_before: list[dict[str, Any]] = field(default_factory=list)
    member_sizes_after: list[dict[str, Any]] = field(default_factory=list)
    keys_before: int = -1
    keys_after: int = -1
    compacted_revision: int = -1

    def as_dict(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "elapsed": (self.finished_at or time.time()) - self.started_at
            if self.started_at else 0,
            "steps": self.steps,
            "summary": self.summary,
            "probe_key": self.probe_key,
            "probe_value": self.probe_value,
            "probe_readback_ok": self.probe_readback_ok,
            "nospace_after": self.nospace_after,
            "stuck_members": self.stuck_members,
            "member_sizes_before": self.member_sizes_before,
            "member_sizes_after": self.member_sizes_after,
            "keys_before": self.keys_before,
            "keys_after": self.keys_after,
            "compacted_revision": self.compacted_revision,
        }


class RecoveryEngine:
    def __init__(self, client: EtcdClient, quota_bytes: int,
                 probe_prefix: str = "/recovery/probe/"):
        self.client = client
        self.quota_bytes = int(quota_bytes)
        self.probe_prefix = probe_prefix
        self._lock = threading.Lock()
        self._rs = RecoveryState()

    # -------------------------------------------------------------- helpers
    def get_state(self) -> RecoveryState:
        # Always return the single shared object: the web layer keeps a
        # reference to the engine, never to a particular run's state object,
        # so runs must mutate this instance in place instead of replacing it.
        with self._lock:
            return self._rs

    def is_running(self) -> bool:
        with self._lock:
            return self._rs.state == STATE_RUNNING

    def _new_run(self) -> RecoveryState:
        rs = self._rs
        rs.state = STATE_RUNNING
        rs.started_at = time.time()
        rs.finished_at = 0.0
        rs.steps = []
        rs.summary = ""
        rs.probe_key = ""
        rs.probe_value = ""
        rs.probe_readback_ok = False
        rs.nospace_after = False
        rs.stuck_members = []
        rs.member_sizes_before = []
        rs.member_sizes_after = []
        rs.keys_before = -1
        rs.keys_after = -1
        rs.compacted_revision = -1
        return rs

    @staticmethod
    def _log(rs: RecoveryState, level: str, title: str,
             detail: str = "") -> None:
        rs.steps.append({
            "at": time.strftime("%H:%M:%S"),
            "level": level,
            "title": title,
            "detail": detail,
        })

    def _slim(self, members: list) -> list[dict[str, Any]]:
        return [{
            "name": m.name,
            "member_id": m.member_id,
            "reachable": m.reachable,
            "db_size": m.db_size,
            "error": m.error,
            "over_quota": m.reachable and m.db_size >= self.quota_bytes,
        } for m in members]

    # ------------------------------------------------------------------ run
    def run(self) -> RecoveryState:
        if not self._lock.acquire(blocking=False):
            return self._rs
        rs = self._new_run()
        try:
            self._recover(rs)
        except EtcdError as exc:
            rs.state = STATE_FAILED
            rs.summary = f"etcd 调用失败：{exc.message}"
            self._log(rs, "error", "恢复中断", exc.message)
        except Exception as exc:  # pragma: no cover - defensive
            rs.state = STATE_FAILED
            rs.summary = f"未知错误：{exc}"
            self._log(rs, "error", "恢复中断", repr(exc))
        finally:
            rs.finished_at = time.time()
            self._lock.release()
        return rs

    def _recover(self, rs: RecoveryState) -> None:
        client = self.client
        log = lambda level, title, detail="": self._log(rs, level, title, detail)

        # 0. alarm / liveness pre-check --------------------------------------
        try:
            nospace = client.has_nospace()
        except EtcdError as exc:
            rs.state = STATE_FAILED
            rs.summary = "集群完全不可达，无法开始恢复"
            log("error", "无法连接集群", exc.message)
            return
        if nospace:
            log("warn", "检测到 NOSPACE 告警", "集群处于配额保护，写入被拒绝")
        else:
            log("info", "当前没有 NOSPACE 告警",
                "仍可执行整理流程（压缩 + 碎片整理）")

        members_before = client.member_statuses()
        rs.member_sizes_before = self._slim(members_before)
        for m in members_before:
            if m.reachable:
                log("info", f"成员 {m.name} 整理前状态",
                    f"dbSize={m.db_size} 字节（配额 {self.quota_bytes}），"
                    f"revision={m.revision}")
            else:
                log("warn", f"成员 {m.name} 不可达", m.error)

        # 1. cluster revision / key count from a reachable member ------------
        anchor = next((m for m in members_before if m.reachable), None)
        if anchor is None:
            rs.state = STATE_BLOCKED
            rs.stuck_members = [
                {"name": m.name, "reason": "成员失联", "detail": m.error}
                for m in members_before
            ]
            rs.summary = "没有任何可达成员，恢复无法进行"
            log("error", "全部成员失联", "请先恢复至少一个成员后重试")
            return
        revision = anchor.revision
        try:
            rs.keys_before = client.count_keys(anchor.client_urls[0])
        except EtcdError as exc:
            log("warn", "键计数失败，继续恢复", exc.message)
        log("info", "取得集群当前修订版本", f"revision={revision}，"
            f"现有键数量={rs.keys_before}")

        # 2. compact historical revisions ------------------------------------
        if revision > 0:
            try:
                client.compact(revision, physical=False)
                rs.compacted_revision = revision
                log("ok", "历史修订压缩完成",
                    f"已压缩至 revision {revision}，旧版本被丢弃")
            except EtcdError as exc:
                if exc.already_compacted:
                    rs.compacted_revision = revision
                    log("info", "该修订版本已压缩过（重试场景），跳过",
                        exc.message)
                else:
                    raise
        else:
            log("info", "无需压缩", "集群还没有任何修订")

        # 3. defragment each member individually -----------------------------
        for m in members_before:
            if not m.reachable:
                log("warn", f"成员 {m.name} 失联，跳过其碎片整理",
                    "该成员恢复在线后需重新执行本流程")
                continue
            try:
                client.defragment(m.client_urls[0])
                log("ok", f"成员 {m.name} 碎片整理完成",
                    "boltdb 已重写并回收空闲页")
            except EtcdError as exc:
                log("error", f"成员 {m.name} 碎片整理失败", exc.message)

        # 4. re-measure and judge every member against the quota -------------
        members_after = client.member_statuses()
        rs.member_sizes_after = self._slim(members_after)
        stuck: list[dict[str, Any]] = []
        for m in members_after:
            if not m.reachable:
                stuck.append({"name": m.name,
                              "reason": "成员失联",
                              "detail": m.error})
                log("error", f"成员 {m.name} 仍然失联", m.error)
                continue
            pct = (m.db_size * 100 // self.quota_bytes) if self.quota_bytes else 0
            if m.db_size >= self.quota_bytes:
                stuck.append({
                    "name": m.name,
                    "reason": "库大小仍不低于配额",
                    "detail": f"dbSize={m.db_size} >= 配额 {self.quota_bytes}",
                })
                log("error", f"成员 {m.name} 库大小未降到配额以下",
                    f"dbSize={m.db_size}（{pct}%），配额={self.quota_bytes}")
            else:
                log("ok", f"成员 {m.name} 库大小达标",
                    f"dbSize={m.db_size}（{pct}%）< 配额 {self.quota_bytes}")

        if stuck:
            # Keep the alarm in place; tell the operator exactly who is stuck.
            rs.state = STATE_BLOCKED
            rs.stuck_members = stuck
            try:
                rs.nospace_after = client.has_nospace()
            except EtcdError:
                rs.nospace_after = True
            names = "、".join(s["name"] for s in stuck)
            rs.summary = (f"告警保留：以下成员未达标，恢复卡在 {names}；"
                          f"处理后可点击重试")
            log("warn", "未解除 NOSPACE 告警",
                "存在失联成员或库大小未低于配额的成员，告警按要求保留")
            return

        # 5. all members healthy and under quota - disarm the alarm ----------
        client.alarm_disarm()
        time.sleep(0.5)
        rs.nospace_after = client.has_nospace()
        if rs.nospace_after:
            rs.state = STATE_BLOCKED
            rs.summary = "库大小已达标但告警仍被 etcd 重新触发，请重试"
            log("error", "告警解除后仍然存在", "etcd 重新触发了 NOSPACE")
            return
        log("ok", "NOSPACE 告警已集群级解除", "所有成员库大小均低于配额")

        # 6. probe write + readback: the real proof recovery worked ----------
        probe_value = f"{uuid.uuid4().hex}-{int(time.time())}"
        probe_key = f"{self.probe_prefix}{uuid.uuid4().hex}"
        rs.probe_key, rs.probe_value = probe_key, probe_value
        try:
            client.put(probe_key, probe_value)
            log("ok", "探针写入成功", f"key={probe_key}")
        except EtcdError as exc:
            rs.state = STATE_BLOCKED
            rs.summary = "告警已清除但探针写入仍被拒绝，恢复未完成，可重试"
            log("error", "探针写入失败", exc.message)
            return
        readback = client.get(probe_key)
        rs.probe_readback_ok = readback == probe_value.encode()
        if not rs.probe_readback_ok:
            rs.state = STATE_BLOCKED
            rs.summary = "探针写入后读回值不一致，恢复未确认，可重试"
            log("error", "探针读回校验失败",
                f"期望 {probe_value!r}，实际 {readback!r}")
            return
        log("ok", "探针读回校验通过",
            f"读回值与写入值一致：{probe_value}")

        # 7. key space preservation check ------------------------------------
        try:
            rs.keys_after = client.count_keys()
        except EtcdError as exc:
            log("warn", "恢复后键计数失败", exc.message)
        if rs.keys_before >= 0 and rs.keys_after >= 0:
            # +1 for the probe key itself; nothing else should have vanished.
            expected = rs.keys_before + 1
            if rs.keys_after == expected:
                log("ok", "现有键值全部保留",
                    f"键数量 {rs.keys_before} -> {rs.keys_after}"
                    f"（含新增探针 1 个）")
            else:
                log("warn", "键数量与预期不符",
                    f"期望 {expected}，实际 {rs.keys_after}")

        rs.state = STATE_RECOVERED
        rs.summary = (f"恢复完成：压缩至 revision {revision}，各成员碎片整理后"
                      f"均低于配额，告警已清除，探针写入并读回成功")
        log("ok", "恢复完成", rs.summary)
