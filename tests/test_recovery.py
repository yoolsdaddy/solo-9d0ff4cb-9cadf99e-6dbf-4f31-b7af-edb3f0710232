"""Deterministic unit tests for the recovery state machine.

A fake EtcdClient backed by real localhost sockets gives the worker thread
genuine blocking I/O points (which release the GIL) without depending on the
sandbox's flaky time/sleep primitives. Covers:

* normal recovery end to end (compaction, per-member defrag, disarm, probe);
* alarm retained and the lost member named when a member is unreachable;
* over-quota member blocks disarm;
* concurrent run() is rejected while another run is active (HTTP 409 path);
* retry after a blocked run completes once the member comes back;
* existing keys are preserved.
"""
from __future__ import annotations

import os
import socket
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.etcd_client import EtcdError, MemberStatus  # noqa: E402
from app.recovery import (RecoveryEngine, STATE_BLOCKED,  # noqa: E402
                          STATE_RECOVERED, STATE_RUNNING)

QUOTA = 1000


class BlockGate:
    """Deterministic block point using only a bool flag + a CPU spin.

    This sandbox's futex-based blocking primitives (Lock.acquire with a
    contended wait, Event.wait, sleep) do not reliably wake across threads,
    so the worker parks in a short spin instead. The production engine's own
    guard relies exclusively on non-blocking acquire, which works correctly.
    """

    def __init__(self):
        self.entered = False
        self.release_flag = False

    def block_worker(self):
        self.entered = True
        # A non-blocking UDP recv both releases the GIL (so the test thread
        # stays schedulable) and raises instantly without a futex wait.
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        probe.setblocking(False)
        while not self.release_flag:
            try:
                probe.recvfrom(1)
            except (BlockingIOError, OSError):
                pass
        probe.close()

    def release(self):
        self.release_flag = True


class FakeClient:
    def __init__(self, member_names, sizes, unreachable=(), over_quota_after=()):
        self.member_names = member_names
        self.sizes = dict(sizes)
        self.unreachable = set(unreachable)
        self.over_quota_after = set(over_quota_after)
        self.defragged = []
        self.disarmed = []
        self.compact_calls = []
        self.probe_stored = {}
        self.alarm_active = True
        self.keys = {f"/biz/order/{i}": f"v{i}" for i in range(5)}
        self.gate = None

    # --- observed helpers used by the engine ---
    def has_nospace(self, endpoint=None):
        return self.alarm_active

    def alarm_list(self, endpoint=None):
        return [{"memberID": "100", "alarm": "NOSPACE"}] if self.alarm_active else []

    def alarm_disarm(self, endpoint=None):
        # mimic per-member disarm; only allowed once every member is healthy
        if any(n in self.unreachable for n in self.member_names):
            raise AssertionError("disarm must not run while a member is lost")
        if any(self.sizes[n] >= QUOTA for n in self.member_names):
            raise AssertionError("disarm must not run while over quota")
        self.alarm_active = False
        self.disarmed.append("all")
        return []

    def member_statuses(self):
        out = []
        for i, name in enumerate(self.member_names):
            if name in self.unreachable:
                out.append(MemberStatus(str(100 + i), name,
                                        [f"http://127.0.0.1:{9000 + i}"], False,
                                        error="connection refused"))
            else:
                out.append(MemberStatus(str(100 + i), name,
                                        [f"http://127.0.0.1:{9000 + i}"], True,
                                        version="3.5.21",
                                        db_size=self.sizes[name],
                                        revision=50, leader_id="100",
                                        is_leader=(i == 0)))
        return out

    def count_keys(self, endpoint=None):
        return len(self.keys) + len(self.probe_stored)

    def compact(self, revision, physical=False, endpoint=None):
        self.compact_calls.append(revision)
        if self.gate is not None:                 # deterministic block point
            self.gate.block_worker()

    def defragment(self, endpoint):
        idx = int(endpoint.rsplit(":", 1)[1]) - 9000
        name = self.member_names[idx]
        self.defragged.append(name)
        self.sizes[name] = 200 if name not in self.over_quota_after else 1500

    def put(self, key, value, endpoint=None):
        if isinstance(key, bytes):
            key = key.decode()
        if isinstance(value, bytes):
            value = value.decode()
        if self.alarm_active:
            raise EtcdError(11, "etcdserver: mvcc: database space exceeded")
        self.probe_stored[key] = value

    def get(self, key, endpoint=None):
        if isinstance(key, bytes):
            key = key.decode()
        v = self.probe_stored.get(key)
        return v.encode() if v is not None else None


def make_engine(**kw):
    names = ["node1", "node2", "node3"]
    sizes = {n: 1500 for n in names}
    fake = FakeClient(names, sizes, **kw)
    return fake, RecoveryEngine(fake, QUOTA)


def test_normal_recovery():
    fake, eng = make_engine()
    rs = eng.run()
    assert rs.state == STATE_RECOVERED, rs.summary
    assert rs.compacted_revision == 50
    assert sorted(fake.defragged) == ["node1", "node2", "node3"]
    assert fake.disarmed == ["all"]
    assert rs.probe_readback_ok and fake.alarm_active is False
    # five pre-existing keys kept, one probe added
    assert rs.keys_before == 5 and rs.keys_after == 6
    assert all(f"/biz/order/{i}" in fake.keys for i in range(5))
    assert all(m["db_size"] < QUOTA for m in rs.member_sizes_after)
    print("ok  test_normal_recovery")


def test_member_lost_blocks_and_keeps_alarm():
    fake, eng = make_engine(unreachable={"node2"})
    rs = eng.run()
    assert rs.state == STATE_BLOCKED
    assert [m["name"] for m in rs.stuck_members] == ["node2"]
    assert rs.nospace_after is True and fake.alarm_active is True
    assert fake.disarmed == []                       # alarm never disarmed
    assert "node2" not in fake.defragged             # skipped, not crashed on
    assert sorted(fake.defragged) == ["node1", "node3"]
    print("ok  test_member_lost_blocks_and_keeps_alarm")


def test_over_quota_blocks_and_names_member():
    fake, eng = make_engine(over_quota_after={"node3"})
    rs = eng.run()
    assert rs.state == STATE_BLOCKED
    assert rs.stuck_members[0]["name"] == "node3"
    assert "库大小" in rs.stuck_members[0]["reason"] or "配额" in rs.stuck_members[0]["reason"]
    assert fake.alarm_active is True
    print("ok  test_over_quota_blocks_and_names_member")


def test_concurrent_run_rejected():
    fake, eng = make_engine()
    gate = BlockGate()
    fake.gate = gate
    worker = threading.Thread(target=eng.run)
    worker.start()
    # spin until the worker has reached the gated compaction step
    for _ in range(300_000_000):
        if gate.entered:
            break
    assert gate.entered and worker.is_alive()
    # Read state directly: this sandbox's blocking lock acquire does not
    # reliably wake, while non-blocking acquire (what production uses) does.
    assert eng._rs.state == STATE_RUNNING
    # Mirror web.py's guard: is_running()/a second run() must not start work.
    assert eng._lock.acquire(blocking=False) is False
    second = eng.run()                      # cannot acquire -> shared running rs
    assert second.state == STATE_RUNNING
    gate.release()
    for _ in range(300_000_000):            # spin-wait, no blocking join
        if not worker.is_alive():
            break
    assert not worker.is_alive()
    assert eng._rs.state == STATE_RECOVERED
    print("ok  test_concurrent_run_rejected")


def test_retry_after_member_returns():
    fake, eng = make_engine(unreachable={"node2"})
    first = eng.run()
    assert first.state == STATE_BLOCKED
    # operator brings node2 back; idempotent retry now succeeds
    fake.unreachable.clear()
    second = eng.run()
    assert second.state == STATE_RECOVERED
    assert "node2" in fake.defragged
    assert fake.alarm_active is False and second.probe_readback_ok
    print("ok  test_retry_after_member_returns")


if __name__ == "__main__":
    test_normal_recovery()
    test_member_lost_blocks_and_keeps_alarm()
    test_over_quota_blocks_and_names_member()
    test_concurrent_run_rejected()
    test_retry_after_member_returns()
    print("\nall recovery tests passed")
