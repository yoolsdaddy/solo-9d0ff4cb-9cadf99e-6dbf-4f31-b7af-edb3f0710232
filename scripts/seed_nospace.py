"""Drive the demo cluster into a real NOSPACE alarm.

Strategy
--------
* write a few "business" keys first - these must survive recovery;
* keep rewriting a small set of bulk keys with fresh values. Every rewrite
  creates a new boltdb revision while old revisions remain on disk, so the
  backend file grows until it hits --quota-backend-bytes;
* stop as soon as a write is rejected with NOSPACE and report the alarm.

The script never deletes anything, so all live keys stay in place and the
later recovery only compacts history + defragments.
"""
from __future__ import annotations

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.etcd_client import EtcdClient, EtcdError  # noqa: E402

ENDPOINTS = [e.strip() for e in os.environ.get(
    "ETCD_ENDPOINTS",
    "http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383",
).split(",") if e.strip()]
BULK_KEYS = int(os.environ.get("SEED_BULK_KEYS", "8"))
BLOB_BYTES = int(os.environ.get("SEED_BLOB_BYTES", str(256 * 1024)))
MAX_ROUNDS = int(os.environ.get("SEED_MAX_ROUNDS", "20000"))


def main() -> int:
    client = EtcdClient(ENDPOINTS)
    try:
        anchor = client._first_reachable()
    except EtcdError as exc:
        print(f"[seed] etcd 不可达：{exc.message}", file=sys.stderr)
        return 2
    print(f"[seed] 连接集群成功，锚点端点 {anchor}")

    # 1. business keys that recovery must preserve
    try:
        for i in range(5):
            key = f"/biz/order/{1000 + i}".encode()
            client.put(key, f"order-{i}-must-survive".encode(), anchor)
        print("[seed] 已写入 5 个业务键 /biz/order/1000..1004（恢复后必须仍在）")
    except EtcdError as exc:
        if exc.is_nospace:
            # A previous demo run left the cluster in NOSPACE; the business
            # keys already exist from that run, so just report and exit.
            print("[seed] 集群当前已处于 NOSPACE，无需再次填充；"
                  "直接在网页点击“启动恢复 / 重试”即可。")
            time.sleep(0.5)
            for m in client.member_statuses():
                if m.reachable:
                    print(f"       {m.name:8s} dbSize={m.db_size:>10,} 字节")
            return 0
        raise

    blob = os.urandom(BLOB_BYTES)
    rounds = 0
    rejected = False
    for rounds in range(1, MAX_ROUNDS + 1):
        # unique payload each round => a brand-new revision on disk
        payload = blob + rounds.to_bytes(8, "big")
        try:
            client.put(f"/seed/bulk/{rounds % BULK_KEYS}".encode(),
                       payload, anchor)
        except EtcdError as exc:
            if exc.is_nospace:
                rejected = True
                print(f"[seed] 第 {rounds} 轮写入被拒绝：{exc.message}")
                break
            raise
        if rounds % 25 == 0:
            status = client.status(anchor)
            size = int(status.get("dbSize", 0))
            print(f"[seed] 轮次 {rounds:5d}  dbSize={size:>10,} 字节")

    # give every member a moment to materialise the alarm
    time.sleep(1.0)
    alarms = client.alarm_list()
    members = client.member_statuses()
    print("\n[seed] 告警列表：")
    for a in alarms:
        print(f"       memberID={a.get('memberID')} alarm={a.get('alarm')}")
    print("[seed] 各成员实测库大小：")
    for m in members:
        if m.reachable:
            print(f"       {m.name:8s} dbSize={m.db_size:>10,} 字节")
        else:
            print(f"       {m.name:8s} 不可达：{m.error}")

    if rejected or alarms:
        print("\n[seed] NOSPACE 已触发：现在打开网页点击“启动恢复 / 重试”。")
        return 0
    print("\n[seed] 未触发 NOSPACE（配额可能偏大），请检查配额配置。",
          file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
