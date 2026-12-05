"""Flask web UI: cluster status, measured member db sizes, one-click recovery.

Endpoints
---------
GET  /            dashboard (auto-refreshes /api/state)
GET  /api/state   measured member sizes, alarms, current recovery run
POST /api/recover start (or retry) a recovery run in a background thread
"""
from __future__ import annotations

import os
import threading

from flask import Flask, jsonify, render_template

from .etcd_client import EtcdClient, NOSPACE
from .recovery import RecoveryEngine, STATE_RUNNING

ETCD_ENDPOINTS = [
    e.strip() for e in os.environ.get(
        "ETCD_ENDPOINTS",
        "http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383",
    ).split(",") if e.strip()
]
# Must match --quota-backend-bytes of the demo cluster.
QUOTA_BYTES = int(os.environ.get("ETCD_QUOTA_BYTES", str(8 * 1024 * 1024)))
PROBE_PREFIX = os.environ.get("RECOVERY_PROBE_PREFIX", "/recovery/probe/")


def create_app() -> Flask:
    app = Flask(__name__)
    client = EtcdClient(ETCD_ENDPOINTS)
    engine = RecoveryEngine(client, QUOTA_BYTES, PROBE_PREFIX)

    def build_state() -> dict:
        members = []
        alarms: list[dict] = []
        cluster_error = ""
        try:
            members = [m.as_dict() for m in client.member_statuses()]
        except Exception as exc:  # noqa: BLE001 - UI must keep rendering
            cluster_error = str(exc)
        try:
            alarms = client.alarm_list()
        except Exception as exc:  # noqa: BLE001
            cluster_error = cluster_error or str(exc)

        nospace = any(a.get("alarm") in (NOSPACE, 1) for a in alarms)
        over_quota = [
            m["name"] for m in members
            if m.get("reachable") and m.get("db_size", 0) >= QUOTA_BYTES
        ]
        unreachable = [m["name"] for m in members if not m.get("reachable")]
        if cluster_error and not members:
            health = "down"
        elif unreachable:
            health = "degraded"
        elif nospace or over_quota:
            health = "alarm"
        else:
            health = "healthy"

        return {
            "quota_bytes": QUOTA_BYTES,
            "endpoints": ETCD_ENDPOINTS,
            "health": health,
            "nospace": nospace,
            "alarms": alarms,
            "unreachable_members": unreachable,
            "over_quota_members": over_quota,
            "members": members,
            "cluster_error": cluster_error,
            "recovery": engine.get_state().as_dict(),
        }

    @app.get("/")
    def dashboard():
        return render_template(
            "dashboard.html",
            quota_bytes=QUOTA_BYTES,
            endpoints=ETCD_ENDPOINTS,
        )

    @app.get("/api/state")
    def api_state():
        return jsonify(build_state())

    @app.post("/api/recover")
    def api_recover():
        if engine.is_running():
            return jsonify({"accepted": False,
                            "message": "已有恢复任务在执行中"}), 409

        def worker() -> None:
            engine.run()

        threading.Thread(target=worker, name="etcd-recovery",
                         daemon=True).start()
        return jsonify({"accepted": True,
                        "message": "恢复任务已启动，可重试未完成的步骤"})

    return app


if __name__ == "__main__":
    create_app().run(host="0.0.0.0",
                     port=int(os.environ.get("WEB_PORT", "5000")))
