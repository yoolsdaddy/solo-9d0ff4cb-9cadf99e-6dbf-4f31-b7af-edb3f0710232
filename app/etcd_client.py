"""Minimal etcd v3 client built on top of etcd's built-in JSON gRPC-gateway.

Only the HTTP endpoint that every etcd member serves (e.g.
``http://127.0.0.1:2379/v3/kv/put``) is used, so no grpc/protobuf dependency
is required. Keys and values are transported base64 encoded as demanded by
the gateway; int64 fields arrive as strings and are converted locally.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass, field
from typing import Iterable

import requests

# AlarmType.NOSPACE in rpc.proto. The gateway may render enums either as
# their string name or as the numeric value, both are accepted on read.
NOSPACE = "NOSPACE"
NOSPACE_NUM = 1

DEFAULT_TIMEOUT = 5.0
DEFRAG_TIMEOUT = 120.0


class EtcdError(RuntimeError):
    """Any failure talking to etcd: transport error or non-200 gateway reply."""

    def __init__(self, code: int, message: str, http_status: int | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status

    @property
    def is_nospace(self) -> bool:
        text = (self.message or "").lower()
        return "nospace" in text or "database space exceeded" in text

    @property
    def already_compacted(self) -> bool:
        # etcdserver: mvcc: required revision has been compacted
        return "has been compacted" in (self.message or "").lower()


def b64e(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def b64d(data: str | None) -> bytes:
    return base64.b64decode(data) if data else b""


def _to_int(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


@dataclass
class MemberStatus:
    """Live, measured state of one cluster member."""

    member_id: str
    name: str
    client_urls: list[str]
    reachable: bool
    version: str = ""
    db_size: int = 0
    db_size_in_use: int = 0
    leader_id: str = ""
    is_leader: bool = False
    revision: int = 0
    errors: list[str] = field(default_factory=list)
    error: str = ""

    def as_dict(self) -> dict:
        return {
            "member_id": self.member_id,
            "name": self.name,
            "client_urls": self.client_urls,
            "reachable": self.reachable,
            "version": self.version,
            "db_size": self.db_size,
            "db_size_in_use": self.db_size_in_use,
            "leader_id": self.leader_id,
            "is_leader": self.is_leader,
            "revision": self.revision,
            "errors": self.errors,
            "error": self.error,
        }


class EtcdClient:
    def __init__(self, endpoints: Iterable[str], timeout: float = DEFAULT_TIMEOUT):
        self.endpoints = [e.rstrip("/") for e in endpoints if e]
        if not self.endpoints:
            raise ValueError("at least one etcd endpoint is required")
        self.timeout = timeout

    # ------------------------------------------------------------------ HTTP
    def _post(self, endpoint: str, path: str, body: dict | None = None,
              timeout: float | None = None) -> dict:
        url = endpoint + path
        try:
            resp = requests.post(url, json=body or {},
                                 timeout=timeout or self.timeout)
        except requests.RequestException as exc:
            raise EtcdError(-1, f"cannot connect to {url}: {exc}") from exc
        if resp.status_code != 200:
            try:
                payload = resp.json()
            except ValueError:
                payload = {}
            raise EtcdError(
                _to_int(payload.get("code"), resp.status_code),
                payload.get("message") or resp.text[:300],
                resp.status_code,
            )
        if not resp.content:
            return {}
        return resp.json()

    def _first_reachable(self) -> str:
        last_err: EtcdError | None = None
        for ep in self.endpoints:
            try:
                self._post(ep, "/v3/maintenance/status", {})
                return ep
            except EtcdError as exc:
                last_err = exc
        raise EtcdError(-1, f"no reachable etcd endpoint among "
                            f"{self.endpoints}: {last_err}")

    # ---------------------------------------------------------- maintenance
    def status(self, endpoint: str) -> dict:
        return self._post(endpoint, "/v3/maintenance/status", {})

    def member_list(self, endpoint: str | None = None) -> dict:
        ep = endpoint or self._first_reachable()
        return self._post(ep, "/v3/cluster/member/list", {})

    def alarm_list(self, endpoint: str | None = None) -> list[dict]:
        ep = endpoint or self._first_reachable()
        data = self._post(ep, "/v3/maintenance/alarm",
                          {"action": "GET", "memberID": "0"})
        return data.get("alarms", []) or []

    def alarm_disarm(self, endpoint: str | None = None) -> list[dict]:
        """Cluster-wide disarm of NOSPACE, one request per alarmed member.

        etcd's DEACTIVATE only deletes the alarm stored under the *exact*
        memberID supplied; the "memberID 0 means all members" convenience is
        implemented client-side by etcdctl. The grpc-gateway JSON route does
        not reproduce that expansion (a memberID of 0 arriving over JSON is
        indistinguishable from the proto zero value, and no wildcard alarm is
        stored), so we replicate etcdctl's behaviour here: list the active
        alarms and deactivate every alarmed member by its concrete ID.
        """
        ep = endpoint or self._first_reachable()
        active = [a for a in self.alarm_list(ep) if self._is_nospace_alarm(a)]
        remaining: list[dict] = []
        for alarm in active:
            data = self._post(ep, "/v3/maintenance/alarm",
                              {"action": "DEACTIVATE",
                               "memberID": str(alarm.get("memberID", "0")),
                               "alarm": NOSPACE})
            remaining.extend(data.get("alarms", []) or [])
        return remaining

    def compact(self, revision: int, physical: bool = False,
                endpoint: str | None = None) -> dict:
        ep = endpoint or self._first_reachable()
        return self._post(ep, "/v3/kv/compaction",
                          {"revision": str(revision), "physical": physical})

    def defragment(self, endpoint: str) -> dict:
        # Defrag blocks the member while it rewrites its boltdb file.
        return self._post(endpoint, "/v3/maintenance/defragment", {},
                          timeout=DEFRAG_TIMEOUT)

    # -------------------------------------------------------------------- KV
    def put(self, key: bytes | str, value: bytes | str,
            endpoint: str | None = None) -> dict:
        ep = endpoint or self._first_reachable()
        if isinstance(key, str):
            key = key.encode()
        if isinstance(value, str):
            value = value.encode()
        return self._post(ep, "/v3/kv/put",
                          {"key": b64e(key), "value": b64e(value)})

    def get(self, key: bytes | str, endpoint: str | None = None) -> bytes | None:
        ep = endpoint or self._first_reachable()
        if isinstance(key, str):
            key = key.encode()
        data = self._post(ep, "/v3/kv/range", {"key": b64e(key)})
        kvs = data.get("kvs") or []
        if not kvs:
            return None
        return b64d(kvs[0].get("value"))

    def count_keys(self, endpoint: str | None = None) -> int:
        """Count every live key via a full range (key '\\0', range_end '\\0')."""
        ep = endpoint or self._first_reachable()
        data = self._post(ep, "/v3/kv/range",
                          {"key": b64e(b"\x00"),
                           "range_end": b64e(b"\x00"),
                           "count_only": True})
        return _to_int(data.get("count"))

    # ------------------------------------------------------------- composite
    @staticmethod
    def _is_nospace_alarm(alarm: dict) -> bool:
        alarm_type = alarm.get("alarm")
        return alarm_type == NOSPACE or alarm_type == NOSPACE_NUM

    def has_nospace(self, endpoint: str | None = None) -> bool:
        return any(self._is_nospace_alarm(a) for a in self.alarm_list(endpoint))

    def member_statuses(self) -> list[MemberStatus]:
        """Measure every member individually against its own client URL.

        The per-member db size therefore reflects the on-disk boltdb file of
        that specific member, not a cluster-wide number.
        """
        try:
            anchor = self._first_reachable()
            listing = self.member_list(anchor)
            members = listing.get("members", []) or []
        except EtcdError as exc:
            # Cluster membership unavailable: fall back to configured endpoints
            return [
                MemberStatus(
                    member_id="", name=f"endpoint-{idx + 1}",
                    client_urls=[ep], reachable=False, error=exc.message,
                )
                for idx, ep in enumerate(self.endpoints)
            ]

        result: list[MemberStatus] = []
        for idx, member in enumerate(members):
            member_id = str(member.get("ID", ""))
            name = member.get("name") or f"member-{idx + 1}"
            urls = member.get("clientURLs", []) or []
            if not urls:
                result.append(MemberStatus(
                    member_id, name, urls, reachable=False,
                    error="member exposes no client URLs",
                ))
                continue
            target = urls[0]
            try:
                status = self.status(target)
                header = status.get("header", {}) or {}
                leader_id = str(status.get("leader", ""))
                result.append(MemberStatus(
                    member_id=member_id,
                    name=name,
                    client_urls=urls,
                    reachable=True,
                    version=status.get("version", ""),
                    db_size=_to_int(status.get("dbSize")),
                    db_size_in_use=_to_int(status.get("dbSizeInUse")),
                    leader_id=leader_id,
                    is_leader=bool(leader_id) and leader_id == member_id,
                    revision=_to_int(header.get("revision")),
                    errors=list(status.get("errors", []) or []),
                ))
            except EtcdError as exc:
                result.append(MemberStatus(
                    member_id, name, urls, reachable=False, error=exc.message,
                ))
        return result
