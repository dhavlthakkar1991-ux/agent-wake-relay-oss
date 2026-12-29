"""Agent Wake Relay: offline, fail-closed policy prototype.

No network, agent invocation, credential collection, merging or deployment.
Input event and verifier evidence must be independently acquired in a real adapter.
"""
from dataclasses import dataclass
import hashlib
import hmac
import json
import re
import sqlite3
from typing import Mapping

READY = re.compile(r"WAKE_REVIEW_READY_V1 repo=([A-Za-z0-9_.-]+) pr=([1-9][0-9]*) head=([0-9a-f]{40}) lane=([A-Za-z0-9_.-]+)")
VERDICT = re.compile(r"WAKE_REVIEW_VERDICT_V1 repo=([A-Za-z0-9_.-]+) pr=([1-9][0-9]*) head=([0-9a-f]{40}) verdict=(PASS|ISSUE|HOLD)")
SHA = re.compile(r"[0-9a-f]{40}")
FULL_NAME = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
MAX_BODY = 128 * 1024
MAX_SQLITE_INT = (1 << 63) - 1
MARKER_TOKEN = re.compile(r'[A-Za-z0-9_.-]+')


@dataclass(frozen=True)
class Policy:
    repository_id: int
    full_name: str
    lane: str
    # These are independently authenticated adapter identities, not GitHub usernames.
    author: str
    reviewer: str
    review_target: str
    author_target: str


@dataclass(frozen=True)
class Evidence:
    # Independently fetched state. Never construct from comment contents.
    repository_id: int
    pr: int
    head: str
    open_draft: bool
    role_identity: str
    correct_lane: bool
    exact_head_packet: bool
    comment_id: int
    delivery_id: str
    verdict: str | None = None
    active: bool = False
    owner_hold: bool = False
    within_window: bool = True
    useful_work: bool = True
    final_batch: bool = True
    seconds_to_fallback: int | None = None
    quota_available: bool = True


def signature(secret: bytes, raw: bytes) -> str:
    return "sha256=" + hmac.new(secret, raw, hashlib.sha256).hexdigest()


def decode_event(raw: bytes, supplied_signature: str, secret: bytes, event_type: str) -> dict:
    if not isinstance(secret, bytes) or not secret or not isinstance(raw, bytes) or len(raw) > MAX_BODY:
        raise ValueError("missing secret or oversized payload")
    if (not isinstance(supplied_signature, str)
            or not re.fullmatch(r"sha256=[0-9a-f]{64}", supplied_signature)
            or not hmac.compare_digest(signature(secret, raw), supplied_signature)):
        raise ValueError("invalid signature")
    if event_type != "issue_comment":
        raise ValueError("unsupported event")
    value = json.loads(raw, object_pairs_hook=_unique)
    if not isinstance(value, dict):
        raise ValueError("expected object")
    return value


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _positive_int(x):
    return type(x) is int and 0 < x <= MAX_SQLITE_INT


def _nonnegative_int(x):
    return type(x) is int and 0 <= x <= MAX_SQLITE_INT


def _is_allowed_text(x):
    return isinstance(x, str) and 0 < len(x) <= 120 and "\x00" not in x


def _valid_evidence(ev):
    if type(ev) is not Evidence:
        return False
    bool_fields = (
        ev.open_draft, ev.correct_lane, ev.exact_head_packet, ev.active,
        ev.owner_hold, ev.within_window, ev.useful_work, ev.final_batch,
        ev.quota_available,
    )
    return (
        all(type(value) is bool for value in bool_fields)
        and all(_positive_int(x) for x in (ev.repository_id, ev.pr, ev.comment_id))
        and isinstance(ev.head, str) and bool(SHA.fullmatch(ev.head))
        and _is_allowed_text(ev.role_identity) and _is_allowed_text(ev.delivery_id)
        and (ev.verdict is None or (type(ev.verdict) is str and ev.verdict in ("PASS", "ISSUE", "HOLD")))
        and (ev.seconds_to_fallback is None or _nonnegative_int(ev.seconds_to_fallback))
    )


class Relay:
    def __init__(self, db: str, policy: Policy):
        if (type(policy) is not Policy or not _positive_int(policy.repository_id)
                or not all(_is_allowed_text(x) for x in (
                    policy.full_name, policy.lane, policy.author, policy.reviewer,
                    policy.review_target, policy.author_target
                ))
                or not FULL_NAME.fullmatch(policy.full_name)
                or not MARKER_TOKEN.fullmatch(policy.lane)
                or any(part in {".", ".."} for part in policy.full_name.split("/"))
                or policy.author == policy.reviewer
                or policy.author_target == policy.review_target):
            raise ValueError("unsafe policy")
        self.policy = policy
        self.db = sqlite3.connect(db, timeout=5, isolation_level=None)
        self.db.execute("CREATE TABLE IF NOT EXISTS receipts (repo INTEGER NOT NULL, pr INTEGER NOT NULL, head TEXT NOT NULL, direction TEXT NOT NULL, lane TEXT NOT NULL, state TEXT NOT NULL, claimed_at INTEGER NOT NULL, PRIMARY KEY (repo,pr,head,direction))")
        self.db.execute("CREATE TABLE IF NOT EXISTS deliveries (delivery TEXT PRIMARY KEY, repo INTEGER NOT NULL, pr INTEGER NOT NULL, head TEXT NOT NULL, direction TEXT NOT NULL)")
    
    def close(self):
        self.db.close()

    def evaluate(self, event: Mapping, ev: Evidence, delivery: str, now: int) -> dict:
        """Return a deterministic candidate wake intent or an explicit refusal.

        A CLAIMED state is ambiguous by design: a real adapter must reconcile
        the target's actual admitted turn before attempting another dispatch.
        This prototype does not dispatch anything.
        """
        p = self.policy
        if not _is_allowed_text(delivery) or not _nonnegative_int(now):
            return {"decision": "REJECT", "reason": "malformed envelope"}
        try:
            repo, issue, comment = event["repository"], event["issue"], event["comment"]
            if (event["action"] != "created" or repo["id"] != p.repository_id
                    or type(repo["id"]) is not int
                    or repo["full_name"] != p.full_name
                    or not isinstance(issue.get("pull_request"), dict)
                    or not _positive_int(issue["number"])
                    or not _positive_int(comment["id"])
                    or not isinstance(comment["body"], str)
                    or len(comment["body"].encode("utf-8")) > MAX_BODY):
                return {"decision": "REJECT", "reason": "repository/action/PR mismatch"}
            first = next(iter(comment["body"].splitlines()), "")
        except (KeyError, TypeError, AttributeError, UnicodeError):
            return {"decision": "REJECT", "reason": "malformed event"}
        parsed = READY.fullmatch(first)
        direction = "READY"
        if not parsed:
            parsed = VERDICT.fullmatch(first)
            direction = "VERDICT"
        if not parsed:
            return {"decision": "IGNORE", "reason": "no exact first-line marker"}
        short, pr_s, head, fourth = parsed.groups()
        if short != p.full_name.split("/")[-1] or pr_s != str(issue["number"]):
            return {"decision": "REJECT", "reason": "marker mismatch"}
        if not _valid_evidence(ev):
            return {"decision": "HOLD", "reason": "malformed independent evidence"}
        if not (ev.comment_id == comment["id"]
                and ev.delivery_id == delivery
                and ev.repository_id == p.repository_id and ev.pr == int(pr_s)
                and isinstance(ev.head, str) and ev.head == head and bool(SHA.fullmatch(ev.head))
                and ev.open_draft and ev.correct_lane and ev.exact_head_packet):
            return {"decision": "HOLD", "reason": "independent state or exact-head proof mismatch"}
        if direction == "READY":
            if ev.role_identity != p.author or fourth != p.lane or ev.verdict is not None:
                return {"decision": "HOLD", "reason": "author identity, lane or existing verdict mismatch"}
        else:
            if ev.role_identity != p.reviewer or ev.verdict != fourth:
                return {"decision": "HOLD", "reason": "reviewer identity or verdict mismatch"}
            if fourth == "HOLD":
                return {"decision": "HOLD", "reason": "reviewer hold"}
        if ev.active or ev.owner_hold or not ev.within_window or not ev.useful_work:
            return {"decision": "HOLD", "reason": "active, held, outside window or no useful work"}
        if not ev.quota_available:
            return {"decision": "DEFER", "reason": "quota"}
        if not ev.final_batch and direction == "READY":
            return {"decision": "DEFER", "reason": "interim batch"}
        if ev.seconds_to_fallback is not None and 0 <= ev.seconds_to_fallback <= 900:
            return {"decision": "DEFER", "reason": "scheduled fallback imminent"}
        # A prior claim blocks a duplicate or ambiguous retry, even with a new delivery ID.
        key = (p.repository_id, int(pr_s), head, direction)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            if self.db.execute("SELECT 1 FROM receipts WHERE repo=? AND pr=? AND head=? AND direction=?",key).fetchone() or self.db.execute("SELECT 1 FROM deliveries WHERE delivery=?",(delivery,)).fetchone():
                self.db.execute("ROLLBACK")
                return {"decision": "IGNORE", "reason": "prior claim or delivery"}
            prior = self.db.execute("SELECT 1 FROM receipts WHERE repo=? AND direction=? AND lane=? AND state='CLAIMED'",(p.repository_id,direction,p.lane)).fetchone()
            if prior:
                self.db.execute("ROLLBACK")
                return {"decision": "HOLD", "reason": "unreconciled lane claim"}
            recent = self.db.execute("SELECT 1 FROM receipts WHERE repo=? AND direction=? AND lane=? AND claimed_at>?",(p.repository_id,direction,p.lane,now-3600)).fetchone()
            if recent:
                self.db.execute("ROLLBACK")
                return {"decision": "DEFER", "reason": "lane wake budget"}
            self.db.execute("INSERT INTO receipts VALUES (?,?,?,?,?,'CLAIMED',?)",(*key,p.lane,now))
            self.db.execute("INSERT INTO deliveries VALUES (?,?,?,?,?)",(delivery,*key))
            self.db.execute("COMMIT")
        except Exception:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise
        return {"decision": "CLAIMED_DRY_RUN", "repository": p.full_name,
                "pr": int(pr_s), "head": head, "direction": direction,
                "target": p.review_target if direction == "READY" else p.author_target,
                "next": "independent review" if direction == "READY" else ("correction first" if fourth=="ISSUE" else "eligible queued work"),
                "owner_approval": "NOT_GRANTED", "dispatched": False}
