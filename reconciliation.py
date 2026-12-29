"""Offline request/receipt journal. No provider API, dispatch or write retry.

Every observation is supplied by an independently authenticated adapter, not
by the READY marker or a queue status alone. Atomic local SQLite bookkeeping
cannot make external provider operations transactional.
"""
from dataclasses import dataclass
import re
import sqlite3
from contextlib import contextmanager

TOKEN = re.compile(r"[A-Za-z0-9_.-]{1,80}")
REQ = re.compile(r"[0-9a-f]{32}")
DIGEST = re.compile(r"[0-9a-f]{64}")
MAX = (1 << 63) - 1
TERMINAL = {"TERMINAL_MISSING", "TERMINAL_UNVERIFIED", "RECEIPT"}
# CONFLICT is also quarantined for databases from earlier draft versions.
QUARANTINE = {"CONFLICT", "CONFLICT_HOLD", "LATE_RECEIPT_HOLD"}
RECHECK = "RECEIPT_RECHECK_HOLD"


def _match(pattern, value):
    return type(value) is str and bool(pattern.fullmatch(value))


def _time(value):
    return type(value) is int and 0 <= value <= MAX


@dataclass(frozen=True)
class Request:
    request_id: str
    lane: str
    project: str
    version: str
    source_sha256: str

    def valid(self):
        return (_match(REQ, self.request_id) and _match(DIGEST, self.source_sha256)
                and all(_match(TOKEN, x) for x in (self.lane, self.project, self.version)))


@dataclass(frozen=True)
class Observation:
    request: Request
    attempt: int
    at: int
    # Independent run/readback bindings: proof NOT derived from comment text.
    run_id: str  # trusted provider-qualified unique run token
    runtime: str  # ACTIVE / TERMINAL / UNKNOWN / NOT_ADMITTED
    readback: str  # ABSENT / UNKNOWN / PRESENT
    # Adapter must verify exact current signal and that no active run exists.
    current_signal: bool
    no_active: bool
    receipt_id: str | None = None
    verdict: str | None = None
    # True only when trusted receipt provenance, exact request/source and
    # actual provider run linkage were independently established.
    receipt_bound: bool = False

    def valid(self):
        return (type(self.request) is Request and self.request.valid()
                and type(self.attempt) is int and self.attempt in (1, 2)
                and _time(self.at) and _match(TOKEN, self.run_id)
                and type(self.runtime) is str and self.runtime in ("ACTIVE","TERMINAL","UNKNOWN","NOT_ADMITTED")
                and type(self.readback) is str and self.readback in ("ABSENT","UNKNOWN","PRESENT")
                and all(type(x) is bool for x in (self.current_signal,self.no_active,self.receipt_bound))
                and not (self.runtime == "ACTIVE" and self.no_active)
                and ((self.readback == "PRESENT" and self.receipt_bound
                      and _match(TOKEN,self.receipt_id)
                      and type(self.verdict) is str and self.verdict in ("PASS","ISSUE","HOLD"))
                     or (self.readback != "PRESENT" and self.receipt_id is None
                         and self.verdict is None and not self.receipt_bound)))


class Journal:
    """Atomic local journal. Reserve is a dry run; never dispatch automatically."""
    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS requests (
          id TEXT PRIMARY KEY, lane TEXT NOT NULL, project TEXT NOT NULL,
          version TEXT NOT NULL, digest TEXT NOT NULL, state TEXT NOT NULL,
          attempt INTEGER NOT NULL, run TEXT, last_at INTEGER NOT NULL,
          receipt TEXT UNIQUE, verdict TEXT,
          UNIQUE(lane,project,digest)
        );
        CREATE TABLE IF NOT EXISTS attempt_runs (
          id TEXT NOT NULL REFERENCES requests(id), attempt INTEGER NOT NULL,
          run TEXT NOT NULL, PRIMARY KEY(id,attempt), UNIQUE(run)
        );
        CREATE TABLE IF NOT EXISTS audit (
          seq INTEGER PRIMARY KEY, id TEXT NOT NULL REFERENCES requests(id),
          at INTEGER NOT NULL, attempt INTEGER NOT NULL, event TEXT NOT NULL,
          run TEXT, receipt TEXT, verdict TEXT
        );
        """)
        self.db.row_factory = sqlite3.Row

    def close(self):
        self.db.close()

    @contextmanager
    def _tx(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    def get(self, request_id):
        row = self.db.execute("SELECT * FROM requests WHERE id=?", (request_id,)).fetchone()
        return dict(row) if row else None

    def events(self, request_id):
        return [dict(r) for r in self.db.execute("SELECT * FROM audit WHERE id=? ORDER BY seq",(request_id,))]

    def _audit(self, row, at, event, obs=None):
        self.db.execute("INSERT INTO audit(id,at,attempt,event,run,receipt,verdict) VALUES (?,?,?,?,?,?,?)",
                        (row["id"],at,obs.attempt if obs else row["attempt"],event,
                         obs.run_id if obs else row["run"],obs.receipt_id if obs else row["receipt"],
                         obs.verdict if obs else row["verdict"]))

    @staticmethod
    def _same(row, req):
        return row and (row["id"],row["lane"],row["project"],row["version"],row["digest"]) == (
            req.request_id,req.lane,req.project,req.version,req.source_sha256)

    def _busy(self, lane, exclude=""):
        return self.db.execute("""SELECT 1 FROM requests WHERE lane=? AND id<>?
          AND state NOT IN ('TERMINAL_MISSING','TERMINAL_UNVERIFIED','RECEIPT')""",
          (lane,exclude)).fetchone()

    def reserve(self, req, at):
        if type(req) is not Request or not req.valid() or not _time(at):
            return "REJECT"
        with self._tx():
            old = self.get(req.request_id)
            if old:
                return "DUPLICATE" if self._same(old,req) else "MISMATCH"
            if self.db.execute("SELECT 1 FROM requests WHERE lane=? AND project=? AND digest=?",
                               (req.lane,req.project,req.source_sha256)).fetchone():
                return "DUPLICATE_SOURCE"
            if self._busy(req.lane):
                return "LANE_BUSY"
            self.db.execute("INSERT INTO requests VALUES (?,?,?,?,?,'RESERVED',1,NULL,?,NULL,NULL)",
                            (req.request_id,req.lane,req.project,req.version,req.source_sha256,at))
            self._audit(self.get(req.request_id),at,"RESERVED_DRY_RUN")
            return "RESERVED_DRY_RUN"

    def observe(self, obs):
        if type(obs) is not Observation or not obs.valid():
            return "REJECT"
        with self._tx():
            row = self.get(obs.request.request_id)
            if not self._same(row,obs.request):
                return "MISMATCH"
            if row["state"] in QUARANTINE:
                return "MANUAL_RECONCILIATION"
            if obs.attempt != row["attempt"]:
                # A late earlier-attempt receipt after retry reservation must
                # freeze further action; it cannot authorize the second run.
                prior = self.db.execute("SELECT run FROM attempt_runs WHERE id=? AND attempt=?",
                                        (row["id"],obs.attempt)).fetchone()
                if (obs.attempt == 1 and row["attempt"] == 2 and prior and prior["run"] == obs.run_id
                        and obs.readback == "PRESENT" and obs.at >= row["last_at"]):
                    other_receipt = self.db.execute("SELECT id FROM requests WHERE receipt=? AND id<>?",
                                                    (obs.receipt_id,row["id"])).fetchone()
                    if other_receipt:
                        other_row = self.get(other_receipt["id"])
                        self.db.execute("UPDATE requests SET state='CONFLICT_HOLD',last_at=MAX(last_at,?) WHERE id IN (?,?)",
                                        (obs.at,row["id"],other_row["id"]))
                        self._audit(row,obs.at,"CROSS_REQUEST_RECEIPT_CONFLICT",obs)
                        self._audit(other_row,obs.at,"CROSS_REQUEST_RECEIPT_CONFLICT",obs)
                        return "CONFLICT_HOLD"
                    self.db.execute("UPDATE requests SET state='LATE_RECEIPT_HOLD',last_at=?,receipt=COALESCE(receipt,?),verdict=COALESCE(verdict,?) WHERE id=?",
                                    (obs.at,obs.receipt_id,obs.verdict,row["id"]))
                    self._audit(row,obs.at,"LATE_PRIOR_ATTEMPT_RECEIPT",obs)
                    return "LATE_RECEIPT_HOLD"
                return "MISMATCH"
            if obs.at < row["last_at"]:
                return "STALE"
            if row["run"] is not None and row["run"] != obs.run_id:
                return "MISMATCH"
            if row["state"] in QUARANTINE:
                return "MANUAL_RECONCILIATION"
            other = self.db.execute("SELECT id,attempt FROM attempt_runs WHERE run=?",(obs.run_id,)).fetchone()
            if other and (other["id"],other["attempt"]) != (row["id"],row["attempt"]):
                return "MISMATCH"
            bound = self.db.execute("SELECT run FROM attempt_runs WHERE id=? AND attempt=?",
                                    (row["id"],row["attempt"])).fetchone()
            if bound and bound["run"] != obs.run_id:
                return "MISMATCH"
            if obs.readback == "PRESENT":
                # A previously stored receipt is only a historical observation.
                # A fresh terminal observation MUST read the same receipt again.
                if row["receipt"] is not None:
                    if (row["receipt"],row["verdict"]) != (obs.receipt_id,obs.verdict):
                        self.db.execute("UPDATE requests SET state='CONFLICT_HOLD',last_at=? WHERE id=?",
                                        (obs.at,row["id"]))
                        self._audit(row,obs.at,"CONFLICT_HOLD",obs)
                        return "CONFLICT_HOLD"
                    if obs.runtime == "TERMINAL" and obs.no_active:
                        if row["state"] == "RECEIPT":
                            # A duplicate is still a fresh confirmed observation.
                            if obs.at > row["last_at"]:
                                self.db.execute("UPDATE requests SET last_at=? WHERE id=?",(obs.at,row["id"]))
                                self._audit(row,obs.at,"RECEIPT_RECONFIRMED",obs)
                            return "DUPLICATE_RECEIPT"
                        if obs.at <= row["last_at"]:
                            return "FRESH_READBACK_REQUIRED"
                        state = "RECEIPT"
                    else:
                        state = RECHECK if row["state"] in TERMINAL or row["state"] == RECHECK else "RECEIPT_AWAIT_TERMINAL"
                    self.db.execute("UPDATE requests SET state=?,last_at=? WHERE id=?",
                                    (state,obs.at,row["id"]))
                else:
                    other_receipt = self.db.execute("SELECT id FROM requests WHERE receipt=?", (obs.receipt_id,)).fetchone()
                    if other_receipt:
                        # An independently bound receipt cannot belong to two requests.
                        other_row = self.get(other_receipt["id"])
                        self.db.execute("UPDATE requests SET state='CONFLICT_HOLD',last_at=MAX(last_at,?) WHERE id IN (?,?)",
                                        (obs.at,row["id"],other_row["id"]))
                        self._audit(row,obs.at,"CROSS_REQUEST_RECEIPT_CONFLICT",obs)
                        self._audit(other_row,obs.at,"CROSS_REQUEST_RECEIPT_CONFLICT",obs)
                        return "CONFLICT_HOLD"
                    state = "RECEIPT" if obs.runtime == "TERMINAL" and obs.no_active else "RECEIPT_AWAIT_TERMINAL"
                    self.db.execute("UPDATE requests SET state=?,run=?,last_at=?,receipt=?,verdict=? WHERE id=?",
                                    (state,obs.run_id,obs.at,obs.receipt_id,obs.verdict,row["id"]))
            elif row["receipt"] is not None:
                # A receipt may be edited/deleted, permissions may change, or
                # delivery may be unclear. Never substitute historical presence
                # for a fresh independently verified terminal receipt.
                state = RECHECK
                self.db.execute("UPDATE requests SET state=?,last_at=? WHERE id=?",
                                (state,obs.at,row["id"]))
            elif row["state"] in TERMINAL:
                # A contradictory fresh runtime observation must hold the lane.
                if obs.runtime != "TERMINAL" or not obs.no_active:
                    state = "UNCERTAIN"
                    self.db.execute("UPDATE requests SET state=?,last_at=? WHERE id=?",(state,obs.at,row["id"]))
                elif obs.readback == "UNKNOWN":
                    state = "TERMINAL_UNVERIFIED"
                    self.db.execute("UPDATE requests SET state=?,last_at=? WHERE id=?",(state,obs.at,row["id"]))
                else:
                    state = "TERMINAL_MISSING"
                    self.db.execute("UPDATE requests SET state=?,last_at=? WHERE id=?",(state,obs.at,row["id"]))
            else:
                if obs.runtime == "TERMINAL" and obs.no_active:
                    state = "TERMINAL_MISSING" if obs.readback == "ABSENT" else "TERMINAL_UNVERIFIED"
                elif obs.runtime == "ACTIVE":
                    state = "ACTIVE"
                else:
                    state = "UNCERTAIN"
                self.db.execute("UPDATE requests SET state=?,run=?,last_at=? WHERE id=?",
                                (state,obs.run_id,obs.at,row["id"]))
            if not bound:
                self.db.execute("INSERT INTO attempt_runs VALUES (?,?,?)",(row["id"],row["attempt"],obs.run_id))
            self._audit(row,obs.at,state,obs)
            return state

    def mark_timeout(self, req, at, timeout):
        """A deadline is not terminal evidence. Never releases a live lane."""
        if type(req) is not Request or not req.valid() or not _time(at) or not _time(timeout) or timeout == 0:
            return "REJECT"
        with self._tx():
            row = self.get(req.request_id)
            if not self._same(row,req):
                return "MISMATCH"
            if row["state"] in TERMINAL or row["state"] in QUARANTINE or row["state"] == RECHECK or at < row["last_at"] or at-row["last_at"] < timeout:
                return "NO_CHANGE"
            self.db.execute("UPDATE requests SET state='UNCERTAIN',last_at=? WHERE id=?",
                            (at,row["id"]))
            self._audit(row,at,"TIMEOUT_UNCERTAIN")
            return "UNCERTAIN"

    def reserve_retry(self, obs, owner_authorized):
        """One dry-run retry reservation after fresh exact terminal/absent proof.

        No actual dispatch and no claim of external exactly-once delivery.
        A real adapter must repeat the independent check immediately before
        sending; ambiguous external writes must stop for manual reconciliation.
        """
        if type(obs) is not Observation or not obs.valid() or owner_authorized is not True:
            return "REJECT"
        with self._tx():
            row = self.get(obs.request.request_id)
            if not self._same(row,obs.request) or obs.attempt != 1 or row["attempt"] != 1:
                return "MISMATCH"
            if (row["state"] not in ("TERMINAL_MISSING","TERMINAL_UNVERIFIED") or row["receipt"]
                    or obs.runtime != "TERMINAL" or obs.readback != "ABSENT" or not obs.no_active
                    or not obs.current_signal or obs.run_id != row["run"] or obs.at <= row["last_at"]
                    or self._busy(row["lane"],row["id"])):
                return "HOLD"
            # Do not let an older unresolved request replace a newer request in a lane.
            if self.db.execute("SELECT 1 FROM audit a JOIN requests r ON a.id=r.id WHERE r.lane=? AND a.event='RESERVED_DRY_RUN' AND a.seq>(SELECT MIN(seq) FROM audit WHERE id=?)",
                               (row["lane"],row["id"])).fetchone():
                return "HOLD"
            self.db.execute("UPDATE requests SET state='RETRY_RESERVED',attempt=2,run=NULL,last_at=? WHERE id=?",
                            (obs.at,row["id"]))
            self._audit(self.get(row["id"]),obs.at,"RETRY_RESERVED_DRY_RUN")
            return "RETRY_RESERVED_DRY_RUN"
