import concurrent.futures
from dataclasses import replace
import tempfile
import multiprocessing
import os
import unittest
from reconciliation import Journal, Request, Observation
from hosted_marker import Packet, build, parse

R = Request("1"*32,"review","example","v1","a"*64)
R2 = Request("2"*32,"review","example","v2","b"*64)
P = Packet("example","v1","a"*64,"SYNTHETIC-source","SYNTHETIC-report")

def obs(req=R, at=2, runtime="TERMINAL", readback="ABSENT", **kw):
    return Observation(req,kw.pop("attempt",1),at,kw.pop("run_id","run-1"),
                       runtime,readback,kw.pop("current_signal",True),
                       kw.pop("no_active",runtime!="ACTIVE"),**kw)

def reserve_process(path, queue):
    j=Journal(path)
    queue.put(j.reserve(R,1))
    j.close()


def crash_process(path):
    j=Journal(path)
    j.reserve(R,1)
    os._exit(0)


class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.path=self.tmp.name+"/j.db"
        self.j=Journal(self.path)
    def tearDown(self):
        self.j.close()
        self.tmp.cleanup()
    def reserve(self):
        self.assertEqual(self.j.reserve(R,1),"RESERVED_DRY_RUN")
    def test_off_by_one_preflight(self):
        for rid in ("a"*31,"a"*33,"A"*32,"g"*32,"a"*32+"\n"):
            with self.assertRaises(ValueError): build(P,P,rid)
            with self.assertRaises(ValueError): parse(build(P,P,"a"*32).rsplit("=",1)[0]+"="+rid,P)
    def test_canonical_generated(self):
        body=build(P,P)
        self.assertRegex(parse(body,P).request_id,r"^[0-9a-f]{32}$")
        self.assertEqual(parse(build(P,P,"0"*32),P).packet,P)
    def test_exact_packet_and_grammar(self):
        body=build(P,P,"a"*32)
        for mutated in (body+"\n",body+" extra=x"," "+body,body.replace(" version=","  version="),
                        body.replace("source_sha256=","source_sha256=F"),body.replace(P.source,"../path"),
                        body.replace(P.source,"other-source-id"),body.replace("version=v1","version=v2"),
                        body.replace("project=example","project=other"),body.replace(P.report,P.source),
                        body.replace(" version=","\\nversion=")):
            with self.assertRaises(ValueError): parse(mutated,P)
        with self.assertRaises(ValueError): build(replace(P,source_sha256="F"*64),P)
    def test_no_retry_uncertain(self):
        self.reserve()
        self.assertEqual(self.j.mark_timeout(R,20,10),"UNCERTAIN")
        self.assertEqual(self.j.reserve(R2,21),"LANE_BUSY")
        self.assertEqual(self.j.reserve_retry(obs(at=22),True),"HOLD")
    def test_terminal_no_receipt_distinct(self):
        self.reserve()
        self.assertEqual(self.j.observe(obs()),"TERMINAL_MISSING")
        self.assertEqual(self.j.reserve(R2,3),"RESERVED_DRY_RUN")
        self.assertEqual(self.j.get(R.request_id)["state"],"TERMINAL_MISSING")
        self.assertEqual(self.j.reserve_retry(obs(at=4),True),"HOLD")
    def test_terminal_unknown_readback(self):
        self.reserve()
        self.assertEqual(self.j.observe(obs(readback="UNKNOWN")),"TERMINAL_UNVERIFIED")
        self.assertEqual(self.j.reserve_retry(obs(at=3,readback="UNKNOWN"),True),"HOLD")
        self.assertEqual(self.j.reserve(R2,3),"RESERVED_DRY_RUN")
    def test_retry_once(self):
        self.reserve()
        self.j.observe(obs())
        self.assertEqual(self.j.reserve_retry(obs(at=3),False),"REJECT")
        self.assertEqual(self.j.reserve_retry(obs(at=3,current_signal=False),True),"HOLD")
        self.assertEqual(self.j.reserve_retry(obs(at=3),True),"RETRY_RESERVED_DRY_RUN")
        self.assertEqual(self.j.reserve_retry(obs(at=4),True),"MISMATCH")
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
    def test_late_receipt_while_new_request(self):
        self.reserve()
        self.j.observe(obs())
        self.j.reserve(R2,3)
        self.assertEqual(self.j.observe(obs(at=4,readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)),"RECEIPT")
        self.assertEqual(self.j.get(R2.request_id)["state"],"RESERVED")
    def test_late_prior_retry_holds(self):
        self.reserve(); self.j.observe(obs()); self.j.reserve_retry(obs(at=3),True)
        self.assertEqual(self.j.observe(obs(at=4,run_id="wrong",readback="PRESENT",receipt_id="comment-1",verdict="ISSUE",receipt_bound=True)),"MISMATCH")
        self.assertEqual(self.j.observe(obs(at=4,readback="PRESENT",receipt_id="comment-1",verdict="ISSUE",receipt_bound=True)),"LATE_RECEIPT_HOLD")
        self.assertEqual(self.j.reserve(R2,5),"LANE_BUSY")
        self.assertEqual(self.j.mark_timeout(R,20,10),"NO_CHANGE")
    def test_active_receipt_then_terminal(self):
        self.reserve()
        o=obs(runtime="ACTIVE",readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.assertEqual(self.j.observe(o),"RECEIPT_AWAIT_TERMINAL")
        self.assertEqual(self.j.reserve(R2,3),"LANE_BUSY")
        end=replace(o,at=4,runtime="TERMINAL",no_active=True)
        self.assertEqual(self.j.observe(end),"RECEIPT")
        self.assertEqual(self.j.observe(end),"DUPLICATE_RECEIPT")
    def test_conflict(self):
        self.reserve()
        o=obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.assertEqual(self.j.observe(o),"RECEIPT")
        self.assertEqual(self.j.observe(replace(o,at=3,verdict="ISSUE")),"CONFLICT_HOLD")
        self.assertEqual(self.j.get(R.request_id)["verdict"],"PASS")
    def test_receipt_disappears_at_terminal(self):
        self.reserve()
        o=obs(runtime="ACTIVE",readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.assertEqual(self.j.observe(o),"RECEIPT_AWAIT_TERMINAL")
        self.assertEqual(self.j.observe(obs(at=3)),"RECEIPT_RECHECK_HOLD")
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
        self.j.close(); self.j=Journal(self.path)
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
        self.assertEqual(self.j.observe(replace(o,at=3,runtime="TERMINAL",no_active=True)),"FRESH_READBACK_REQUIRED")
        self.assertEqual(self.j.observe(replace(o,at=5,runtime="TERMINAL",no_active=True)),"RECEIPT")
        self.assertEqual(self.j.reserve(R2,6),"RESERVED_DRY_RUN")
    def test_terminal_missing_contradiction(self):
        self.reserve()
        self.assertEqual(self.j.observe(obs()),"TERMINAL_MISSING")
        self.assertEqual(self.j.observe(obs(at=3,runtime="UNKNOWN",no_active=True)),"UNCERTAIN")
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
    def test_terminal_receipt_retraction_unknown(self):
        self.reserve()
        o=obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.assertEqual(self.j.observe(o),"RECEIPT")
        self.assertEqual(self.j.observe(obs(at=3,readback="UNKNOWN")),"RECEIPT_RECHECK_HOLD")
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
        self.assertEqual(self.j.observe(obs(at=4)),"RECEIPT_RECHECK_HOLD")
        self.assertEqual(self.j.mark_timeout(R,100,1),"NO_CHANGE")
        self.assertEqual(self.j.observe(replace(o,at=5)),"RECEIPT")
    def test_conflict_terminal_quarantine_restart(self):
        self.reserve()
        o=obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.j.observe(o)
        self.assertEqual(self.j.observe(replace(o,at=3,verdict="ISSUE")),"CONFLICT_HOLD")
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
        self.j.close(); self.j=Journal(self.path)
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
        self.assertEqual(self.j.observe(replace(o,at=5)),"MANUAL_RECONCILIATION")
        self.assertEqual(self.j.observe(obs(at=6)),"MANUAL_RECONCILIATION")
        self.assertEqual(self.j.mark_timeout(R,100,1),"NO_CHANGE")
        self.assertEqual(self.j.reserve_retry(obs(at=101),True),"HOLD")
    def test_conflict_active_then_terminal(self):
        self.reserve()
        o=obs(runtime="ACTIVE",readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.j.observe(o)
        self.assertEqual(self.j.observe(replace(o,at=3,verdict="ISSUE")),"CONFLICT_HOLD")
        self.assertEqual(self.j.observe(replace(o,at=4,runtime="TERMINAL",no_active=True)),"MANUAL_RECONCILIATION")
        self.assertEqual(self.j.reserve(R2,5),"LANE_BUSY")
    def test_late_conflict_after_new_request(self):
        self.reserve()
        o=obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.j.observe(o); self.j.reserve(R2,3)
        self.assertEqual(self.j.observe(replace(o,at=4,verdict="ISSUE")),"CONFLICT_HOLD")
        self.j.observe(obs(req=R2,at=5,run_id="run-2"))
        self.assertEqual(self.j.reserve(Request("3"*32,"review","example","v3","c"*64),6),"LANE_BUSY")
    def test_legacy_conflict_is_quarantined(self):
        self.reserve()
        self.j.db.execute("UPDATE requests SET state='CONFLICT' WHERE id=?",(R.request_id,))
        self.j.close(); self.j=Journal(self.path)
        self.assertEqual(self.j.reserve(R2,4),"LANE_BUSY")
        self.assertEqual(self.j.observe(obs(at=5)),"MANUAL_RECONCILIATION")
    def test_cross_request_receipt_conflict(self):
        self.reserve()
        o=obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.j.observe(o); self.j.reserve(R2,3)
        self.assertEqual(self.j.observe(replace(o,request=R2,run_id="run-2",at=4)),"CONFLICT_HOLD")
        self.assertEqual(self.j.get(R.request_id)["state"],"CONFLICT_HOLD")
        self.assertEqual(self.j.get(R2.request_id)["state"],"CONFLICT_HOLD")
    def test_recheck_cannot_be_retried_or_timeout_released(self):
        self.reserve()
        self.j.observe(obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True))
        self.j.observe(obs(at=3))
        self.assertEqual(self.j.reserve_retry(obs(at=4),True),"HOLD")
        self.assertEqual(self.j.mark_timeout(R,100,1),"NO_CHANGE")
        self.assertEqual(self.j.reserve(R2,101),"LANE_BUSY")
    def test_fresh_confirmation_protects_against_stale_loss(self):
        self.reserve()
        o=obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.j.observe(o)
        self.assertEqual(self.j.observe(replace(o,at=5)),"DUPLICATE_RECEIPT")
        self.assertEqual(self.j.observe(obs(at=4)),"STALE")
        self.assertEqual(self.j.get(R.request_id)["state"],"RECEIPT")
    def test_mismatch_stale_invalid(self):
        self.reserve()
        self.assertEqual(self.j.observe(obs(req=replace(R,source_sha256="b"*64))),"MISMATCH")
        self.assertEqual(self.j.observe(obs(at=0)),"STALE")
        self.assertEqual(self.j.observe(obs(no_active="yes")),"REJECT")
        self.assertEqual(self.j.observe(obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS")),"REJECT")
        self.assertEqual(self.j.observe(obs(runtime="ACTIVE")),"ACTIVE")
        self.assertEqual(self.j.observe(obs(at=3,run_id="other")),"MISMATCH")
    def test_same_source_different_id(self):
        self.reserve()
        self.assertEqual(self.j.reserve(replace(R,request_id="3"*32),2),"DUPLICATE_SOURCE")
        self.assertEqual(self.j.reserve(replace(R,version="other"),2),"MISMATCH")
    def test_restart_dropped_event(self):
        self.reserve(); self.j.close(); self.j=Journal(self.path)
        self.assertEqual(self.j.reserve(R,2),"DUPLICATE")
        self.assertEqual(self.j.reserve(R2,2),"LANE_BUSY")
        self.assertEqual(self.j.observe(obs(at=10)),"TERMINAL_MISSING")
        self.assertEqual(len(self.j.events(R.request_id)),2)
    def test_concurrent_claim(self):
        def attempt(_):
            j=Journal(self.path)
            try: return j.reserve(R,1)
            finally: j.close()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            results=list(ex.map(attempt,range(20)))
        self.assertEqual(results.count("RESERVED_DRY_RUN"),1)
        self.assertEqual(results.count("DUPLICATE"),19)
        self.assertEqual(len(self.j.events(R.request_id)),1)
    def test_hard_exit_persistent(self):
        ctx=multiprocessing.get_context("spawn")
        p=ctx.Process(target=crash_process,args=(self.path,))
        p.start(); p.join(10)
        self.assertEqual(p.exitcode,0)
        self.assertEqual(self.j.reserve(R,2),"DUPLICATE")
        self.assertEqual(self.j.reserve(R2,2),"LANE_BUSY")
        self.assertEqual(self.j.observe(obs(at=10)),"TERMINAL_MISSING")
    def test_multiprocess_claim(self):
        ctx=multiprocessing.get_context("spawn")
        q=ctx.Queue()
        ps=[ctx.Process(target=reserve_process,args=(self.path,q)) for _ in range(5)]
        for p in ps: p.start()
        for p in ps:
            p.join(10)
            self.assertEqual(p.exitcode,0)
        results=[q.get(timeout=5) for p in ps]
        q.close()
        self.assertEqual(results.count("RESERVED_DRY_RUN"),1)
        self.assertEqual(results.count("DUPLICATE"),4)
    def test_conflict_evidence_audited(self):
        self.reserve()
        first=obs(readback="PRESENT",receipt_id="comment-1",verdict="PASS",receipt_bound=True)
        self.j.observe(first)
        self.j.observe(replace(first,at=3,receipt_id="comment-2",verdict="ISSUE"))
        self.assertEqual(self.j.events(R.request_id)[-1]["receipt"],"comment-2")
        self.assertEqual(self.j.get(R.request_id)["receipt"],"comment-1")
    def test_concurrent_retry(self):
        self.reserve(); self.j.observe(obs())
        def attempt(_):
            j=Journal(self.path)
            try: return j.reserve_retry(obs(at=3),True)
            finally: j.close()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            results=list(ex.map(attempt,range(20)))
        self.assertEqual(results.count("RETRY_RESERVED_DRY_RUN"),1)
        self.assertEqual(results.count("MISMATCH"),19)

if __name__ == "__main__":
    unittest.main()
