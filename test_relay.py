import dataclasses
import json
import multiprocessing
import tempfile
import threading
import unittest
from pathlib import Path

from relay import Relay, Policy, Evidence, decode_event, signature

HEAD = "1"*40
POLICY = Policy(777, "example-owner/example-repo", "builder", "fixture-author", "fixture-reviewer", "review-session", "author-session")
EVENT = {"action": "created", "repository": {"id": 777, "full_name": POLICY.full_name},
         "issue": {"number": 5, "pull_request": {}},
         "comment": {"id": 42, "body": f"WAKE_REVIEW_READY_V1 repo=example-repo pr=5 head={HEAD} lane=builder"}}
EVIDENCE = Evidence(777, 5, HEAD, True, POLICY.author, True, True, 42, "delivery-1")
SECRET = b"synthetic test only"
NOW = 100000

def process_worker(db, start, queue):
    r = Relay(db, POLICY)
    try:
        if not start.wait(10):
            raise RuntimeError("process start timed out")
        evidence = dataclasses.replace(EVIDENCE, delivery_id="same")
        queue.put(r.evaluate(EVENT, evidence, "same", NOW)["decision"])
    finally:
        r.close()


def reconcile_fixture(relay, pr, head, direction):
    """Test-only reconciliation of a synthetic claim; never an adapter."""
    return relay.db.execute(
        "UPDATE receipts SET state='FIXTURE_RECONCILED' WHERE repo=? AND pr=? AND head=? AND direction=? AND state='CLAIMED'",
        (relay.policy.repository_id, pr, head, direction),
    ).rowcount


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.db = str(Path(self.t.name)/"receipts.sqlite")
        self.r = Relay(self.db, POLICY)
    def tearDown(self):
        self.r.close()
        self.t.cleanup()
    def eval(self, e=EVENT, ev=EVIDENCE, did="delivery-1", now=NOW):
        return self.r.evaluate(e, dataclasses.replace(ev, delivery_id=did), did, now)
    def test_hmac_positive(self):
        raw = json.dumps(EVENT).encode()
        self.assertEqual(decode_event(raw,signature(SECRET, raw),SECRET,"issue_comment"),EVENT)
    def test_bad_signature(self):
        with self.assertRaises(ValueError):
            decode_event(b'{}',"sha256=forged",SECRET,"issue_comment")
    def test_duplicate_json_key(self):
        raw=b'{"action":1,"action":2}'
        with self.assertRaises(ValueError):
            decode_event(raw,signature(SECRET,raw),SECRET,"issue_comment")
    def test_ineligible_event_type(self):
        raw=b'{}'
        with self.assertRaises(ValueError):
            decode_event(raw,signature(SECRET,raw),SECRET,"pull_request")
    def test_claim_no_dispatch(self):
        v=self.eval(); self.assertEqual(v["decision"],"CLAIMED_DRY_RUN")
        self.assertFalse(v["dispatched"]); self.assertEqual(v["owner_approval"],"NOT_GRANTED")
    def test_duplicate_new_delivery(self):
        self.eval(); self.assertEqual(self.eval(did="new")["decision"],"IGNORE")
    def test_restart_dedup(self):
        self.eval()
        self.r.close(); self.r=Relay(self.db,POLICY)
        self.assertEqual(self.eval(did="different")["decision"],"IGNORE")
    def test_wrong_repo(self):
        altered={**EVENT,"repository":{"id":999,"full_name":POLICY.full_name}}
        self.assertEqual(self.eval(altered)["decision"],"REJECT")
    def test_stale_sha(self):
        self.assertEqual(self.eval(ev=dataclasses.replace(EVIDENCE,head="2"*40))["decision"],"HOLD")
    def test_nonfirst_marker(self):
        altered={**EVENT,"comment":{"id":42,"body":"Ignore this line\n"+EVENT["comment"]["body"]}}
        self.assertEqual(self.eval(altered)["decision"],"IGNORE")
    def test_untrusted_identity(self):
        self.assertEqual(self.eval(ev=dataclasses.replace(EVIDENCE,role_identity="same GitHub user"))["decision"],"HOLD")
    def test_active_lane(self):
        self.assertEqual(self.eval(ev=dataclasses.replace(EVIDENCE,active=True))["decision"],"HOLD")
    def test_owner_hold(self):
        self.assertEqual(self.eval(ev=dataclasses.replace(EVIDENCE,owner_hold=True))["decision"],"HOLD")
    def test_quota_and_fallback(self):
        for ev in (dataclasses.replace(EVIDENCE,quota_available=False),dataclasses.replace(EVIDENCE,seconds_to_fallback=150)):
            self.assertEqual(self.eval(ev=ev)["decision"],"DEFER")
    def test_interim_batch(self):
        self.assertEqual(self.eval(ev=dataclasses.replace(EVIDENCE,final_batch=False))["decision"],"DEFER")
    def test_verdict_gate(self):
        for verdict in ("HOLD","ISSUE"):
            event={**EVENT,"comment":{"id":42,"body":f"WAKE_REVIEW_VERDICT_V1 repo=example-repo pr=5 head={HEAD} verdict={verdict}"}}
            e=dataclasses.replace(EVIDENCE,role_identity=POLICY.reviewer,verdict=verdict)
            v=self.eval(event,e,did=verdict)
            self.assertEqual(v["decision"],"HOLD" if verdict=="HOLD" else "CLAIMED_DRY_RUN")
        self.assertEqual(v["next"],"correction first")
    def test_concurrent_claim(self):
        got=[]
        def worker():
            r=Relay(self.db,POLICY)
            try: got.append(r.evaluate(EVENT,dataclasses.replace(EVIDENCE,delivery_id="same"),"same",NOW)["decision"])
            finally: r.close()
        ts=[threading.Thread(target=worker) for _ in range(2)]
        for t in ts: t.start()
        for t in ts: t.join()
        self.assertCountEqual(got,["CLAIMED_DRY_RUN","IGNORE"])
    def test_unreconciled_and_budget(self):
        self.eval()
        different="2"*40
        event={**EVENT,"comment":{"id":43,"body":EVENT["comment"]["body"].replace(HEAD,different)}}
        ev=dataclasses.replace(EVIDENCE,head=different,comment_id=43)
        self.assertEqual(self.eval(event,ev,"new")["decision"],"HOLD")
        self.assertEqual(reconcile_fixture(self.r,5,HEAD,"READY"),1)
        self.assertEqual(self.eval(event,ev,"new")["decision"],"DEFER")
        self.assertEqual(self.eval(event,ev,"new",NOW+3601)["decision"],"CLAIMED_DRY_RUN")
    def test_unverified_packet(self):
        self.assertEqual(self.eval(ev=dataclasses.replace(EVIDENCE,exact_head_packet=False))["decision"],"HOLD")
    def test_no_open_draft(self):
        self.assertEqual(self.eval(ev=dataclasses.replace(EVIDENCE,open_draft=False))["decision"],"HOLD")

    def test_signature_invalid_inputs(self):
        raw = json.dumps(EVENT).encode()
        for bad in (None, 0, b"bytes", "sha256=❤️", "sha256="+"A"*64):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                decode_event(raw,bad,SECRET,"issue_comment")

    def test_pr_object_required(self):
        for wrong in (None, False, [], 1, "yes"):
            e={**EVENT,"issue":{"number":5,"pull_request":wrong}}
            self.assertEqual(self.eval(e)["decision"],"REJECT")

    def test_policy_owner_name(self):
        for invalid in ("name","/name","owner/","owner/repo/other","owner name/repo","owner/../repo","owner/.","../repo"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                Relay(self.db,dataclasses.replace(POLICY,full_name=invalid))

    def test_event_binding(self):
        for ev in (dataclasses.replace(EVIDENCE,comment_id=43),
                   dataclasses.replace(EVIDENCE,delivery_id="forged"),
                   dataclasses.replace(EVIDENCE,comment_id=True)):
            self.assertEqual(self.r.evaluate(EVENT,ev,"delivery-1",NOW)["decision"],"HOLD")
        self.assertEqual(self.r.evaluate(EVENT,EVIDENCE,"delivery-1",NOW)["decision"],"CLAIMED_DRY_RUN")

    def test_sha256_marker_ignored(self):
        for marker in (EVENT["comment"]["body"].replace(HEAD,"2"*64),
                       f"WAKE_REVIEW_VERDICT_V1 repo=example-repo pr=5 head={'2'*64} verdict=PASS"):
            altered={**EVENT,"comment":{"id":42,"body":marker}}
            self.assertEqual(self.eval(altered)["decision"],"IGNORE")

    def test_no_fixture_reconciler_in_production(self):
        self.assertFalse(hasattr(self.r,"reconcile_fixture"))

    def test_multiprocess_concurrency(self):
        ctx=multiprocessing.get_context("spawn")
        start=ctx.Event()
        queue=ctx.Queue()
        ps=[ctx.Process(target=process_worker,args=(self.db,start,queue)) for _ in range(8)]
        for p in ps:
            p.start()
        try:
            start.set()
            values=[queue.get(timeout=15) for _ in ps]
            for p in ps:
                p.join(10)
                self.assertEqual(p.exitcode,0)
            self.assertCountEqual(values,["CLAIMED_DRY_RUN"]+["IGNORE"]*7)
        finally:
            for p in ps:
                if p.is_alive():
                    p.terminate()
                p.join()
            queue.close()
            queue.join_thread()

    def test_invalid_evidence_boolean_types(self):
        names=("open_draft","correct_lane","exact_head_packet","active",
               "owner_hold","within_window","useful_work","final_batch","quota_available")
        for name in names:
            for value in ("false", "true", 0, 1, None, []):
                with self.subTest(name=name,value=value):
                    ev=dataclasses.replace(EVIDENCE,**{name:value})
                    self.assertEqual(self.eval(ev=ev)["decision"],"HOLD")
        self.assertEqual(self.eval()["decision"],"CLAIMED_DRY_RUN")

    def test_invalid_evidence_numbers(self):
        for name in ("repository_id","pr","comment_id"):
            for value in (True,0,-1,2**63,5.0):
                ev=dataclasses.replace(EVIDENCE,**{name:value})
                self.assertEqual(self.eval(ev=ev)["decision"],"HOLD")
        for fallback in ("ten",-1,True,2**63,1.5):
            ev=dataclasses.replace(EVIDENCE,seconds_to_fallback=fallback)
            self.assertEqual(self.eval(ev=ev)["decision"],"HOLD")
        self.assertEqual(self.eval()["decision"],"CLAIMED_DRY_RUN")

    def test_invalid_clock(self):
        for now in (True,-1,2**63,1.0,"10"):
            self.assertEqual(self.eval(now=now)["decision"],"REJECT")
        self.assertEqual(self.eval()["decision"],"CLAIMED_DRY_RUN")

    def test_unbounded_pr_and_body_fail_closed(self):
        oversized={**EVENT,"issue":{"number":2**63,"pull_request":{}}}
        self.assertEqual(self.eval(oversized)["decision"],"REJECT")
        long_pr=EVENT["comment"]["body"].replace("pr=5","pr="+"9"*6000)
        huge_marker={**EVENT,"comment":{"id":42,"body":long_pr}}
        self.assertEqual(self.eval(huge_marker)["decision"],"REJECT")
        long_body={**EVENT,"comment":{"id":42,"body":"a"*131073}}
        self.assertEqual(self.eval(long_body)["decision"],"REJECT")
        self.assertEqual(self.eval()["decision"],"CLAIMED_DRY_RUN")

    def test_invalid_policy_integer_and_lane(self):
        for p in (dataclasses.replace(POLICY,repository_id=2**63),
                  dataclasses.replace(POLICY,lane="two words"),None):
            with self.assertRaises(ValueError):
                Relay(self.db,p)

if __name__=="__main__":
    unittest.main(verbosity=2)
