# @author 署名：406464 — 大肥鱼 @ DeepSeek Harness
"""Member-facing Host wire contract. All credentials and responses are synthetic."""
import json
import unittest
from unittest.mock import Mock, patch

from proofmesh_orchestrator.transport.http_pool import (
    HttpEndpointClient, HttpResponse, RateLimitExceededError, UncertainWriteError,
)
from proofmesh_orchestrator.transport.pm_client import (
    InactiveLease, LeaseEpochMismatch, PmHostClient, ProposalVerificationPending,
)


class MemberAdapterTests(unittest.TestCase):
    KEY = {"node_id": "leaf_a", "lease_epoch": 7, "submission_id": "try-7.1"}
    JOB = {**KEY, "job_id": "vj_a", "operation": "submit_proof", "node_version": 2,
           "status": "QUEUED", "pending": True, "result": None}
    SPLIT = {"node_id": "root", "child_specs": [
        {"node_id": "a", "statement": "1000 % 2 = 0", "imports": ["Init"]},
        {"node_id": "b", "statement": "1001 % 2 = 1", "imports": ["Init"]},
    ], "glue_proof": "by exact And.intro a b", "rationale": "分开验证两个合取项"}

    def setUp(self):
        self.http = Mock(spec=HttpEndpointClient)
        self.client = PmHostClient(self.http)

    def respond(self, body, status=200):
        self.http.request.return_value = HttpResponse(status, {}, json.dumps(body).encode())

    def rpc(self, body, *, error=False, rpc_id=1):
        self.respond({"jsonrpc": "2.0", "id": rpc_id, "result": {
            "content": [{"type": "text", "text": json.dumps(body)}], "isError": error,
        }})

    def assert_rpc(self, tool, args, *, read=False):
        self.http.request.assert_called_once_with(
            "POST", "/mcp", retry_on_429=read,
            json_body={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": tool, "arguments": args}},
        )

    def test_root_assigns_only_explicit_co_planners(self):
        root = dict(module_name="Relay.Example", frozen_statement="True")
        for invalid in (["bad:id"], ["a" * 33], ["a"] * 33, "abc"):
            with self.assertRaises(ValueError):
                self.client.create_root_task(**root, co_planners=invalid)
        self.http.request.assert_not_called()
        self.rpc({"task_id": "t"})
        self.client.create_root_task(**root, co_planners=["Ada", "Bea"])
        self.assert_rpc("manage_task", dict(action="create", backend="lean", priority=50,
                                            co_planners=["Ada", "Bea"], **root))

    def test_scoped_handoff_reads_keep_untrusted_boundaries(self):
        self.respond({"task_id": "t", "node_id": "n", "version": 1})
        self.assertEqual(self.client.get_task_node("t", "n")["version"], 1)
        self.http.request.assert_called_with("GET", "/api/tasks/t/nodes/n", retry_on_429=True, use_etag=True)
        page = {"task_id": "t", "notes": [{"task_id": "t", "node_id": "n", "content": "<peer>hint</peer>"}],
                "untrusted_data_delimiter": "peer"}
        self.respond(page)
        self.assertEqual(self.client.list_node_notes("t", "n"), page)
        self.http.request.assert_called_with("GET", "/api/tasks/t/notes?node_id=n&limit=5",
                                             retry_on_429=True, use_etag=True)
        with self.assertRaises(RuntimeError):
            self.client.list_node_notes("t", "other")
        with self.assertRaises(ValueError):
            self.client.get_task_node("t", "../n")

    def test_bounded_open_nodes_use_only_prover_schema_and_validate_cursors(self):
        for bad in (0, True, 201):
            with self.assertRaises(ValueError):
                self.client.list_open_nodes_page("t", limit=bad)
        self.http.request.assert_not_called()
        page = {"task_id": "t", "nodes": [{"node_id": "n", "task_id": "t"}], "next_after_node_id": "n"}
        self.rpc(page)
        self.assertEqual(self.client.list_open_nodes_page("t", after_node_id="a", limit=1), page)
        self.assert_rpc("list_work", dict(view="open_nodes", task_id="t", limit=1, after_node_id="a"), read=True)
        self.rpc(page, rpc_id=2)
        with self.assertRaises(RuntimeError):
            self.client.list_open_nodes_page("t", after_node_id="n")
        self.rpc({**page, "next_after_node_id": "unrelated"}, rpc_id=3)
        with self.assertRaises(RuntimeError):
            self.client.list_open_nodes_page("t")

    def test_read_identity_task_and_proposals_have_etag_and_backoff(self):
        for fn, path, body in (
            (self.client.whoami, "/api/health",
             {"ok": True, "member_id": "A", "role": "prover", "roles": ["prover"]}),
            (lambda: self.client.get_task_etag_cached("t"), "/api/tasks/t",
             {"task_id": "t", "nodes": [{"node_id": "root", "status": "OPEN"}]}),
            (lambda: self.client.list_proposals("t"), "/api/tasks/t/proposals",
             {"task_id": "t", "proposals": [{"target_version": 1, "proposer_member": "A"}]}),
        ):
            with self.subTest(path=path):
                self.http.request.reset_mock()
                self.respond(body)
                self.assertEqual(fn(), body)
                self.http.request.assert_called_once_with("GET", path, retry_on_429=True, use_etag=True)

    def test_propose_never_executes_directly(self):
        reply = {"task_id": "t", "proposal_id": "rp_1", "target_node_id": "root",
                 "status": "PENDING", "target_version": 1, "child_count": 2}
        self.rpc(reply)
        self.assertEqual(self.client.propose_split(**self.SPLIT), reply)
        args = self.SPLIT.copy()
        args["target_node_id"] = args.pop("node_id")
        self.assert_rpc("replan_node", {"action": "propose", **args})

    def test_pending_glue_job_is_not_an_accepted_proposal(self):
        pending = {
            "ok": False, "pending": True, "operation": "propose_replan", "node_id": "root",
            "job_id": "vj_split", "target_version": 2, "error_code": "REPLAN_VERIFICATION_PENDING",
            "retry_after_seconds": 3,
        }
        self.rpc(pending, error=True)
        with self.assertRaises(ProposalVerificationPending) as caught:
            self.client.propose_split(**self.SPLIT)
        exc = caught.exception
        self.assertEqual((exc.job_id, exc.target_version, exc.retry_after_seconds), ("vj_split", 2, 3))
        self.http.request.assert_called_once()
        self.rpc({**pending, "node_id": "other"}, error=True, rpc_id=2)
        with self.assertRaises(RuntimeError) as wrong:
            self.client.propose_split(**self.SPLIT)
        self.assertNotIsInstance(wrong.exception, ProposalVerificationPending)

    def test_claim_uses_authenticated_member_and_no_takeover(self):
        lease = {"node_id": "leaf_a", "task_id": "t", "claimed_by": "A",
                 "status": "LEASED", "lease_epoch": 7, "version": 2, "lease_expires_at": 1000}
        self.rpc(lease)
        self.assertEqual(self.client.claim_node("leaf_a", model_id="test-model"), lease)
        self.assert_rpc("claim_node", {"node_id": "leaf_a", "model_id": "test-model"})

    def test_final_is_bound_to_epoch_and_submission(self):
        self.rpc(self.JOB)
        self.assertEqual(self.client.submit_final(**self.KEY, proof_body="by decide"), self.JOB)
        self.assert_rpc("submit_proof", {**self.KEY, "mode": "final", "proof_body": "by decide"})

    def test_return_only_uses_fixed_job_command(self):
        reply = dict(job_id="vj_a", node_id="leaf_a", verifier_accepted=True,
                     verification_locked=True, quota_occupied=False, quota_released_early=True,
                     can_release_after_submit=False)
        self.rpc(reply)
        self.assertEqual(self.client.return_proof_quota("vj_a", "leaf_a"), reply)
        self.assert_rpc("manage_lease", {"action":"release_after_submit", "job_id":"vj_a"})
        self.rpc({**reply,"node_id":"leaf_b"}, rpc_id=2)
        with self.assertRaises(RuntimeError):
            self.client.return_proof_quota("vj_a", "leaf_a")
        self.http.request.reset_mock()
        with self.assertRaises(ValueError):
            self.client.return_proof_quota("vj_a", "../node")
        self.http.request.assert_not_called()

    def test_poll_existing_job_keeps_negative_result(self):
        reply = {**self.JOB, "pending": False, "status": "FAILED",
                 "result": {"ok": False, "error_code": "COMPILE_ERROR"}}
        self.rpc(reply)
        self.assertEqual(self.client.get_verification_job("vj_a"), reply)
        self.assert_rpc("get_verification_job", {"job_id": "vj_a"}, read=True)

    def test_read_only_submission_lookup_has_no_proof_or_job_id(self):
        key = {**self.KEY, "operation": "submit_proof"}
        reply = {**key, "status": "not_found", "pending": False, "job_id": None, "result": None}
        self.rpc(reply)
        self.assertEqual(self.client.lookup_submission(**self.KEY), reply)
        self.assert_rpc("get_verification_job", key, read=True)

    def test_disconnect_or_rate_limit_never_replays_submission(self):
        for error in (UncertainWriteError, RateLimitExceededError):
            self.http.request.reset_mock()
            self.http.request.side_effect = error("test")
            with self.assertRaises(error):
                self.client.submit_final(**self.KEY, proof_body="by decide")
            self.http.request.assert_called_once()
            self.assertFalse(self.http.request.call_args.kwargs["retry_on_429"])

    def test_http_failures_do_not_expose_credentials_or_retry_post(self):
        marker = "private-test-context"
        with self.assertRaises(ValueError) as invalid:
            HttpEndpointClient(f"http://user:{marker}@127.0.0.1")
        self.assertNotIn(marker, str(invalid.exception))
        http = HttpEndpointClient("http://127.0.0.1", bearer_token=marker)
        conn = Mock()
        conn.getresponse.side_effect = ValueError(marker)
        with patch.object(http, "_acquire", return_value=(conn, True)):
            with self.assertRaises(UncertainWriteError) as failed:
                http.request("POST", "/mcp", json_body={"payload": marker})
            self.assertNotIn(marker, str(failed.exception))
            self.assertTrue(failed.exception.__suppress_context__)
            conn.request.assert_called_once()
            conn.close.assert_called_once()

    def test_http_identity_and_compression_are_bound_to_the_client(self):
        http = HttpEndpointClient("http://127.0.0.1", bearer_token="member-a")
        with patch.object(http, "_send_once", return_value=HttpResponse(200, {}, b"{}")) as send:
            with self.assertRaises(ValueError):
                http.request("GET", "/api/health", headers={"authorization": "member-b"})
            send.assert_not_called()
            http.request("GET", "/api/health", headers={"accept-encoding": "identity", "oRigiN": "test"})
            self.assertEqual(send.call_args.args[-1], {
                "Authorization": "Bearer member-a", "Connection": "keep-alive", "Accept-Encoding": "gzip",
            })

    def test_mismatched_epoch_or_job_rejected(self):
        self.rpc({**self.JOB, "lease_epoch": 6})
        with self.assertRaises(RuntimeError):
            self.client.submit_final(**self.KEY, proof_body="by decide")
        self.rpc(self.JOB, rpc_id=2)
        with self.assertRaises(RuntimeError):
            self.client.get_verification_job("vj_b")
        self.respond({"task_id": "someone_else", "proposals": []})
        with self.assertRaises(RuntimeError):
            self.client.list_proposals("t")

    def test_invalid_arguments_do_not_reach_transport(self):
        for change in ({"lease_epoch": True}, {"lease_epoch": 0}, {"lease_epoch": 2**31},
                       {"submission_id": "bad id"}, {"submission_id": "z" * 97}):
            with self.assertRaises(ValueError):
                self.client.submit_final(**{**self.KEY, **change}, proof_body="by decide")
        for change in ({"child_specs": []}, {"child_specs": self.SPLIT["child_specs"] * 5},
                       {"rationale": "测" * 342}, {"glue_proof": " "}):
            with self.assertRaises(ValueError):
                self.client.propose_split(**{**self.SPLIT, **change})
        for bad in ("../t", "t/?x", "", "t\n", "%2ft", "a" * 129):
            with self.assertRaises(ValueError):
                self.client.list_proposals(bad)
            with self.assertRaises(ValueError):
                self.client.review_replan_proposal_rest(task_id="t", proposal_id=bad, decision="approve")
        with self.assertRaises(ValueError):
            self.client.call_mcp_tool("submit_proof", {}, retry_on_429=True)
        self.http.request.assert_not_called()

    def test_submit_lease_rejections_require_exact_host_tool_errors(self):
        inactive = "stale or inactive lease for submit_proof"
        old_epoch = "lease_epoch does not match active node lease"
        for text, error in (
            (inactive, InactiveLease), (old_epoch, LeaseEpochMismatch),
            ("service unavailable", RuntimeError), ("invalid input", RuntimeError),
            (old_epoch + " private-context", RuntimeError),
            (json.dumps({"ok": False, "error": inactive}), RuntimeError),
        ):
            with self.subTest(text=text):
                self.http.request.reset_mock()
                client = PmHostClient(self.http)
                self.respond({"jsonrpc": "2.0", "id": 1, "result": {
                    "isError": True, "content": [{"type": "text", "text": text}],
                }})
                with self.assertRaises(RuntimeError) as caught:
                    client.submit_final(**self.KEY, proof_body="by decide")
                self.assertIs(type(caught.exception), error)
                self.assertNotIn("private-context", str(caught.exception))
                self.http.request.assert_called_once()

    def test_handoff_requires_both_denials_and_an_unchanged_successor(self):
        from integration.native_relay import check_handoff

        first = dict(claimed_by="Ada", lease_epoch=1)
        claim = dict(node_id="pairStep", claimed_by="Cy", lease_epoch=2)
        current = dict(claim, status="LEASED", draft_lease_matches=True)
        for wrong in ({"claimed_by": "Ada"}, {"lease_epoch": 3},
                      {"draft_lease_matches": False}, {"status": "OPEN"}):
            author, successor = Mock(), Mock()
            author.submit_final.side_effect = InactiveLease()
            successor.submit_final.side_effect = LeaseEpochMismatch()
            successor.get_task_etag_cached.side_effect = [
                {"nodes": [current]}, {"nodes": [{**current, **wrong}]},
            ]
            with self.subTest(wrong=wrong), self.assertRaises(AssertionError):
                check_handoff(author, successor, first, claim, "by decide")
            self.assertEqual(author.submit_final.call_args.kwargs["lease_epoch"], 2)
            self.assertEqual(successor.submit_final.call_args.kwargs["lease_epoch"], 1)
            self.assertNotEqual(author.submit_final.call_args.kwargs["submission_id"],
                                successor.submit_final.call_args.kwargs["submission_id"])

    def test_error_text_and_malformed_replies_are_never_echoed(self):
        marker = "private-test-context"
        for payload in (
            {"error": {"code": -32003, "message": marker}},
            {"result": {"isError": True, "content": [{"text": marker}]}},
            {"result": {"isError": True, "content": [{"text": json.dumps({"detail": marker})}]}},
            {"result": {"content": [{"text": marker}]}},
            {"result": {}}, {"id": False, "result": {"content": [{"text": "{}"}]}},
        ):
            with self.subTest(payload=payload):
                self.respond(payload)
                with self.assertRaises(RuntimeError) as caught:
                    self.client.claim_node("leaf_a")
                self.assertNotIn(marker, str(caught.exception))


if __name__ == "__main__":
    unittest.main()
