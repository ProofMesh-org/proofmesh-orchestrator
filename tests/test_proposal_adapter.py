# @author 署名：406464 — 大肥鱼 @ DeepSeek Harness
"""Check the Host proposal review contract with a transport stub and no network."""
import json
import unittest
from unittest.mock import Mock

from proofmesh_orchestrator.transport.http_pool import (
    HttpEndpointClient, HttpResponse, UncertainWriteError,
)
from proofmesh_orchestrator.transport.pm_client import (
    PmHostClient, ProposalReviewPending, SelfReviewForbidden,
)


class ProposalReviewTests(unittest.TestCase):
    APPROVED = {
        "task_id": "task-a", "proposal_id": "rp-a", "node_id": "root-a",
        "status": "DECOMPOSED", "proposal_status": "APPROVED",
    }
    REJECTED = {
        "task_id": "task-a", "proposal_id": "rp-a", "target_node_id": "root-a",
        "status": "REJECTED",
    }

    def setUp(self):
        self.http = Mock(spec=HttpEndpointClient)
        self.client = PmHostClient(self.http)

    def response(self, status, body, headers=None):
        self.http.request.return_value = HttpResponse(
            status, headers or {}, json.dumps(body).encode("utf-8")
        )

    def review(self, decision="approve", **kwargs):
        return self.client.review_replan_proposal_rest(
            task_id="task-a", proposal_id="rp-a", decision=decision, **kwargs
        )

    def assert_one_post(self, body):
        self.http.request.assert_called_once_with(
            "POST", "/api/tasks/task-a/proposals/rp-a/review",
            json_body=body, retry_on_429=False,
        )

    def test_create_root_with_explicit_mapping_uses_one_call(self):
        metadata = {"task_id": "task-a", "module_name": "Pilot.Pair"}
        self.response(200, {"result": {"content": [{"text": json.dumps(metadata)}]}})
        result = self.client.create_root_task(
            task_id="task-a", root_node_id="root-a", module_name="Pilot.Pair",
            frozen_statement="theorem pair : True", imports=["Init"], allowed_imports=["Init"],
        )
        self.assertEqual(result, metadata)
        self.http.request.assert_called_once()
        call = self.http.request.call_args
        self.assertEqual(call.args, ("POST", "/mcp"))
        self.assertFalse(call.kwargs["retry_on_429"])
        params = call.kwargs["json_body"]["params"]
        self.assertEqual(params["name"], "manage_task")
        self.assertEqual(params["arguments"], {
            "action": "create", "task_id": "task-a", "root_node_id": "root-a",
            "module_name": "Pilot.Pair", "frozen_statement": "theorem pair : True",
            "imports": ["Init"], "allowed_imports": ["Init"], "backend": "lean", "priority": 50,
        })

    def test_reason_maps_to_review_note(self):
        self.response(200, self.APPROVED)
        self.assertEqual(self.review(reason="已核对根题"), self.APPROVED)
        self.assert_one_post({"decision": "approve", "review_note": "已核对根题"})

    def test_rejection_includes_only_provided_evidence(self):
        self.response(200, self.REJECTED)
        self.assertEqual(self.review("reject", review_note="wrong parity", small_case="n = 1"),
                         self.REJECTED)
        self.assert_one_post({"decision": "reject", "review_note": "wrong parity",
                              "small_case": "n = 1"})

    def test_invalid_review_never_sent(self):
        for kwargs in ({"decision": "accepted"}, {"counterexample": "n = 1"},
                       {"reason": "a", "review_note": "b"}, {"review_note": "测" * 342},
                       {"decision": "reject", "review_note": " ", "small_case": "n = 1"},
                       {"decision": "reject", "reason": "a", "counterexample": "a" * 2049}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.review(**kwargs)
        self.http.request.assert_not_called()

    def test_pending_is_not_approval_or_an_automatic_retry(self):
        pending = {"ok": False, "pending": True, "error_code": "REPLAN_VERIFICATION_PENDING",
                   "proposal_status": "PENDING", "proposal_id": "rp-a"}
        for body, delay in ((pending, 5), ({**pending, "retry_after_seconds": 3}, 3)):
            self.http.request.reset_mock()
            self.response(503, body, {"retry-after": "5"})
            with self.assertRaises(ProposalReviewPending) as caught:
                self.review()
            self.assertEqual(caught.exception.retry_after_seconds, delay)
            self.assert_one_post({"decision": "approve", "review_note": ""})

    def test_error_wrong_identity_or_incomplete_success_does_not_commit(self):
        for status, reply in (
            (422, {"ok": False}), (503, {"error_code": "unavailable"}),
            (200, {**self.APPROVED, "ok": False}), (200, {**self.APPROVED, "pending": True}),
            (200, {**self.APPROVED, "task_id": "other"}),
            (200, {**self.APPROVED, "proposal_id": "other"}),
            (200, self.REJECTED), (200, {"proposal_status": "PENDING"}), (200, []),
        ):
            with self.subTest(status=status, reply=reply):
                self.http.request.reset_mock()
                self.response(status, reply)
                with self.assertRaises(RuntimeError) as caught:
                    self.review()
                self.assertNotIsInstance(caught.exception, ProposalReviewPending)
                self.assert_one_post({"decision": "approve", "review_note": ""})

    def test_only_host_self_review_denial_is_recognized(self):
        for status, body, error in (
            (403, {"error": "self_review_forbidden"}, SelfReviewForbidden),
            (403, {"error": "planner role required"}, RuntimeError),
            (403, {"detail": "self_review_forbidden"}, RuntimeError),
            (403, {"error": "self_review_forbidden private-context"}, RuntimeError),
            (401, {"error": "self_review_forbidden"}, RuntimeError),
        ):
            with self.subTest(status=status, body=body):
                self.http.request.reset_mock()
                self.response(status, body)
                with self.assertRaises(RuntimeError) as caught:
                    self.review()
                self.assertIs(type(caught.exception), error)
                self.assertNotIn("private-context", str(caught.exception))
                self.assert_one_post({"decision": "approve", "review_note": ""})

    def test_uncertain_write_propagates_without_resend(self):
        self.http.request.side_effect = UncertainWriteError("disconnected")
        with self.assertRaises(UncertainWriteError):
            self.review()
        self.assert_one_post({"decision": "approve", "review_note": ""})


if __name__ == "__main__":
    unittest.main()
