# @author 署名：406464 — 大肥鱼 @ DeepSeek Harness
"""Typed ProofMesh Host client wrapping canonical MCP orthogonal tools and REST endpoints."""

from __future__ import annotations

import json
import re
from typing import Any

from .http_pool import HttpEndpointClient, UncertainWriteError

DISPATCH_BATCH_LIMIT = 50  # `pm-service/src/planner/mod.rs:405` hard cap


def _entity_id(value: str) -> str:
    """Match the Host identifier grammar before interpolating any REST path."""
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value):
        raise ValueError("invalid Host identifier")
    return value


def _submission_key(node_id: str, lease_epoch: int, submission_id: str) -> dict[str, Any]:
    if type(lease_epoch) is not int or not 1 <= lease_epoch <= 2**31 - 1:
        raise ValueError("lease_epoch must be the positive integer returned by claim")
    if not isinstance(submission_id, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", submission_id):
        raise ValueError("invalid submission_id")
    return {"node_id": _entity_id(node_id), "lease_epoch": lease_epoch, "submission_id": submission_id}


def _matching(reply: Any, **fields: Any) -> dict[str, Any]:
    if not isinstance(reply, dict) or any(
        type(reply.get(key)) is not type(value) or reply.get(key) != value
        for key, value in fields.items()
    ):
        raise RuntimeError("missing or mismatched Host response fields")
    return reply


class SelfReviewForbidden(RuntimeError):
    """The Host refused the proposer's own review."""


class InactiveLease(RuntimeError):
    """The caller does not hold an active lease for this proof."""


class LeaseEpochMismatch(RuntimeError):
    """The holder supplied a stale lease epoch."""


class ProposalReviewPending(RuntimeError):
    """The Host has not committed approval. Check the original proposal before retrying."""

    context = "proposal review HTTP 503"

    def __init__(self, retry_after_seconds: int | None) -> None:
        super().__init__(f"{self.context} (REPLAN_VERIFICATION_PENDING)")
        self.retry_after_seconds = retry_after_seconds


class ProposalVerificationPending(ProposalReviewPending):
    """A glue check was queued. No proposal has been created or approved yet."""

    context = "split verification pending"

    def __init__(self, job_id: str, target_version: int, retry_after_seconds: int | None) -> None:
        super().__init__(retry_after_seconds)
        self.job_id = job_id
        self.target_version = target_version


class PmHostClient:
    """Zero-modification adapter to `pm-host` (`POST /mcp` + REST `/api/*`)."""

    def __init__(self, http: HttpEndpointClient) -> None:
        self.http = http
        self._rpc_id = 0

    def call_mcp_tool(self, tool_name: str, arguments: dict[str, Any], *, retry_on_429: bool = False) -> Any:
        query = tool_name in {"get_verification_job", "list_work"}
        if retry_on_429 and not query:
            raise ValueError("automatic rate-limit retries require a read-only tool")
        self._rpc_id += 1
        body = {
            "jsonrpc": "2.0",
            "id": self._rpc_id,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        }
        resp = self.http.request("POST", "/mcp", json_body=body, retry_on_429=retry_on_429)
        if resp.status != 200:
            raise RuntimeError(f"MCP returned HTTP {resp.status}")
        # Never echo untrusted errors or malformed replies into logs.
        try:
            payload = resp.json()
            if (not isinstance(payload, dict) or payload.get("jsonrpc", "2.0") != "2.0"
                    or ("id" in payload and (type(payload["id"]) is not int or payload["id"] != body["id"]))):
                raise ValueError
            if "error" in payload:
                error = payload["error"]
                code = error.get("code") if isinstance(error, dict) else None
                raise RuntimeError(f"MCP error {code}" if type(code) is int else "MCP error")
            result = payload["result"]
            if not isinstance(result, dict) or type(result.get("isError", False)) is not bool:
                raise ValueError
            content = result["content"]
            if (not isinstance(content, list) or len(content) != 1 or not isinstance(content[0], dict)
                    or content[0].get("type", "text") != "text" or not isinstance(content[0].get("text"), str)):
                raise ValueError
            # Only classify specific Host tool errors. Do not echo arbitrary text.
            if (tool_name == "submit_proof" and result.get("isError") is True
                    and payload.get("id") == body["id"] and content[0].get("type") == "text"):
                if content[0]["text"] == "stale or inactive lease for submit_proof":
                    raise InactiveLease("MCP tool error")
                if content[0]["text"] == "lease_epoch does not match active node lease":
                    raise LeaseEpochMismatch("MCP tool error")
            try:
                reply = json.loads(content[0]["text"])
            except ValueError:
                if result.get("isError"):
                    raise RuntimeError("MCP tool error") from None
                raise
        except (ValueError, KeyError, RecursionError):
            if not query:
                raise UncertainWriteError("invalid MCP response, reconcile before retrying") from None
            raise RuntimeError("invalid MCP query response") from None
        if isinstance(reply, dict) and reply.get("error_code") == "REPLAN_VERIFICATION_PENDING":
            version = reply.get("target_version")
            seconds = reply.get("retry_after_seconds")
            if (tool_name == "replan_node" and arguments.get("action") == "propose"
                    and reply.get("operation") == "propose_replan"
                    and reply.get("node_id") == arguments.get("target_node_id")
                    and reply.get("pending") is True and reply.get("ok") is False
                    and type(version) is int and version >= 1):
                raise ProposalVerificationPending(
                    _entity_id(reply.get("job_id")), version,
                    seconds if type(seconds) is int and seconds >= 0 else None,
                )
            raise RuntimeError("invalid pending replan response")
        if result.get("isError") or (isinstance(reply, dict) and reply.get("ok") is False):
            raise RuntimeError("MCP tool error")
        return reply

    def _get_object(self, path: str) -> dict[str, Any]:
        resp = self.http.request("GET", path, retry_on_429=True, use_etag=True)
        if resp.status != 200:
            raise RuntimeError(f"Host query returned HTTP {resp.status}")
        try:
            return _matching(resp.json())
        except (ValueError, RecursionError):
            raise RuntimeError("invalid Host JSON response") from None

    def whoami(self) -> dict[str, Any]:
        """Obtain the bearer member and roles from the Host."""
        return _matching(self._get_object("/api/health"), ok=True)

    def list_proposals(self, task_id: str) -> dict[str, Any]:
        return _matching(self._get_object(f"/api/tasks/{_entity_id(task_id)}/proposals"), task_id=task_id)

    def propose_split(
        self, *, node_id: str, child_specs: list[dict[str, Any]], glue_proof: str, rationale: str,
    ) -> dict[str, Any]:
        """Submit one proposal for review. An unfinished glue check raises ProposalVerificationPending."""
        if not isinstance(child_specs, list) or not 1 <= len(child_specs) <= 8:
            raise ValueError("a split requires 1 to 8 children")
        if not isinstance(rationale, str) or not rationale.strip() or len(rationale.encode()) > 1024:
            raise ValueError("rationale must be nonempty and at most 1024 bytes")
        if not isinstance(glue_proof, str) or not glue_proof.strip():
            raise ValueError("glue_proof is required")
        for child in child_specs:
            if not isinstance(child, dict):
                raise ValueError("each child must be an object")
            _entity_id(child.get("node_id"))
            deps = child.get("depends_on", [])
            if not isinstance(deps, list) or len({_entity_id(d) for d in deps}) > 32:
                raise ValueError("invalid child dependencies")
        reply = self.call_mcp_tool("replan_node", {
            "action": "propose", "target_node_id": _entity_id(node_id), "child_specs": child_specs,
            "glue_proof": glue_proof, "rationale": rationale,
        })
        return _matching(reply, target_node_id=node_id)

    def claim_node(self, node_id: str, *, model_id: str | None = None) -> dict[str, Any]:
        """Claim a leaf under the authenticated identity, without force takeover."""
        args = {"node_id": _entity_id(node_id)}
        if model_id is not None:
            args["model_id"] = model_id
        return _matching(self.call_mcp_tool("claim_node", args), node_id=node_id)

    def submit_final(
        self, *, node_id: str, lease_epoch: int, submission_id: str, proof_body: str,
    ) -> dict[str, Any]:
        """Submit once. Reconcile a lost reply with lookup_submission under the same identity."""
        key = _submission_key(node_id, lease_epoch, submission_id)
        if not isinstance(proof_body, str) or not proof_body.strip():
            raise ValueError("proof_body is required")
        reply = self.call_mcp_tool("submit_proof", {**key, "mode": "final", "proof_body": proof_body})
        return _matching(reply, operation="submit_proof", **key)

    def return_proof_quota(self, job_id: str, node_id: str) -> dict[str, Any]:
        """Send a single opt-in request. An uncertain response requires a job read."""
        node_id = _entity_id(node_id)
        reply = self.call_mcp_tool("manage_lease", {
            "action": "release_after_submit", "job_id": _entity_id(job_id),
        })
        return _matching(reply, job_id=job_id, node_id=node_id,
                         verifier_accepted=True, verification_locked=True,
                         quota_occupied=False, quota_released_early=True,
                         can_release_after_submit=False)

    def get_verification_job(self, job_id: str) -> dict[str, Any]:
        """Poll an existing job by ID. The Host can settle it during this call."""
        reply = self.call_mcp_tool("get_verification_job", {"job_id": _entity_id(job_id)}, retry_on_429=True)
        return _matching(reply, job_id=job_id)

    def lookup_submission(self, *, node_id: str, lease_epoch: int, submission_id: str) -> dict[str, Any]:
        """Strictly read-only reconciliation, including after an uncertain write."""
        key = {"operation": "submit_proof", **_submission_key(node_id, lease_epoch, submission_id)}
        return _matching(self.call_mcp_tool("get_verification_job", key, retry_on_429=True), **key)

    def create_root_task(
        self,
        *,
        module_name: str,
        frozen_statement: str,
        allowed_imports: list[str] | None = None,
        priority: int = 50,
        tags: list[str] | None = None,
        task_id: str | None = None,
        root_node_id: str | None = None,
        co_planners: list[str] | None = None,
        imports: list[str] | None = None,
    ) -> dict[str, Any]:
        """Create a single-root task via `manage_task(action='create')` (`module_name` requires `A.B`)."""
        if "." not in module_name:
            raise ValueError("pm-host requires a dotted module_name")
        args: dict[str, Any] = {
            "action": "create",
            "module_name": module_name,
            "frozen_statement": frozen_statement,
            "backend": "lean",
            "priority": priority,
        }
        # TaskPolicyMetadata returns task_id but omits the generated root ID.
        # Let callers persist their own mapping before the first write.
        if task_id is not None:
            args["task_id"] = _entity_id(task_id)
        if root_node_id is not None:
            args["root_node_id"] = _entity_id(root_node_id)
        if co_planners is not None:
            if not isinstance(co_planners, list) or len(co_planners) > 32:
                raise ValueError("co_planners must be a list of at most 32 members")
            if not all(isinstance(m, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,31}", m)
                       for m in co_planners):
                raise ValueError("invalid co-planner member ID")
            args["co_planners"] = co_planners
        if imports is not None:
            args["imports"] = imports
        if allowed_imports is not None:
            args["allowed_imports"] = allowed_imports
        if tags:
            args["tags"] = tags
        reply = self.call_mcp_tool("manage_task", args)
        return _matching(reply, task_id=task_id) if task_id is not None else _matching(reply)

    def execute_replan(
        self,
        *,
        node_id: str,
        child_specs: list[dict[str, Any]],
        glue_proof: str,
        keep_children: list[str] | None = None,
        shared_child_ids: list[str] | None = None,
        glue_helpers: str | None = None,
        rationale: str = "automated orchestrator graph expansion",
    ) -> dict[str, Any]:
        """Execute Planner lease-free `replan_node(action='execute')` (`1..=8` total children)."""
        total = len(child_specs) + len(keep_children or []) + len(shared_child_ids or [])
        if not (1 <= total <= 8):
            raise ValueError(f"pm-host replan_node requires 1..=8 total children, got {total}")
        for spec in child_specs:
            deps = spec.get("depends_on") or []
            if len(deps) > 32:
                raise ValueError(f"child_spec.depends_on exceeds 32 limit ({len(deps)})")
        args: dict[str, Any] = {
            "action": "execute",
            "node_id": node_id,
            "child_specs": child_specs,
            "glue_proof": glue_proof,
            "rationale": rationale[:1024],
        }
        if keep_children:
            args["keep_children"] = keep_children
        if shared_child_ids:
            args["shared_child_ids"] = shared_child_ids
        if glue_helpers:
            args["glue_helpers"] = glue_helpers
        return self.call_mcp_tool("replan_node", args)

    def review_replan_proposal_rest(
        self,
        *,
        task_id: str,
        proposal_id: str,
        decision: str,
        reason: str = "",
        review_note: str | None = None,
        small_case: str = "",
        counterexample: str = "",
    ) -> dict[str, Any]:
        """Submit one authorized review. Return only a committed Host decision."""
        if decision not in ("approve", "reject"):
            raise ValueError("decision must be approve or reject")
        if review_note is not None and reason and review_note != reason:
            raise ValueError("conflicting reason and review_note")
        note = reason if review_note is None else review_note
        for name, value, limit in (
            ("review_note", note, 1024), ("small_case", small_case, 2048),
            ("counterexample", counterexample, 2048),
        ):
            if not isinstance(value, str) or len(value.encode("utf-8")) > limit:
                raise ValueError(f"{name} must be a string of at most {limit} bytes")
        body = {"decision": decision, "review_note": note}
        if small_case or counterexample:
            if decision != "reject" or not note.strip():
                raise ValueError("evidence requires rejection with a review note")
            if small_case:
                body["small_case"] = small_case
            if counterexample:
                body["counterexample"] = counterexample

        resp = self.http.request(
            "POST",
            f"/api/tasks/{_entity_id(task_id)}/proposals/{_entity_id(proposal_id)}/review",
            json_body=body,
            retry_on_429=False,
        )
        if resp.status not in (200, 201, 403, 503):
            raise RuntimeError(f"proposal review HTTP {resp.status}")
        try:
            reply = resp.json()
        except (ValueError, RecursionError):
            raise RuntimeError(f"invalid proposal review HTTP {resp.status} response") from None
        if resp.status == 403:
            if isinstance(reply, dict) and reply.get("error") == "self_review_forbidden":
                raise SelfReviewForbidden("proposal review HTTP 403")
            raise RuntimeError("proposal review HTTP 403")
        if not isinstance(reply, dict):
            raise RuntimeError("invalid proposal review response")
        if resp.status == 503:
            if (decision == "approve" and reply.get("error_code") == "REPLAN_VERIFICATION_PENDING"
                    and reply.get("proposal_id") == proposal_id
                    and reply.get("proposal_status") == "PENDING"):
                seconds = reply.get("retry_after_seconds")
                if type(seconds) is not int or seconds < 0:
                    header = resp.headers.get("retry-after", "").strip()
                    seconds = int(header) if header.isdecimal() and len(header) <= 9 else None
                raise ProposalReviewPending(seconds)
            raise RuntimeError("proposal review HTTP 503")

        committed = (
            reply.get("proposal_status") == "APPROVED" and reply.get("status") == "DECOMPOSED"
            if decision == "approve" else reply.get("status") == "REJECTED"
        )
        if (not committed or reply.get("task_id") != task_id
                or reply.get("proposal_id") != proposal_id or reply.get("ok", True) is not True
                or reply.get("pending", False) is not False or reply.get("error_code")):
            raise RuntimeError("unconfirmed proposal review, check the proposal status")
        return reply

    def pause_and_release_nodes_batched(self, node_ids: list[str], *, reason: str) -> list[dict[str, Any]]:
        """Freeze and force-release affected downstream nodes in batches of `<= 50`."""
        unique = list(dict.fromkeys(node_ids))
        replies: list[dict[str, Any]] = []
        for i in range(0, len(unique), DISPATCH_BATCH_LIMIT):
            chunk = unique[i : i + DISPATCH_BATCH_LIMIT]
            reply = self.call_mcp_tool(
                "update_node",
                {
                    "action": "dispatch",
                    "node_ids": chunk,
                    "paused": True,
                    "force_release": True,
                    "reason": reason[:512],
                },
            )
            replies.append(reply)
        return replies

    def get_task_node(self, task_id: str, node_id: str) -> dict[str, Any]:
        """Read a workbench node without fetching the entire proof tree."""
        path = f"/api/tasks/{_entity_id(task_id)}/nodes/{_entity_id(node_id)}"
        node = _matching(self._get_object(path), task_id=task_id, node_id=node_id)
        if type(node.get("version")) is not int or node["version"] < 1:
            raise RuntimeError("invalid node version")
        return node

    def list_node_notes(self, task_id: str, node_id: str, *, limit: int = 5) -> dict[str, Any]:
        """Read only the requested node. Preserve the Host's peer-content delimiters."""
        if type(limit) is not int or not 1 <= limit <= 50:
            raise ValueError("invalid note page size")
        path = f"/api/tasks/{_entity_id(task_id)}/notes?node_id={_entity_id(node_id)}&limit={limit}"
        page = _matching(self._get_object(path), task_id=task_id)
        notes = page.get("notes")
        if not isinstance(notes, list) or len(notes) > limit:
            raise RuntimeError("invalid note page")
        for note in notes:
            _matching(note, task_id=task_id, node_id=node_id)
        return page

    def list_open_nodes_page(self, task_id: str, *, limit: int = 25,
                             after_node_id: str | None = None) -> dict[str, Any]:
        """One bounded MCP page. A null cursor ends the scan."""
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("invalid work page size")
        args = {"view": "open_nodes", "task_id": _entity_id(task_id), "limit": limit}
        if after_node_id is not None:
            args["after_node_id"] = _entity_id(after_node_id)
        page = _matching(self.call_mcp_tool("list_work", args, retry_on_429=True), task_id=task_id)
        nodes = page.get("nodes")
        if not isinstance(nodes, list) or len(nodes) > limit or "next_after_node_id" not in page:
            raise RuntimeError("invalid open-node page")
        ids = [_entity_id(_matching(n, task_id=task_id).get("node_id")) for n in nodes]
        cursor = page["next_after_node_id"]
        if (len(set(ids)) != len(ids) or after_node_id in ids
                or (cursor is not None and (not ids or cursor != ids[-1]))):
            raise RuntimeError("invalid open-node cursor")
        return page

    def list_open_nodes_exempt(self, task_id: str, *, ready_only: bool = False) -> Any:
        """Traffic-exempt (`Cost = None` in `traffic.rs`) open-node poll."""
        return self.call_mcp_tool(
            "list_work",
            {"view": "open_nodes", "task_id": task_id, "ready_only": ready_only},
            retry_on_429=True,
        )

    def get_task_etag_cached(self, task_id: str) -> dict[str, Any]:
        """ETag-cached (`304` = 0 byte cost) + `429 Retry-After` task snapshot read."""
        return _matching(self._get_object(f"/api/tasks/{_entity_id(task_id)}"), task_id=task_id)
