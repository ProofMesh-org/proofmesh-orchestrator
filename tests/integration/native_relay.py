"""Opt-in integration test launched inside the Edge Verifier full_chain fixture."""
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
from urllib.parse import quote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from proofmesh_orchestrator.transport.http_pool import HttpEndpointClient
from proofmesh_orchestrator.transport.pm_client import (
    InactiveLease, LeaseEpochMismatch, PmHostClient, ProposalReviewPending,
    ProposalVerificationPending, SelfReviewForbidden,
)

TASK = "relay_test"
ROOT = "sixDividesThreeConsecutive"


def expect(ok, reason):
    if not ok:
        raise AssertionError(reason)


def stop(proc):
    proc.terminate()
    try:
        proc.wait(8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def start(stack, binary):
    env = os.environ
    expect(env.get("PG_CLUSTER_CONF_ROOT") and env.get("PGVERSION") == "16"
           and urlsplit(env["PM_VERIFY_URL"]).hostname == "127.0.0.1", "isolated test environment required")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    # Always create a disposable database. Never migrate the caller's database.
    db = "relay_" + secrets.token_hex(8)
    subprocess.run(["createdb", "-h", "127.0.0.1", db], check=True)
    credentials = ":".join(quote(env[key], safe="") for key in ("PGUSER", "PGPASSWORD"))
    accounts = {"Owner": "planner", "Ada": "planner", "Bea": "planner", "Cy": "prover"}
    tokens = {name: secrets.token_hex(32) for name in accounts}
    settings = {key: env[key] for key in env if key.startswith("PM_VERIFY_") or key in ("LANG", "PATH", "HOME", "SYSTEMROOT")}
    settings.update(
        PROOFMESH_DATABASE_URL=f"postgresql://{credentials}@127.0.0.1:{int(env['PGPORT'])}/{db}",
        PROOFMESH_RUST_HOST_TOKEN=secrets.token_hex(32), PROOFMESH_RUST_BACKEND="lean",
        PROOFMESH_RUST_TIER_OVERRIDES="relay-test=S",
        PROOFMESH_RUST_BIND=address, PROOFMESH_CAPABILITIES="core",
        PROOFMESH_RUST_MEMBER_TOKENS=";".join(f"{n}:{tokens[n]}:{roles}" for n, roles in accounts.items()),
        PROOFMESH_RUST_BACKGROUND_TASKS="true", PROOFMESH_RUST_RECLAIM_INTERVAL_SECS="1",
    )
    subprocess.run([binary, "--migrate"], env=settings, check=True, stdout=subprocess.DEVNULL)
    proc = subprocess.Popen([binary], env=settings, stdout=subprocess.DEVNULL)
    stack.callback(stop, proc)
    end = time.monotonic() + 15
    while True:
        try:
            socket.create_connection(("127.0.0.1", int(address.split(":")[1])), timeout=1).close()
            break
        except OSError:
            expect(proc.poll() is None and time.monotonic() < end, "test Host did not start")
            time.sleep(0.2)
    clients = {}
    for name, token in tokens.items():
        http = stack.enter_context(closing(HttpEndpointClient(
            "http://" + address, bearer_token=token, timeout_secs=65)))
        client = clients[name] = PmHostClient(http)
        expect(client.whoami()["member_id"] == name, "identity mismatch")
    return clients.values()


# From feature dece6cb, member_round.job_state (no local UI, board or graph imports).
def job_state(job):
    if job.get("pending") is True and job.get("status") in ("QUEUED", "RUNNING", "PENDING"):
        return "pending"
    if job.get("pending") is not False:
        return "unknown"
    result = job.get("result")
    if not isinstance(result, dict) or result.get("retryable") is True:
        return "fault"
    if (job.get("status") == "DONE" and result.get("ok") is True
            and result.get("trusted") is True and result.get("verified") is True
            and ((job.get("operation") == "propose_replan" and result.get("outcome") == "passed")
                 or (job.get("operation") == "submit_proof" and result.get("status") == "VERIFIED"
                     and result.get("outcome", "passed") == "passed"))):
        return "passed"
    if (job.get("status") == "DONE" and result.get("ok") is False and result.get("trusted") is True and
            (result.get("execution_class") == "PROOF_REJECTED" or
             result.get("error_code") in ("COMPILE_ERROR", "PROOF_REJECTED") or
             result.get("failure_class") == "proof_rejected")):
        return "rejected"
    return "fault"


def await_job(client, job):
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        time.sleep(2)
        result = client.get_verification_job(job)
        if result.get("pending") is False:
            print("relay job", result.get("operation"), result.get("status"), job_state(result))
            return result
    raise AssertionError("verification timeout")


def split(author, reviewer, target, names, statements, glue):
    args = dict(node_id=target, child_specs=[dict(node_id=k, statement=statements[k]) for k in names],
                rationale="Check the auxiliary identities independently.", glue_proof=glue)
    try:
        proposal = author.propose_split(**args)
    except ProposalVerificationPending as pending:
        job = await_job(author, pending.job_id)
        # A verification-only job never creates a proposal. Only a confirmed
        # pass for this node/version authorizes resubmitting the exact plan.
        expect(job_state(job) == "passed" and job["operation"] == "propose_replan"
               and job["node_id"] == target and job["node_version"] == pending.target_version
               and job["result"].get("verification_only") is True
               and job["result"]["target_version"] == pending.target_version, "wrong glue receipt")
        expect(author.get_task_node(TASK, target)["version"] == pending.target_version, "stale plan")
        proposal = author.propose_split(**args)
    expect(proposal["task_id"] == TASK and proposal["status"] == "PENDING", "invalid proposal")
    print("relay proposal", target)
    pid = proposal["proposal_id"]
    request = dict(task_id=TASK, proposal_id=pid, decision="approve")
    try:
        author.review_replan_proposal_rest(**request)
    except SelfReviewForbidden:
        print("relay self-review forbidden", target)
    else:
        raise AssertionError("self-review accepted")
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        rows = reviewer.list_proposals(TASK)["proposals"]
        expect(any(row.get("proposal_id") == pid and row["status"] == "PENDING"
                   for row in rows), "proposal lost")
        try:
            reviewer.review_replan_proposal_rest(**request)
            print("relay approved", target)
            return
        except ProposalReviewPending as pending:
            time.sleep(max(2, pending.retry_after_seconds or 0))
    raise AssertionError("review timeout")


def check_handoff(author, successor, first, claim, proof):
    node = claim["node_id"]
    expect(first["claimed_by"] == "Ada" and claim["claimed_by"] == "Cy"
           and claim["lease_epoch"] > first["lease_epoch"], "unexpected handoff")
    # Vary one condition at a time. Each attempt needs a fresh submission ID.
    for caller, epoch, expected in (
        (author, claim["lease_epoch"], InactiveLease),
        (successor, first["lease_epoch"], LeaseEpochMismatch),
    ):
        try:
            caller.submit_final(node_id=node, lease_epoch=epoch,
                                submission_id=secrets.token_hex(16), proof_body=proof)
        except expected:
            pass
        else:
            raise AssertionError("invalid lease accepted")
        nodes = successor.get_task_etag_cached(TASK)["nodes"]
        matches = [item for item in nodes if item["node_id"] == node]
        expect(len(matches) == 1 and matches[0]["status"] == "LEASED"
               and matches[0]["claimed_by"] == claim["claimed_by"]
               and matches[0]["draft_lease_matches"] is True
               and matches[0]["lease_epoch"] == claim["lease_epoch"],
               "successor lease changed")


def pilot(owner, author, reviewer, successor, source):
    statements, proofs = {}, {}
    prefix = "by\n  intro n"
    for chunk in source.strip().split("\n\n"):
        head, body = chunk.split(" := by\n")
        name, goal = head.removeprefix("theorem ").split(" (n : Nat) : ")
        statements[name] = "∀ (n : Nat), " + goal
        proofs[name] = prefix + "\n" + body
    owner.create_root_task(task_id=TASK, root_node_id=ROOT, module_name="Relay.Consecutive",
                           co_planners=["Ada", "Bea"], frozen_statement=statements[ROOT], imports=["Init"], allowed_imports=["Init"])
    print("relay root created")
    split(author, reviewer, ROOT, ["pairEven", "tripleStep"], statements, proofs[ROOT])
    split(author, reviewer, "pairEven", ["pairStep"], statements, proofs["pairEven"])
    bad = author.claim_node("tripleStep", model_id="relay-test")
    rejected = author.submit_final(node_id="tripleStep", lease_epoch=bad["lease_epoch"],
                                    submission_id=secrets.token_hex(16), proof_body="by intro n; rfl")
    if rejected.get("pending"):
        rejected = await_job(author, rejected["job_id"])
    expect(job_state(rejected) == "rejected", "invalid proof was not rejected")
    after = author.get_task_node(TASK, "tripleStep")
    print("relay after rejection", after["status"])
    expect(after["status"] in ("OPEN", "LEASED"), "unexpected state after rejection")
    if after["status"] == "LEASED":
        author.call_mcp_tool("save_checkpoint", dict(node_id="tripleStep", lease_epoch=bad["lease_epoch"],
            release=True, submission_id=secrets.token_hex(16)))
    first = author.claim_node("pairStep", model_id="relay-test")
    print("relay claimed")
    note = author.call_mcp_tool("task_notes", dict(action="post", task_id=TASK, node_id="pairStep",
        kind="proof_idea", content="Use commutativity then Nat.add_mul."))
    author.call_mcp_tool("save_checkpoint", dict(node_id="pairStep", lease_epoch=first["lease_epoch"],
        version=first["version"], code=prefix, note="Expand the product.", release=True,
        submission_id=secrets.token_hex(16)))
    notes = successor.list_node_notes(TASK, "pairStep")
    expect(notes["notes"][0]["note_id"] == note["note_id"], "note lost")
    page = successor.list_open_nodes_page(TASK, limit=1)
    cursor = page["next_after_node_id"]
    expect(cursor is not None, "missing second page")
    last = successor.list_open_nodes_page(TASK, limit=1, after_node_id=cursor)
    opened = {n["node_id"]: n for n in page["nodes"] + last["nodes"]}
    expect(last["next_after_node_id"] is None and set(opened) == {"tripleStep", "pairStep"}
           and opened["pairStep"]["has_checkpoint"], "invalid open work")
    detail = successor.get_task_node(TASK, "pairStep")
    expect(detail["version"] == first["version"] and detail["status"] == "OPEN", "changed target")
    print("relay note and two work pages recovered")
    for member, node in [(successor, "pairStep"), (author, "tripleStep")]:
        claim = member.claim_node(node, model_id="relay-test")
        proof = proofs[node]
        if node == "pairStep":
            saved = json.loads(claim["draft_checkpoint"])
            expect(saved["note"] == "Expand the product." and saved["partial_code"] == prefix,
                   "checkpoint lost")
            proof = saved["partial_code"] + proof.removeprefix(prefix)
            check_handoff(author, member, first, claim, proof)
            print("relay old holder and old epoch refused, successor lease retained")
        submission = dict(node_id=node, lease_epoch=claim["lease_epoch"], submission_id=secrets.token_hex(16))
        job = member.submit_final(**submission, proof_body=proof)
        if job.get("pending"):
            job = await_job(member, job["job_id"])
        expect(job_state(job) == "passed", "leaf did not pass")
        expect(member.get_task_node(TASK, node)["status"] == "VERIFIED", "leaf not verified")
        print("relay leaf", node, "VERIFIED")
        expect(member.lookup_submission(**submission)["job_id"] == job["job_id"], "job mismatch")
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        status = successor.get_task_etag_cached(TASK)["status"]
        if status == "PREFLIGHT_PASSED":
            print("relay root", status)
            return
        time.sleep(3)
    raise AssertionError("unexpected root status " + status)


if __name__ == "__main__":
    with ExitStack() as stack:
        pilot(*start(stack, sys.argv[1]), Path(sys.argv[2]).read_text(encoding="utf8"))
