"""Small, token-scoped submission receipts on the scheduler login host.

The receipt is control state, never an Agent or a background service. In
particular, an empty scheduler query is not proof that submission failed.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class SubmissionResult:
    state: str
    job_id: str | None = None
    detail: str = ""


def request_digest(command: tuple[str, ...]) -> str:
    return hashlib.sha256(json.dumps(list(command), separators=(",", ":")).encode()).hexdigest()


def parse_submission_result(output: str, digest: str) -> SubmissionResult:
    value: Any = json.loads(output)
    if not isinstance(value, dict) or value.get("request_sha256") != digest:
        raise ValueError("submission receipt identity does not match this request")
    state = value.get("state")
    if state not in {"missing", "prepared", "submitting", "accepted", "rejected", "canceled"}:
        raise ValueError("invalid submission receipt state")
    job_id = value.get("job_id")
    if state == "accepted":
        if not isinstance(job_id, str) or not job_id.isascii() or not job_id.isdigit():
            raise ValueError("accepted submission receipt lacks a valid Job ID")
        if int(job_id) <= 0:
            raise ValueError("accepted submission receipt has an invalid Job ID")
    elif job_id is not None:
        raise ValueError("unaccepted submission receipt contains a Job ID")
    detail = value.get("detail", "")
    if not isinstance(detail, str):
        raise ValueError("invalid submission receipt detail")
    return SubmissionResult(state, job_id, detail[:2048])


# Python's stdlib is available on the scheduler host. flock serializes a late
# submit with cancel: canceling a request that never arrived creates a tombstone
# which that late submit must observe. A crashed submitting request stays unknown.
SUBMISSION_SCRIPT = r'''
import fcntl, hashlib, json, os, pathlib, re, subprocess, sys, tempfile

request = json.load(sys.stdin)
operation = request["operation"]
if operation not in {"submit", "inspect", "cancel"}:
    raise ValueError("invalid submission operation")
command = request["command"]
if not isinstance(command, list) or not command or command[0] != "sbatch":
    raise ValueError("invalid submission command")
if any(not isinstance(arg, str) for arg in command):
    raise ValueError("invalid submission arguments")
digest = hashlib.sha256(json.dumps(command, separators=(",", ":")).encode()).hexdigest()
if digest != request["request_sha256"]:
    raise ValueError("submission request checksum mismatch")
namespace, token = request["namespace"], request["token"]
identifier = r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}"
if not re.fullmatch(identifier, namespace) or not re.fullmatch(identifier, token):
    raise ValueError("invalid submission identity")
os.umask(0o077)
root = pathlib.Path("/var/tmp") / str(os.getuid()) / namespace / "control" / "submissions"
root.mkdir(parents=True, exist_ok=True)
if root.is_symlink() or root.stat().st_uid != os.getuid():
    raise ValueError("unsafe submission receipt directory")
path = root / (token + ".json")
lock_path = root / (token + ".lock")
def result(state, detail="", job_id=None):
    return dict(request_sha256=digest, state=state, detail=detail, job_id=job_id)
def emit(value):
    print(json.dumps(value, separators=(",", ":")), flush=True)
def save(value):
    fd, temporary = tempfile.mkstemp(prefix="." + token + ".", dir=root)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(value, stream, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
if lock_path.is_symlink() or path.is_symlink():
    raise ValueError("unsafe submission receipt path")
# No unbounded per-request state growth: refuse new requests at capacity.
if not lock_path.exists() and sum(1 for _ in root.iterdir()) >= 2048:
    raise RuntimeError("submission receipt capacity reached; retain existing identities")
with lock_path.open("a+") as lock:
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        emit(result("submitting", "Submission command is still running; no retry was made"))
        sys.exit(0)
    try:
        value = json.loads(path.read_text())
    except FileNotFoundError:
        value = None
    if value is not None:
        if value.get("request_sha256") != digest:
            raise ValueError("stored submission receipt identity mismatch")
        if value.get("state") not in {"prepared", "submitting", "accepted", "rejected", "canceled"}:
            raise ValueError("stored submission receipt state is invalid")
    if operation == "inspect":
        emit(value or result("missing", "No submission receipt is available"))
    elif operation == "cancel":
        if value is None or value["state"] == "prepared":
            value = result("canceled", "Submission canceled before sbatch was invoked")
            save(value)
        emit(value)
    elif value is not None:
        # An SSH retry must never invoke sbatch a second time, even if the
        # previous result was rejection, cancellation, or an unknown outcome.
        emit(value)
    else:
        save(result("prepared"))
        try:
            # Validation does not allocate resources. Its failure is therefore
            # a definitive rejection, unlike a lost submit RPC response.
            checked = subprocess.run([command[0], "--test-only", *command[1:]],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                universal_newlines=True, timeout=20)
            if checked.returncode:
                value = result("rejected", (checked.stderr or checked.stdout).strip()[:2048])
                save(value)
            else:
                save(result("submitting"))
                submitted = subprocess.run(command, stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    universal_newlines=True, timeout=60)
                output = submitted.stdout.strip()
                matched = re.fullmatch(r"([1-9][0-9]*)(?:;[A-Za-z0-9_.-]+)?", output)
                if submitted.returncode == 0 and matched:
                    value = result("accepted", job_id=matched.group(1))
                else:
                    value = result("submitting", "sbatch exit %s: %s" %
                        (submitted.returncode, (submitted.stderr or output).strip()[:1800]))
                save(value)
        except Exception as exc:
            # Preserve whether sbatch could have been invoked. A process crash
            # or a failed durable write must not turn uncertainty into rejection.
            value = json.loads(path.read_text())
            value["detail"] = (type(exc).__name__ + ": " + str(exc))[:2048]
            save(value)
        emit(value)
'''
