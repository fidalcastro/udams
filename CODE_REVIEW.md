# Code Review & Improvement Guide

Structured review of the Phase-0 orchestrator. Each section identifies a specific concern, current state, what to improve, and why it matters for Phase-1/2 delivery.

---

## 1. Concern Separation

### 1.1 `steps.py` Is a Monolith

**Current state:** `steps.py` contains step execution logic, pre/post hooks, hook registration, the UC registry, and `run_step_with_hooks()` — all in one file.

**Problem:** Any change to the UC registry touches the same file as terraform execution logic. Hook registration is implicit and hard to trace.

**Target structure:**
```
pipeline/
  registry.py       ← UC_REGISTRY dict only (pure data, no imports of step logic)
  hooks.py          ← @pre_step / @post_step decorators + HookRegistry class
  steps/
    __init__.py     ← exports run_step_with_hooks() only
    terraform.py
    ansible.py
    archive.py
```

**Rule of thumb:** If a file imports both `subprocess` and a Pydantic model and also defines a plain dict, it has too many concerns.

---

### 1.2 `execution_manager.py` Mixes Directory Scaffolding with Config Retrieval

**Current state:** `ExecutionManager` (directory creation, path computation) and `get_study_info()` (config registry) live in the same file.

**Problem:** Unit-testing directory scaffolding requires the study registry to be importable. Phase-3 will replace `get_study_info()` with an external service call — that change will touch scaffolding tests unnecessarily.

**Target split:**
```
pipeline/
  execution_manager.py  ← ExecutionManager (mkdir, path computation) only
  study_registry.py     ← get_study_info() — later replaced by a service client
```

---

### 1.3 `builder.py` Calls `get_study_info()` Directly

**Current state:** `PipelineBuilder.__init__` or `run()` resolves `StudyInfo` inline.

**Problem:** Blocks Phase-3 pure-logic pipeline goal. Every test of `PipelineBuilder` requires a valid study name.

**Fix (Phase-0, low cost):**
```python
# Before
builder = PipelineBuilder(uc_id=..., study_name=...)

# After — caller is responsible for resolution
study_info = get_study_info(study_name)
builder = PipelineBuilder(uc_id=..., study_info=study_info)
```

---

## 2. System Design

### 2.1 State Store Is Not Behind an Interface

**Current state:** `PipelineBuilder` and steps reference the SQLite DAO as a concrete class.

**Problem:** Swapping to DynamoDB in Phase-2 requires touching every call site.

**Fix — define a `Protocol` now, SQLite as the impl:**
```python
# pipeline/state_store.py
from typing import Protocol

class ExecutionStateStore(Protocol):
    def get_step_status(self, execution_id: str, step: str) -> StepStatus: ...
    def set_step_status(self, execution_id: str, step: str, status: StepStatus) -> None: ...
    def get_all_outputs(self, execution_id: str) -> dict: ...
```

Pass the concrete `SQLiteStateStore` instance at the `PipelineBuilder` constructor. No step function imports SQLite directly.

---

### 2.2 Terraform Plan and Apply Are Atomic — No Plan Mode

**Current state:** `run_terraform()` always runs `init → plan → apply` in sequence.

**Problem:** Phase-1 `/plan` endpoint needs to run plan, store the binary to S3, and return without applying. Current design forces code duplication.

**Fix (add now, costs nothing):**
```python
def run_terraform(inputs: dict, mode: Literal["plan_only", "apply"] = "apply") -> dict:
    ...
    if mode == "plan_only":
        # run init + plan -out=tf.plan, upload tf.plan to S3, return plan_id
        return {"plan_id": plan_id, "plan_s3_key": key}
    # else: full apply flow (current behavior)
```

---

### 2.3 No Separation of Retriable vs. Non-Retriable Errors

**Current state:** `tenacity` wraps the entire step execution, retrying all exceptions.

**Problem:** A hash mismatch (integrity failure) should never be retried — it requires human review. An AWS `ThrottlingException` should be retried with backoff. These are currently indistinguishable.

**Fix:**
```python
class IntegrityError(Exception):
    """Raised when a hash comparison fails. Must not be retried."""

@retry(
    retry=retry_if_not_exception_type(IntegrityError),
    wait=wait_exponential_jitter(initial=2, max=30),
    stop=stop_after_attempt(3),
    reraise=True,
)
def run_step_with_hooks(...): ...
```

---

### 2.4 `S3Manager` Creates Per-Execution Buckets

**Current state:** The archive step creates a `clini-expert-test-{ts}-terraform-state` bucket per execution that is never cleaned up.

**Problem:** Unbounded bucket proliferation. S3 bucket creation has a global rate limit (100/account/day default).

**Fix (Phase-1):** Use a single shared bucket with a prefix per execution:
```
s3://cliniexpert-artifacts/executions/{execution_id}/terraform_summary.json
s3://cliniexpert-artifacts/executions/{execution_id}/ansible_outputs.json
```

---

### 2.5 UC Registry and Step Function Resolution Are Implicit

**Current state:** Registry maps UC IDs to step name strings; string → callable resolution is done via a local dict or `if/elif` chain.

**Fix — explicit callable registry:**
```python
# pipeline/registry.py
from pipeline.steps.terraform import run_terraform
from pipeline.steps.ansible import run_ansible
from pipeline.steps.archive import run_archive

STEP_FUNCTIONS: dict[str, Callable] = {
    "terraform": run_terraform,
    "ansible": run_ansible,
    "archive": run_archive,
}

UC_REGISTRY: dict[str, list[str]] = {
    "uc_web_deployment": ["terraform", "ansible", "archive"],
}
```

`PipelineBuilder` resolves `STEP_FUNCTIONS[step_name]` — a `KeyError` is a clear contract violation at startup, not a silent no-op mid-run.

---

## 3. Troubleshooting & Log Management

### 3.1 No Structured Logging

**Current state:** `utils/logger.py` uses `logging.getLogger` with string messages.

**Problem:** Searching logs for a specific `execution_id` across steps requires grepping unstructured text. With multiple workers in Phase-2, correlating log lines is impractical.

**Fix — bind context to every log call:**
```python
import structlog

log = structlog.get_logger()

# In every step entry point:
log = log.bind(execution_id=execution_id, step=step_name, uc_id=uc_id)
log.info("step_started")
log.info("step_completed", duration_s=elapsed)
log.error("step_failed", error=str(exc), attempt=attempt_number)
```

Every log line carries `execution_id` as a searchable field. CloudWatch Logs Insights or any log aggregator can filter by it.

**Minimum without `structlog`:** prefix every message with `[exec:{execution_id}][step:{step}]`.

---

### 3.2 Step Timing Is Not Logged

**Current state:** Step start/end are logged but elapsed time is not captured.

**Problem:** Cannot identify the bottleneck step without manual log timestamp diffing.

**Fix — wrap in `run_step_with_hooks`:**
```python
import time

start = time.monotonic()
try:
    result = step_fn(inputs)
finally:
    elapsed = time.monotonic() - start
    logger.info("[exec:%s][step:%s] completed in %.2fs", execution_id, step_name, elapsed)
```

---

### 3.3 Ansible Raw Output Not Preserved on Failure

**Current state:** `run_ansible()` captures stdout/stderr but the parsed `AnsibleOutputs` model may lose raw detail when a task fails.

**Problem:** When ansible fails mid-playbook, the failing task name and host are buried in unparsed stdout.

**Fix:** Always write raw output to the execution directory:
```python
(output_dir / "ansible_raw.log").write_text(
    proc.stdout + "\n--- STDERR ---\n" + proc.stderr
)
```

Archive this file to S3 alongside structured outputs. On failure, the troubleshooter has the full playbook trace.

---

### 3.4 Terraform Output Parsing Fails Silently

**Current state:** `terraform output -json` is parsed; if a variable is missing it returns `None` or raises a `KeyError` far downstream.

**Problem:** A misconfigured terraform module (missing output block) causes a cryptic failure in the ansible pre-step, not at the parse site.

**Fix — validate at parse time with Pydantic:**
```python
@field_validator("instance_ip")
@classmethod
def ip_must_be_set(cls, v: str) -> str:
    if not v:
        raise ValueError("instance_ip is empty — check output blocks in main.tf")
    return v
```

---

### 3.5 No Request Trace ID Between API and Worker

**Current state:** The API generates `execution_id` but there is no trace ID propagating from the HTTP request to worker logs.

**Problem:** A client reports "my execution failed" with only a timestamp. Correlating the API log entry to the worker log entry is manual.

**Fix (Phase-1):** Accept an optional `X-Request-ID` header in the API; pass it as `trace_id` in the queued job payload; bind it in worker logs alongside `execution_id`.

---

## 4. Code Quality

### 4.1 `find_terraform_path()` Is User-Specific and Fails Silently

**Current state:** Hardcoded WinGet path for one user; other machines fall back to mock mode silently.

**Fix:**
```python
import shutil

def find_terraform_path() -> str | None:
    on_path = shutil.which("terraform")
    if on_path:
        return on_path
    candidates = [
        r"C:\Users\Fidal Castro\AppData\Local\...\terraform.exe",  # dev machine
    ]
    for c in candidates:
        if os.path.exists(c):
            return c
    logger.warning("terraform binary not found — mock mode will be used")
    return None
```

Never silently fall into mock mode in production without a visible warning.

---

### 4.2 Hash Chain Correctness Is Not Tested

**Current state:** `builder.py` computes a hash chain over step outputs but there is no test asserting it is correct or tamper-evident.

**Problem:** This is the core audit primitive for 21 CFR Part 11. A silent bug here has compliance consequences.

**Fix — add two unit tests:**
```python
def test_hash_chain_is_deterministic():
    chain1 = compute_hash_chain([{"step": "terraform", "outputs": {"ip": "1.2.3.4"}}])
    chain2 = compute_hash_chain([{"step": "terraform", "outputs": {"ip": "1.2.3.4"}}])
    assert chain1 == chain2

def test_hash_chain_is_sensitive_to_output_changes():
    chain1 = compute_hash_chain([{"step": "terraform", "outputs": {"ip": "1.2.3.4"}}])
    chain2 = compute_hash_chain([{"step": "terraform", "outputs": {"ip": "1.2.3.5"}}])
    assert chain1 != chain2
```

---

## 5. Spot-Instance Readiness Checklist

Items to validate before running workers on spot instances:

- [ ] All steps are idempotent (re-running a completed step is a safe no-op)
- [ ] Step state is persisted **before** the step starts (not only after)
- [ ] Spot interruption polling thread implemented in the worker (`169.254.169.254/latest/meta-data/spot/termination-time`)
- [ ] Jobs are requeued (not dropped) on worker SIGTERM
- [ ] S3 artifact keys are deterministic (not timestamp-based)
- [ ] `IntegrityError` is excluded from tenacity retry scope
- [ ] Hash comparison gate is implemented before any `apply` operation
- [ ] Audit events are written to a tamper-evident store (S3 WORM or DynamoDB)
