# Future Architecture — CliniExpert Orchestrator

This document captures the planned evolution of the orchestrator from the current Phase-0 MVP toward a distributed, fault-tolerant, 21 CFR Part 11-compliant execution system.

---

## Phase Overview

| Phase | Goal | Status |
|---|---|---|
| **Phase-0** | Working single-node pipeline: terraform → ansible → archive, SQLite state, local S3 artifacts | ✅ MVP complete |
| **Phase-1** | Queue-based worker manager, concurrent execution throttling, `/plan` + `/execute` API split | 🔲 Planned |
| **Phase-2** | Spot-instance fault tolerance, checkpoint-resume, hash-gated execution, distributed state store | 🔲 Planned |
| **Phase-3** | Pure-logic pipeline (no I/O inside builder), all external I/O injected from API/worker layer | 🔲 Planned |

---

## Phase-1: Queue-Based Concurrent Execution

### The Problem Phase-0 Doesn't Solve
The current pipeline runs executions serially, one at a time, triggered directly from the API process. Multiple concurrent clinical trials require independent workers pulling from a shared queue with throttling.

### Architecture

```
Client
  │
  ├─ POST /plan  (blocking HTTP)
  │     ├─ Runs terraform plan (no apply)
  │     ├─ Runs ansible --check --diff
  │     ├─ Stores artifacts → S3: plans/{plan_id}/tf.plan
  │     ├─ Stores diff      → S3: plans/{plan_id}/ansible_diff.json
  │     └─ Returns { plan_id, tf_hash, ansible_diff_hash }
  │
  ├─ POST /execute { plan_id }
  │     ├─ Writes job to queue (SQS or Redis)
  │     └─ Returns { execution_id }
  │
  └─ GET /executions/{execution_id}
        └─ Returns current step, status, timestamps
```

### Worker Design
- Fixed concurrency cap (e.g., 3 simultaneous executions per worker host)
- Pulls from queue in a loop; semaphore-limited
- Each execution runs in its own isolated output directory (already Phase-0 convention)
- On completion or failure: writes final state to state store and S3

### Minimal Worker Manager (Phase-1 Target)
```python
# Sketch — not implemented yet
import asyncio
from collections.abc import Callable

class WorkerManager:
    def __init__(self, max_concurrent: int, job_fn: Callable) -> None:
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._job_fn = job_fn

    async def run(self, job: dict) -> None:
        async with self._semaphore:
            await asyncio.to_thread(self._job_fn, job)
```

---

## Phase-2: Spot-Instance Fault Tolerance

### Spot Interruption Handling
AWS gives a 2-minute SIGTERM warning via the instance metadata service before terminating a spot instance. The worker must:

1. Poll `http://169.254.169.254/latest/meta-data/spot/termination-time` in a background thread
2. On detection: flush current step checkpoint to state store
3. Requeue the job with `resume_from_step = last_completed_step`
4. Exit cleanly

### Checkpoint-Resume Contract
The SQLite step-state DAO already tracks which steps have completed. On cold start:
- Worker queries state store for `execution_id` status
- If steps are `IN_PROGRESS` or `PENDING` with prior completions → resume from last completed step
- If `COMPLETE` → skip (idempotency)

This requires **all steps to be idempotent**:
- Terraform: ✅ naturally idempotent (`terraform apply` on existing state is a no-op)
- Ansible: ✅ if playbooks are written idempotently (check mode + `--tags`)
- Archive: ✅ if S3 key is deterministic (`executions/{exec_id}/archive.json`)

### Hash-Gated Execution (21 CFR Part 11)
Before the worker applies anything in `/execute`:

```
1. Fetch S3: plans/{plan_id}/ansible_diff.json  →  stored_hash
2. Re-run ansible --check --diff                →  live_hash
3. If stored_hash != live_hash:
       → HARD STOP — log audit event with timestamp, operator, plan_id
       → DO NOT retry — require a new /plan call
4. If hashes match:
       → Apply terraform from stored plan binary
       → Run ansible apply
       → Archive outputs
```

This comparison is the electronic record integrity gate required for 21 CFR Part 11 §11.10(e).

### Distributed State Store
Replace SQLite with a DAO interface in Phase-0 so the backend can be swapped:

```python
# Phase-0 target — interface only, SQLite impl
class ExecutionStateStore(Protocol):
    def get_step_status(self, execution_id: str, step: str) -> StepStatus: ...
    def set_step_status(self, execution_id: str, step: str, status: StepStatus) -> None: ...
    def get_all_outputs(self, execution_id: str) -> dict: ...
```

Phase-2 impl: DynamoDB (survives worker termination, accessible by any worker in the fleet).

---

## Phase-3: Pure-Logic Pipeline

### The Goal
`PipelineBuilder` and all step functions should contain **zero external I/O** — no DAO calls, no `get_study_info()` lookups, no S3 reads. All data is injected by the API/worker layer before `builder.run()` is called.

### Why
- Testability: unit-test the pipeline with pure Python dicts, no mocks needed
- Phase-2 workers can substitute DynamoDB, RDS, or a config service without touching pipeline logic
- Separation of policy (API decides what to run) from mechanism (pipeline executes it)

### Contract Change
```python
# Current (Phase-0)
builder = PipelineBuilder(uc_id="uc_web_deployment", study_name="...")
builder.run()

# Phase-3 target
context = PipelineContext(
    study_info=study_info,        # injected by worker from config service
    exec_env=exec_env,            # injected by worker
    plan_artifacts=plan_artifacts, # injected by worker from S3
)
builder = PipelineBuilder(context)
builder.run()   # no I/O inside — all external calls happen before this
```

---

## Registry Pattern for UC → Step Mapping

Currently `UC_REGISTRY` in `steps.py` co-locates step logic and use-case definitions. The target split:

```
pipeline/
  registry.py    ← pure data: { "uc_web_deployment": ["terraform", "ansible", "archive"] }
  steps/
    terraform.py ← run_terraform(), terraform_pre_step(), terraform_post_step()
    ansible.py   ← run_ansible(), ansible_pre_step()
    archive.py   ← run_archive()
  hooks.py       ← @pre_step / @post_step decorators + hook registry
  builder.py     ← reads from registry.py, calls steps/* via hook system
```

`builder.py` becomes fully data-driven: it reads the step list from `registry.py`, resolves each step function by name, and executes them — no step names hardcoded inside the builder.

---

## 21 CFR Part 11 Compliance Checklist

| Requirement | §11 Reference | Current State | Phase Target |
|---|---|---|---|
| Immutable audit trail for each execution | §11.10(e) | Hash chain in builder (in-memory) | Phase-2: S3 Object Lock (WORM) on `plans/` and `executions/` |
| Operator identity on each action | §11.10(d) | Not implemented | Phase-2: execution context carries `operator_id` from auth layer |
| Hash comparison before apply | §11.10(e) | Not implemented | Phase-2: ansible diff hash gate (see above) |
| No silent retries on integrity failure | §11.10(e) | Tenacity retries all failures | Phase-2: hash mismatch is a hard stop, not a retry condition |
| Electronic records are accurate and complete | §11.10(b) | S3 archive step saves outputs | Phase-2: S3 WORM + DynamoDB audit log |
| Audit log tamper-evident | §11.10(e) | Not implemented | Phase-3: append-only log with hash chain per record |

---

## Immediate Phase-0 Guards (Don't Design Against Phase-2)

These are low-cost decisions in Phase-0 that avoid blocking Phase-2:

| Don't Do | Do Instead |
|---|---|
| `run_terraform()` always does plan+apply atomically | Add a `mode: Literal["plan", "apply"]` param now, even if only `"apply"` is used |
| Plan artifacts stored only on local disk | Always mirror to S3 (already partial — extend to include `tf.plan` binary) |
| `StudyInfo` fetched inside `builder.py` | Pass it as a constructor argument; fetch in `execution_manager.py` |
| SQLite DAO used directly in builder | Hide behind a `Protocol` interface now |
| Tenacity retries hash mismatches | Separate retriable errors (AWS API throttle) from integrity errors (hash mismatch) |
