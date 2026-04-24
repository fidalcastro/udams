# CliniExpert Orchestrator — System Design & Architecture

## Table of Contents
1. [System Overview](#1-system-overview)
2. [High-Level Architecture](#2-high-level-architecture)
3. [Component Breakdown](#3-component-breakdown)
4. [Pipeline Execution Flow](#4-pipeline-execution-flow)
5. [Step Lifecycle (with Hooks)](#5-step-lifecycle-with-hooks)
6. [Data Models](#6-data-models)
7. [Directory Structure](#7-directory-structure)
8. [Use Case Registry](#8-use-case-registry)
9. [AWS Integration](#9-aws-integration)
10. [Known Issues & Gaps](#10-known-issues--gaps)

---

## 1. System Overview

CliniExpert Orchestrator is a Python-based pipeline engine that provisions and configures AWS infrastructure for clinical trial studies. Each pipeline execution:

- Provisions isolated AWS infrastructure (VPC, EC2) via Terraform
- Configures the EC2 instance (nginx, application) via Ansible
- Archives outputs and manifests to S3
- Tracks all step state and outputs in SQLite
- Enforces one-active-execution-per-study-environment via distributed locking

The system is designed to be **idempotent** — a re-run with the same `exec_id` replays from the last completed step using cached DAO outputs.

---

## 2. High-Level Architecture

```mermaid
graph TB
    subgraph Client
        API["FastAPI /plan\n(app.py + src/api.py)"]
        Test["real_world_pipeline_test.py"]
    end

    subgraph Orchestrator["Pipeline Orchestrator"]
        Builder["Pipeline (builder.py)\n- Lock acquisition\n- Step chain resolution\n- Hash chain integrity"]
        EM["ExecutionManager\n(execution_manager.py)\n- Directory scaffolding\n- StudyInfo registry"]
        StepRunner["run_step_with_hooks()\n(steps.py)\n- Pre-hook → Step → Post-hook"]
    end

    subgraph Steps["Pipeline Steps"]
        TF["run_terraform()\n- init / plan / apply\n- terraform output -json"]
        ANS["run_ansible()\n- inventory.ini generation\n- nginx-playbook.yml"]
        ARC["run_archive()\n- Artifact collection\n- Manifest upload"]
        DE["run_data_extraction()"]
    end

    subgraph Hooks["Hook Registry"]
        TF_PRE["terraform_pre_step\n- S3 backend bucket\n- backend.hcl\n- tfvars.json"]
        TF_POST["terraform_post_step\n- Output validation\n- terraform_summary.json"]
        ANS_PRE["ansible_pre_step\n- inventory.ini\n- Template copy"]
        ANS_POST["ansible_post_step\n- HTTP verification\n- deployment_summary.json"]
    end

    subgraph Persistence["Persistence Layer"]
        DAO["DaoInterface (interfaces.py)\n- try_acquire_lock\n- mark_step / get_step_outputs\n- release_lock"]
        SQLite["SqliteDao (sqlite_dao.py)\n- locks table\n- steps table"]
    end

    subgraph AWS["AWS Infrastructure"]
        S3["S3\n- Terraform state\n- Artifacts\n- Manifests"]
        EC2["EC2 (t3.micro)\n- Ubuntu\n- nginx"]
        VPC["VPC + Subnet\n+ IGW + SG\n+ Route Table"]
    end

    subgraph Templates["Templates"]
        TFT["templates/terraform/main.tf"]
        ANST["templates/ansible/nginx-playbook.yml"]
    end

    Test --> Builder
    API --> Builder
    Builder --> EM
    Builder --> StepRunner
    Builder --> DAO
    DAO --> SQLite
    StepRunner --> TF_PRE --> TF --> TF_POST
    StepRunner --> ANS_PRE --> ANS --> ANS_POST
    StepRunner --> ARC
    StepRunner --> DE
    TF_PRE --> S3
    TF_PRE --> TFT
    TF --> EC2
    TF --> VPC
    ANS_PRE --> ANST
    ANS --> EC2
    ARC --> S3
```

---

## 3. Component Breakdown

### `pipeline/builder.py` — Pipeline

The top-level orchestrator. Holds execution metadata and drives the step loop.

| Responsibility | Detail |
|---|---|
| Lock management | Calls `dao.try_acquire_lock()` before any step, releases in `finally` |
| Step chain resolution | Looks up `UC_REGISTRY[uc_id]` to get ordered list of step names |
| Sequential execution | Iterates steps, passing `all_step_outputs` to each subsequent step |
| Hash chain integrity | Each step's output is SHA-256 hashed with the previous hash, forming a tamper-evident chain |
| Idempotency | If a step has `COMPLETED` in DAO, its cached output is used and the step is skipped |
| Retry logic | `tenacity` decorator — 3 attempts, exponential backoff (2–30s), on `RuntimeError` or `CalledProcessError` |

### `pipeline/execution_manager.py` — ExecutionManager + StudyInfo

Creates the filesystem scaffold for every execution and holds the study configuration registry.

**Directory layout created per execution:**
```
executions/
  {study_name}/
    {environment}/
      {exec_id}/
        terraform/     ← Terraform working dir (main.tf, state, logs)
        ansible/       ← Ansible working dir (inventory.ini, playbooks)
        outputs/       ← JSON outputs + summaries
```

**`get_study_info(study_name)`** — returns a `StudyInfo` with AWS region, instance type, key pair, CIDR, and tags. Currently a hardcoded registry; falls back to a default `ap-south-1 / t3.micro / cliniexpert-test-key` config for unknown study names.

### `pipeline/steps.py` — Steps + Hook Registry

Contains all step implementations and the hook registration system.

| Symbol | Purpose |
|---|---|
| `PRE_STEP_HOOKS` | Dict mapping `StepType` → pre-hook function |
| `POST_STEP_HOOKS` | Dict mapping `StepType` → post-hook function |
| `@register_pre_step_hook(StepType.X)` | Decorator that registers a function into `PRE_STEP_HOOKS` |
| `STEP_RUNNERS` | Dict mapping step name string → step function |
| `UC_REGISTRY` | Dict mapping use case ID → ordered list of step names |
| `run_step_with_hooks()` | Orchestrates pre-hook → step → post-hook for a single step |
| `stream_subprocess_output()` | Captures stdout/stderr of subprocesses in real-time using threads |

**Key Windows fix:** `tf_dir_absolute` and `output_dir_absolute` are calculated via `os.path.abspath()` **before** `os.chdir()`. This prevents path doubling on Windows where a relative path resolved after `chdir` would produce `C:\...\terraform\C:\...\terraform`.

### `dao/` — Data Access Layer

```
DaoInterface (ABC)
    └── SqliteDao
```

Two SQLite tables:

| Table | Columns | Purpose |
|---|---|---|
| `locks` | `study_name, environment, exec_id, taxonomy` | One row = one active execution for a study+env |
| `steps` | `exec_id, step, status, outputs, hash_chain, updated_at` | Step state machine + cached outputs |

Step status transitions: `PENDING → RUNNING → COMPLETED / FAILED`

### `pipeline/s3_manager.py` — S3Manager

Handles all S3 I/O: bucket creation, artifact upload, manifest upload. Falls back to local file write when no AWS credentials are available.

### `src/api.py` — FastAPI Entrypoint

Minimal REST API stub with a single `POST /plan` endpoint. Not yet wired to the pipeline engine.

---

## 4. Pipeline Execution Flow

```mermaid
sequenceDiagram
    participant Client
    participant Pipeline as Pipeline.run()
    participant DAO as SqliteDao
    participant EM as ExecutionManager
    participant Hooks as run_step_with_hooks()
    participant TF as run_terraform()
    participant ANS as run_ansible()
    participant ARC as run_archive()
    participant AWS

    Client->>Pipeline: build_pipeline(..., uc_id="uc_web_deployment")
    Pipeline->>EM: create_execution_env(exec_id, study, env)
    EM-->>Pipeline: ExecutionEnvironment (dirs created)

    Pipeline->>DAO: try_acquire_lock(study, env, exec_id)
    DAO-->>Pipeline: True (lock acquired)

    Note over Pipeline: chain = ["terraform", "ansible", "archive"]

    loop For each step in chain
        Pipeline->>DAO: get_step_status(exec_id, step)
        alt Step already COMPLETED (idempotent replay)
            DAO-->>Pipeline: cached outputs
        else Fresh execution
            Pipeline->>Hooks: run_step_with_hooks(step, ...)
            Hooks->>Hooks: PRE_STEP_HOOKS[step](context)
            Hooks->>TF: run_terraform(exec_id, inputs) [or ANS / ARC]
            TF->>AWS: terraform init / plan / apply
            AWS-->>TF: vpc_id, instance_id, public_ip, ...
            TF-->>Hooks: terraform_outputs
            Hooks->>Hooks: POST_STEP_HOOKS[step](context)
            Hooks-->>Pipeline: step_outputs
            Pipeline->>DAO: mark_step(COMPLETED, outputs, hash)
        end
        Pipeline->>Pipeline: all_step_outputs[step] = outputs
    end

    Pipeline->>DAO: release_lock(study, env)
    Pipeline-->>Client: {status, exec_id, step_outputs, root_hash}
```

---

## 5. Step Lifecycle (with Hooks)

```mermaid
flowchart TD
    START([Pipeline calls run_step_with_hooks]) --> PRE_CHECK{PRE_STEP_HOOK\nregistered?}
    PRE_CHECK -- Yes --> PRE[Run pre-step hook\nPreStepContext: exec_env,\nstudy_info, previous_outputs]
    PRE_CHECK -- No --> INPUTS
    PRE --> INPUTS[Merge inputs:\nuser_input + exec_env +\npre_step_results + previous_outputs]
    INPUTS --> STEP[Run STEP_RUNNERS\[step_name\]\nexec_id, merged_inputs]
    STEP --> SUCCESS{Success?}
    SUCCESS -- Yes --> POST_CHECK{POST_STEP_HOOK\nregistered?}
    SUCCESS -- No --> POST_FAIL[Post-hook with\nsuccess=False]
    POST_FAIL --> RAISE[Re-raise exception]
    POST_CHECK -- Yes --> POST[Run post-step hook\nPostStepContext: step_outputs,\nexec_env, success=True]
    POST_CHECK -- No --> RETURN
    POST --> RETURN([Return step_outputs])
```

### terraform step detail

```mermaid
flowchart LR
    PRE_TF[terraform_pre_step] --> |Creates| B1[backend.hcl\nS3 bucket + key]
    PRE_TF --> |Creates| T1[terraform.tfvars.json\nregion, vpc_cidr, instance_type,\nkey_pair_name, study_name]
    PRE_TF --> |Copies| T2[templates/terraform/main.tf\n→ executions/.../terraform/]

    T2 --> RUN[run_terraform]
    B1 --> RUN
    T1 --> RUN

    RUN --> INIT[terraform init\n-backend-config=backend.hcl]
    INIT --> PLAN[terraform plan\n-out=tfplan]
    PLAN --> APPLY[terraform apply tfplan]
    APPLY --> OUT[terraform output -json]
    OUT --> VALIDATE[TerraformOutputs Pydantic validation]
    VALIDATE --> SAVE[outputs/terraform_outputs.json]
    SAVE --> POST_TF[terraform_post_step]
    POST_TF --> SUMMARY[outputs/terraform_summary.json]
```

### ansible step detail

```mermaid
flowchart LR
    PRE_ANS[ansible_pre_step] --> |Reads| PO[previous_outputs\nterraform.terraform_outputs]
    PRE_ANS --> |Creates| INV[ansible/inventory.ini\npublic_ip + ssh key]
    PRE_ANS --> |Copies| PB[templates/ansible/nginx-playbook.yml\n→ executions/.../ansible/]

    INV --> RUN_ANS[run_ansible]
    PB --> RUN_ANS

    RUN_ANS --> SSH_WAIT[ansible wait_for_connection\ntimeout=300s]
    SSH_WAIT --> PLAY[ansible-playbook\nnginx-playbook.yml -i inventory.ini]
    PLAY --> ANS_OUT[AnsibleOutputs Pydantic validation]
    ANS_OUT --> ANS_SAVE[outputs/ansible_outputs.json]
    ANS_SAVE --> POST_ANS[ansible_post_step]
    POST_ANS --> HTTP_CHECK[HTTP GET http://public_ip]
    POST_ANS --> DEP_SUM[outputs/deployment_summary.json]
```

---

## 6. Data Models

```mermaid
classDiagram
    class StudyInfo {
        +str study_id
        +str study_name
        +str region
        +str vpc_cidr
        +str instance_type
        +Optional~str~ key_pair_name
        +str ssh_private_key_path
        +Dict tags
    }

    class ExecutionEnvironment {
        +UUID exec_id
        +str study_name
        +str environment
        +str base_dir
        +str tf_dir
        +str ansible_dir
        +str output_dir
        +str s3_bucket
    }

    class TerraformOutputs {
        +str vpc_id
        +str subnet_id
        +str instance_id
        +str public_ip
        +str private_ip
        +str security_group_id
    }

    class AnsibleOutputs {
        +str playbook_status
        +int tasks_completed
        +int tasks_failed
        +Dict deployment_info
    }

    class ExecutionManifest {
        +UUID exec_id
        +str study_name
        +str environment
        +datetime timestamp
        +Optional~TerraformOutputs~ terraform_outputs
        +Optional~AnsibleOutputs~ ansible_outputs
        +Dict artifacts
        +str status
    }

    class PreStepContext {
        +StepType step_type
        +ExecutionEnvironment exec_env
        +Optional~StudyInfo~ study_info
        +Dict previous_outputs
    }

    class PostStepContext {
        +StepType step_type
        +Dict step_outputs
        +ExecutionEnvironment exec_env
        +bool success
        +Optional~str~ error_message
    }

    class Pipeline {
        +UUID exec_id
        +str study_name
        +str environment
        +str taxonomy
        +str uc_id
        +Dict user_input
        +DaoInterface dao
        +bool use_hooks
        +run() Dict
    }

    ExecutionManifest --> TerraformOutputs
    ExecutionManifest --> AnsibleOutputs
    PreStepContext --> ExecutionEnvironment
    PreStepContext --> StudyInfo
    PostStepContext --> ExecutionEnvironment
    Pipeline --> ExecutionEnvironment
```

---

## 7. Directory Structure

```
orchestrator/
├── app.py                          # Uvicorn entrypoint
├── src/
│   └── api.py                      # FastAPI app + /plan endpoint
├── pipeline/
│   ├── models.py                   # Pydantic models (StepType, ExecutionEnvironment, etc.)
│   ├── builder.py                  # Pipeline class — orchestrates step loop
│   ├── execution_manager.py        # ExecutionManager + get_study_info()
│   ├── steps.py                    # All step implementations + hook registry + UC_REGISTRY
│   └── s3_manager.py               # S3Manager for artifact/manifest storage
├── dao/
│   ├── interfaces.py               # DaoInterface (ABC)
│   ├── models.py                   # StepRecord, StepResult, StepOutputs
│   └── sqlite_dao.py               # SqliteDao — SQLite-backed implementation
├── templates/
│   ├── terraform/
│   │   └── main.tf                 # VPC + EC2 + SG + IGW + Subnet + Route Table
│   └── ansible/
│       └── nginx-playbook.yml      # nginx install + site config
├── utils/
│   └── logger.py                   # Structured JSON logger
├── executions/                     # Runtime — one dir per execution
│   └── {study_name}/
│       └── {environment}/
│           └── {exec_id}/
│               ├── terraform/
│               ├── ansible/
│               └── outputs/
├── logs/
│   └── pipeline_steps/             # Per-step execution logs
├── real_world_pipeline_test.py     # End-to-end test runner
└── pyproject.toml
```

---

## 8. Use Case Registry

Defined at the bottom of `pipeline/steps.py`:

| `uc_id` | Step Chain |
|---|---|
| `uc_web_deployment` | `terraform → ansible → archive` |
| `uc_data_pipeline` | `data_extraction → data_validation → archive` |
| `uc_data_simple` | `data_extraction → archive` |
| `uc_test_terraform` | `terraform` |
| `uc_full_pipeline` | `terraform → ansible → data_extraction → archive` |

---

## 9. AWS Integration

```mermaid
graph LR
    subgraph Per-Execution AWS Resources
        VPC["aws_vpc.main\n10.0.0.0/16"]
        IGW["aws_internet_gateway.main"]
        SUBNET["aws_subnet.public\n10.0.1.0/24\nmap_public_ip=true"]
        RT["aws_route_table.public\n0.0.0.0/0 → IGW"]
        RTA["aws_route_table_association"]
        SG["aws_security_group.web\ninbound: 22, 80, 443\noutbound: all"]
        EC2["aws_instance.web\nt3.micro / Ubuntu\ncliniexpert-test-key"]
    end

    subgraph Shared AWS Resources
        S3_STATE["S3 Bucket\nclini-expert-test-{ts}-terraform-state\nTerraform state per execution"]
        S3_ART["S3 Bucket\nclini-expert-artifacts\nArtifacts + manifests"]
        KP["EC2 Key Pair\ncliniexpert-test-key\n~/.ssh/id_ed25519"]
    end

    VPC --> IGW
    VPC --> SUBNET
    VPC --> RT
    RT --> RTA
    RTA --> SUBNET
    SG --> EC2
    SUBNET --> EC2
    KP --> EC2
```

**AWS profile used:** `personal` (account `148447442354`, region `ap-south-1`)

**Terraform state:** Currently stored **locally** at `executions/.../terraform/terraform.tfstate`. The `backend "s3" {}` block is absent from `main.tf`, so `-backend-config=backend.hcl` produces a warning and falls back to local state.

**Manual destroy command** (replace `{exec_dir}` with the execution path):
```powershell
$env:AWS_PROFILE="personal"
$terraform = "C:\Users\Fidal Castro\AppData\Local\Microsoft\WinGet\Packages\Hashicorp.Terraform_Microsoft.Winget.Source_8wekyb3d8bbwe\terraform.exe"
Push-Location "{exec_dir}\terraform"
& $terraform destroy -auto-approve
Pop-Location
```

---

## 10. Known Issues & Gaps

| # | Issue | Status | Location |
|---|---|---|---|
| 1 | S3 terraform backend not active | `backend "s3" {}` block missing from `main.tf` — state is local | `templates/terraform/main.tf` |
| 2 | `output_dir_absolute` not in scope inside `run_ansible()` | `output_dir_absolute` is calculated in `run_terraform()` only; ansible saves to a scoped local var | `pipeline/steps.py:run_ansible` |
| 3 | `get_study_info()` is a hardcoded registry | Unknown study names fall back to a default config — should be fetched from DAO or config service | `pipeline/execution_manager.py` |
| 4 | `src/api.py` not connected to pipeline | `/plan` endpoint returns a stub message, does not invoke `build_pipeline()` | `src/api.py` |
| 5 | Ansible step has no `output_dir_absolute` | Uses `Path(output_dir_absolute)` but the variable is not defined in `run_ansible()`'s scope | `pipeline/steps.py:~839` |
| 6 | Post-hook `requests` import not guarded | `import requests` in `ansible_post_step` will fail if `requests` is not installed | `pipeline/steps.py:ansible_post_step` |
| 7 | No S3 backend `terraform destroy` cleanup | The per-execution S3 state bucket (`clini-expert-test-{ts}-terraform-state`) is never deleted | `pipeline/steps.py:run_archive` |
| 8 | Terraform hardcoded path | `find_terraform_path()` has the WinGet path hardcoded for a specific user | `pipeline/steps.py:find_terraform_path` |
