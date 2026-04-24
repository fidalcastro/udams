# CliniExpert Orchestrator

Python-based pipeline engine for provisioning and configuring AWS infrastructure for clinical trial studies.

## Documentation

| Document | Description |
|---|---|
| [README.md](README.md) | This file — quick start, known issues |
| [SYSTEM_DESIGN.md](SYSTEM_DESIGN.md) | Full architecture, flow diagrams, component breakdown, data models |
| [ENHANCED_PIPELINE_README.md](ENHANCED_PIPELINE_README.md) | Feature overview, usage examples, directory structure, step types |
| [CODE_REVIEW.md](CODE_REVIEW.md) | Code review guide — concern separation, system design issues, logging, spot-instance readiness |
| [FUTURE.md](FUTURE.md) | Phase-0 → Phase-3 roadmap, 21 CFR Part 11 compliance plan, queue/worker architecture |

## Quick Start

```powershell
# Activate virtual environment
.\venv\Scripts\Activate.ps1

# Run the full pipeline test (terraform + ansible + archive)
$env:AWS_PROFILE="personal"; python real_world_pipeline_test.py
```

## Manual Terraform Destroy

After validating an environment, destroy its resources using the execution's local state:

```powershell
$env:AWS_PROFILE="personal"
$terraform = "C:\Users\Fidal Castro\AppData\Local\Microsoft\WinGet\Packages\Hashicorp.Terraform_Microsoft.Winget.Source_8wekyb3d8bbwe\terraform.exe"
$tfDir = "executions\{study_name}\{environment}\{exec_id}\terraform"
Push-Location $tfDir; & $terraform destroy -auto-approve; Pop-Location
```

## Known Issues

| # | Issue | Location |
|---|---|---|
| 1 | **S3 terraform backend not active** — `backend "s3" {}` block is missing from `main.tf`, so `-backend-config=backend.hcl` issues a warning and state falls back to local `.tfstate` | `templates/terraform/main.tf` |
| 2 | **Terraform path hardcoded** — `find_terraform_path()` has the WinGet install path for a specific user; other machines will fall back to mock mode | `pipeline/steps.py` |
| 3 | **`get_study_info()` is a hardcoded registry** — unknown study names silently fall back to a default `ap-south-1 / t3.micro / cliniexpert-test-key` config instead of fetching from a config service or DAO | `pipeline/execution_manager.py` |
| 4 | **`/plan` API endpoint is a stub** — `src/api.py` returns a placeholder message and does not invoke `build_pipeline()` | `src/api.py` |
| 5 | **Per-execution S3 state bucket not cleaned up** — each run creates a `clini-expert-test-{ts}-terraform-state` bucket that is never deleted after destroy | `pipeline/steps.py` (archive step) |
| 6 | **Ansible not installed on Windows** — `ansible-playbook` is unavailable on the dev machine so the ansible step runs in mock simulation mode | Runtime |
