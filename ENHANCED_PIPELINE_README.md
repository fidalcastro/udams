# Enhanced CliniExpert Pipeline System

## 🚀 Overview

The enhanced CliniExpert pipeline system provides comprehensive orchestration for terraform/ansible infrastructure deployment with advanced features including pre/post step hooks, execution environment management, and full Pydantic type safety.

## ✨ New Features

### 🔧 **Pre/Post Step Hooks**
- **Pre-hooks**: Setup S3 backends, retrieve study info, prepare environments
- **Post-hooks**: Validate outputs, verify deployments, cleanup resources
- **Automatic registration**: Use decorators to register custom hooks

### 📁 **Execution Environment Management**  
- **Safe directory structures**: `executions/{study_name}/{environment}/{exec_id}/`
- **Organized workspaces**: Separate terraform/, ansible/, outputs/ directories
- **Automatic cleanup**: Optional cleanup with output archival

### 🏗️ **Terraform Integration**
- **Full infrastructure provisioning**: VPC, EC2, security groups, subnets
- **S3 backend management**: Automatic state file and DynamoDB locking
- **Validated outputs**: Pydantic models ensure type safety
- **Template system**: Reusable terraform configurations

### ⚙️ **Ansible Integration** 
- **Automated deployment**: Nginx deployment with dynamic inventory
- **Terraform integration**: Uses terraform outputs for inventory
- **Template system**: Jinja2 templates for playbooks and configurations
- **Deployment verification**: Post-deployment health checks

### 📦 **S3 Artifact Storage**
- **Manifest storage**: JSON manifests with execution metadata
- **Artifact upload**: Terraform/Ansible outputs and logs
- **Fallback support**: Local storage when S3 unavailable
- **Organized structure**: Study/environment/execution hierarchy

### 🛡️ **Enhanced Type Safety**
- **Comprehensive Pydantic models**: All data structures validated
- **Study configuration**: Typed study info with validation  
- **Execution contexts**: Type-safe pre/post step contexts
- **Output validation**: All step outputs validated against schemas

## 📋 Usage Examples

### Basic Infrastructure Deployment

```python
from uuid import uuid4
from dao import SqliteDao
from pipeline import build_pipeline

# Create enhanced pipeline
pipeline = build_pipeline(
    exec_id=uuid4(),
    study_name="clinical_trial_alpha", 
    environment="production",
    taxonomy="infrastructure_deployment",
    uc_id="uc_web_deployment",  # terraform -> ansible -> archive
    user_input={"deployment_type": "clinical_infrastructure"},
    s3_bucket="my-artifacts-bucket",
    use_hooks=True  # Enable pre/post hooks
)

# Execute with full environment management
result = pipeline.run()
print(f"Status: {result['status']}")
print(f"Infrastructure: {result['step_outputs']['terraform']['terraform_outputs']}")
```

### Custom Pre/Post Hooks

```python
from pipeline import register_pre_step_hook, register_post_step_hook, StepType

@register_pre_step_hook(StepType.TERRAFORM)
def my_terraform_pre_hook(context):
    # Custom setup logic
    return {"custom_setup": "completed"}

@register_post_step_hook(StepType.ANSIBLE)
def my_ansible_post_hook(context):
    # Custom validation logic
    return {"validation": "passed"}
```

## 🗂️ Directory Structure

```
executions/
├── {study_name}/
│   ├── {environment}/
│   │   ├── {exec_id}/
│   │   │   ├── terraform/          # Terraform working directory
│   │   │   │   ├── main.tf
│   │   │   │   ├── backend.hcl
│   │   │   │   └── terraform.tfvars.json
│   │   │   ├── ansible/            # Ansible working directory  
│   │   │   │   ├── inventory.ini
│   │   │   │   ├── nginx-playbook.yml
│   │   │   │   └── templates/
│   │   │   └── outputs/            # Step outputs and artifacts
│   │   │       ├── terraform_outputs.json
│   │   │       ├── ansible_outputs.json
│   │   │       └── manifest.json
└── archived/                       # Permanent output storage
    ├── {study_name}/
    │   └── {exec_id}/
```

## 🔄 Use Cases

### Infrastructure Use Cases
- `uc_infra_basic`: Terraform + Archive
- `uc_infra_full`: Terraform + Ansible + Archive  
- `uc_web_deployment`: Full web server deployment

### Data Use Cases  
- `uc_data_simple`: Data extraction + Archive
- `uc_data_validated`: Data extraction + Validation + Archive

### Combined Use Cases
- `uc_full_stack`: Complete infrastructure + data pipeline
- `uc_clinical_full_pipeline`: Clinical trial complete setup

## 🛠️ Step Types

### Infrastructure Steps
- **terraform**: Provision AWS infrastructure (VPC, EC2, etc.)
- **ansible**: Deploy applications (Nginx, monitoring, etc.)

### Data Steps  
- **data_extraction**: Extract data from various sources
- **data_validation**: Validate extracted data quality

### Utility Steps
- **archive**: Create manifests and store to S3

## 🔐 Security & Locking

- **Composite locking**: study_name + environment + exec_id + taxonomy
- **Distributed execution**: Prevents concurrent runs for same study/environment  
- **Resource isolation**: Separate execution environments
- **Credential management**: AWS credentials for S3/terraform

## 📊 Monitoring & Logging

- **Comprehensive logging**: JSON structured logging throughout
- **Execution tracking**: DAO persistence with hash chains
- **Step monitoring**: Individual step status tracking
- **Error handling**: Graceful failure with cleanup

## 🧪 Testing

Run the enhanced pipeline example:

```bash
python enhanced_pipeline_example.py
```

This demonstrates:
- ✅ Pre/Post step hooks
- ✅ Directory structure management  
- ✅ Terraform infrastructure provisioning
- ✅ Ansible application deployment
- ✅ Pydantic validation throughout
- ✅ S3 manifest storage
- ✅ Concurrent execution handling

## 🔧 Configuration

### Study Configuration
Studies are configured via `get_study_info()` with Pydantic models:

```python
StudyInfo(
    study_id="ct_alpha_001",
    study_name="clinical_trial_alpha", 
    region="us-east-1",
    vpc_cidr="10.1.0.0/16",
    instance_type="t3.small",
    key_pair_name="clinical-keypair",
    tags={"Project": "CliniExpert"}
)
```

### S3 Configuration
- **Bucket naming**: `{s3_bucket}-terraform-state` for terraform state
- **Manifest path**: `manifests/{study}/{environment}/{exec_id}/manifest.json`
- **Artifact path**: `artifacts/{study}/{environment}/{exec_id}/{filename}`

## 🚦 Next Steps

1. **AWS credentials**: Configure AWS CLI or environment variables
2. **SSH keys**: Setup key pairs for EC2 access
3. **Custom hooks**: Implement domain-specific pre/post hooks
4. **Templates**: Customize terraform/ansible templates for your use cases
5. **Monitoring**: Integrate with your monitoring systems
6. **CI/CD**: Integrate pipeline execution in your deployment workflows

## 🆘 Troubleshooting

- **Lock conflicts**: Check concurrent executions with same study/environment
- **S3 permissions**: Ensure proper AWS credentials and bucket permissions  
- **SSH connectivity**: Verify key pair names and security group rules
- **Template errors**: Check terraform/ansible template syntax
- **Directory permissions**: Ensure write access to execution directories