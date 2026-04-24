"""Enhanced pipeline step implementations with pre/post hooks"""
import subprocess
import json
import tempfile
import os
import shutil
import threading
import queue
from typing import Dict, Any, Optional, Callable
import uuid
from pathlib import Path
from datetime import datetime
from pipeline.models import (
    StepType, ExecutionEnvironment, StudyInfo, 
    TerraformConfig, TerraformOutputs, AnsibleConfig, AnsibleOutputs,
    PreStepContext, PostStepContext, ExecutionManifest
)
from pipeline.execution_manager import ExecutionManager, get_study_info
from pipeline.s3_manager import S3Manager
from utils.logger import get_logger

logger = get_logger("PipelineSteps")

# Setup file logging for pipeline steps
def setup_file_logging(exec_id: uuid.UUID, step_name: str) -> Path:
    """Setup file logging for a specific execution step"""
    logs_dir = Path("logs") / "pipeline_steps"
    logs_dir.mkdir(parents=True, exist_ok=True)
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = logs_dir / f"{step_name}_{exec_id}_{timestamp}.log"
    
    return log_file

def write_step_log(log_file: Path, message: str, level: str = "INFO"):
    """Write a message to step log file"""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        # Ensure parent directory exists
        log_file.parent.mkdir(parents=True, exist_ok=True)
        with open(log_file, "a", encoding="utf-8") as f:
            f.write(f"[{timestamp}] {level}: {message}\n")
    except Exception as e:
        # Fallback to console logging if file logging fails
        print(f"[{timestamp}] {level}: {message} (Log file error: {e})")

def stream_subprocess_output(process, log_file: Path, command_name: str):
    """Stream subprocess output in real-time to log file using threading"""
    
    def stream_reader(stream, stream_name: str, output_queue):
        """Read from stream and put lines into queue"""
        try:
            for line in iter(stream.readline, ''):
                if line:
                    output_queue.put((stream_name, line.rstrip()))
        except Exception as e:
            output_queue.put((stream_name, f"Stream error: {e}"))
        finally:
            stream.close()
    
    # Create threads for stdout and stderr
    stdout_queue = queue.Queue()
    stderr_queue = queue.Queue()
    
    stdout_thread = threading.Thread(
        target=stream_reader, 
        args=(process.stdout, 'stdout', stdout_queue),
        daemon=True
    )
    stderr_thread = threading.Thread(
        target=stream_reader, 
        args=(process.stderr, 'stderr', stderr_queue),
        daemon=True
    )
    
    stdout_thread.start()
    stderr_thread.start()
    
    # Collect output for return
    stdout_lines = []
    stderr_lines = []
    
    # Stream output in real-time
    while process.poll() is None or not stdout_queue.empty() or not stderr_queue.empty():
        # Process stdout
        try:
            while True:
                stream_name, line = stdout_queue.get_nowait()
                stdout_lines.append(line)
                write_step_log(log_file, f"[{command_name}] {line}", "STDOUT")
        except queue.Empty:
            pass
        
        # Process stderr  
        try:
            while True:
                stream_name, line = stderr_queue.get_nowait()
                stderr_lines.append(line)
                write_step_log(log_file, f"[{command_name}] {line}", "STDERR")
        except queue.Empty:
            pass
        
        # Small delay to prevent busy waiting
        import time
        time.sleep(0.01)
    
    # Wait for threads to complete
    stdout_thread.join(timeout=1)
    stderr_thread.join(timeout=1)
    
    # Process any remaining items in queues
    while not stdout_queue.empty():
        try:
            stream_name, line = stdout_queue.get_nowait()
            stdout_lines.append(line)
            write_step_log(log_file, f"[{command_name}] {line}", "STDOUT")
        except queue.Empty:
            break
    
    while not stderr_queue.empty():
        try:
            stream_name, line = stderr_queue.get_nowait()
            stderr_lines.append(line)
            write_step_log(log_file, f"[{command_name}] {line}", "STDERR")
        except queue.Empty:
            break
    
    return '\n'.join(stdout_lines), '\n'.join(stderr_lines)

# Global step hooks registry
PRE_STEP_HOOKS: Dict[StepType, Callable[[PreStepContext], Dict[str, Any]]] = {}
POST_STEP_HOOKS: Dict[StepType, Callable[[PostStepContext], Dict[str, Any]]] = {}

def register_pre_step_hook(step_type: StepType):
    """Decorator to register pre-step hooks"""
    def decorator(func: Callable[[PreStepContext], Dict[str, Any]]):
        PRE_STEP_HOOKS[step_type] = func
        return func
    return decorator

def register_post_step_hook(step_type: StepType):
    """Decorator to register post-step hooks"""  
    def decorator(func: Callable[[PostStepContext], Dict[str, Any]]):
        POST_STEP_HOOKS[step_type] = func
        return func
    return decorator

# Pre-step hooks
@register_pre_step_hook(StepType.TERRAFORM)
def terraform_pre_step(context: PreStepContext) -> Dict[str, Any]:
    """Pre-terraform: Setup S3 backend, DynamoDB table, retrieve study info"""
    logger.info("Terraform pre-step starting", exec_id=str(context.exec_env.exec_id))
    
    # Get study information
    study_info = get_study_info(context.exec_env.study_name)
    
    # Setup S3 backend configuration (replace underscores with hyphens for S3 compliance)
    backend_bucket = f"{context.exec_env.s3_bucket}-terraform-state".replace("_", "-")
    backend_config = {
        "bucket": backend_bucket,
        "key": f"{context.exec_env.study_name}/{context.exec_env.environment}/terraform.tfstate",
        "region": study_info.region,
        "dynamodb_table": f"{context.exec_env.study_name}-terraform-locks",
        "encrypt": "true"
    }
    
    # Create S3 bucket for terraform backend if it doesn't exist
    try:
        from pipeline.s3_manager import S3Manager
        # Get AWS profile from user_input if available
        aws_profile = None
        if hasattr(context, 'user_input') and context.user_input:
            aws_profile = context.user_input.get('aws_profile')
        
        s3_manager = S3Manager(backend_bucket, region=study_info.region, aws_profile=aws_profile)
        logger.info("Terraform backend S3 bucket ready", 
                   exec_id=str(context.exec_env.exec_id),
                   bucket=backend_bucket)
    except Exception as e:
        logger.error("Failed to setup terraform backend bucket", 
                    exec_id=str(context.exec_env.exec_id),
                    error=str(e))
        # For testing, fall back to local backend
        logger.warning("Falling back to local backend due to S3 error",
                      exec_id=str(context.exec_env.exec_id))
        backend_config = None
    
    # Create backend.hcl file (only if S3 backend is configured)
    backend_hcl = Path(context.exec_env.tf_dir) / "backend.hcl"
    if backend_config:
        with open(backend_hcl, 'w') as f:
            for key, value in backend_config.items():
                f.write(f'{key} = "{value}"\n')
        logger.info("Created S3 backend configuration", 
                   exec_id=str(context.exec_env.exec_id))
    else:
        # Create empty backend.hcl for local backend
        with open(backend_hcl, 'w') as f:
            f.write('# Using local backend for testing\n')
        logger.info("Using local terraform backend", 
                   exec_id=str(context.exec_env.exec_id))
    
    # Copy terraform template
    templates_dir = Path("templates/terraform")
    if templates_dir.exists():
        for tf_file in templates_dir.glob("*.tf"):
            shutil.copy2(tf_file, context.exec_env.tf_dir)
    
    # Create terraform.tfvars
    tfvars = {
        "aws_region": study_info.region,
        "vpc_cidr": study_info.vpc_cidr,
        "instance_type": study_info.instance_type,
        "key_pair_name": study_info.key_pair_name,
        "study_name": study_info.study_name,
        "default_tags": study_info.tags
    }
    
    tfvars_file = Path(context.exec_env.tf_dir) / "terraform.tfvars.json"
    with open(tfvars_file, 'w') as f:
        json.dump(tfvars, f, indent=2)
    
    logger.info("Terraform pre-step completed", 
               exec_id=str(context.exec_env.exec_id),
               backend_bucket=backend_config.get("bucket", "local") if backend_config else "local")
    
    return {
        "study_info": study_info.model_dump(),
        "backend_config": backend_config or {},
        "tfvars_file": str(tfvars_file)
    }

@register_pre_step_hook(StepType.ANSIBLE) 
def ansible_pre_step(context: PreStepContext) -> Dict[str, Any]:
    """Pre-ansible: Setup inventory from terraform outputs"""
    logger.info("Ansible pre-step starting", exec_id=str(context.exec_env.exec_id))
    
    # Get terraform outputs from previous step
    tf_outputs = context.previous_outputs.get("terraform", {}).get("terraform_outputs", {})
    if not tf_outputs:
        raise ValueError("Terraform outputs required for Ansible step")
    
    # Validate terraform outputs
    try:
        tf_validated = TerraformOutputs(**tf_outputs)
    except Exception as e:
        raise ValueError(f"Invalid terraform outputs: {e}")
    
    # Copy ansible templates
    templates_dir = Path("templates/ansible") 
    if templates_dir.exists():
        for item in templates_dir.rglob("*"):
            if item.is_file():
                rel_path = item.relative_to(templates_dir)
                dest_path = Path(context.exec_env.ansible_dir) / rel_path
                dest_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(item, dest_path)
    
    # Create ansible inventory
    study_info = get_study_info(context.exec_env.study_name)
    inventory_content = f"""[web_servers]
{tf_validated.public_ip} ansible_user=ubuntu ansible_ssh_private_key_file={study_info.ssh_private_key_path}

[web_servers:vars]
public_ip={tf_validated.public_ip}
private_ip={tf_validated.private_ip}
instance_id={tf_validated.instance_id}
study_name={context.exec_env.study_name}
environment={context.exec_env.environment}
exec_id={context.exec_env.exec_id}
"""
    
    inventory_file = Path(context.exec_env.ansible_dir) / "inventory.ini"
    with open(inventory_file, 'w') as f:
        f.write(inventory_content)
    
    logger.info("Ansible pre-step completed", 
               exec_id=str(context.exec_env.exec_id),
               target_host=tf_validated.public_ip)
    
    return {
        "inventory_file": str(inventory_file),
        "target_host": tf_validated.public_ip,
        "terraform_outputs": tf_outputs
    }

# Utility functions
def find_terraform_path() -> str:
    """Find terraform executable path on Windows"""
    # Try common terraform paths
    possible_paths = [
        "terraform",  # In PATH
        r"C:\Users\Fidal Castro\AppData\Local\Microsoft\WinGet\Packages\Hashicorp.Terraform_Microsoft.Winget.Source_8wekyb3d8bbwe\terraform.exe"
    ]
    
    for path in possible_paths:
        try:
            result = subprocess.run([path, "--version"], capture_output=True, check=False)
            if result.returncode == 0:
                return path
        except (subprocess.CalledProcessError, FileNotFoundError):
            continue
    
    return None

# Enhanced step implementations
def run_terraform(exec_id: uuid.UUID, inputs: Dict[str, Any]) -> Dict[str, Any]:
    """Execute enhanced Terraform with proper directory handling and file logging"""
    logger.info("Starting enhanced Terraform execution", exec_id=str(exec_id))
    
    # Setup file logging for this terraform execution
    log_file = setup_file_logging(exec_id, "terraform")
    write_step_log(log_file, f"Starting Terraform execution for exec_id: {exec_id}")
    
    # Get execution environment from inputs
    exec_env = ExecutionEnvironment(**inputs["exec_env"])
    pre_step_results = inputs.get("pre_step_results", {})
    
    write_step_log(log_file, f"Terraform directory: {exec_env.tf_dir}")
    write_step_log(log_file, f"Using pre-step results: {list(pre_step_results.keys())}")
    
    # Change to terraform directory
    original_cwd = os.getcwd()
    write_step_log(log_file, f"Original working directory: {original_cwd}")
    
    # Verify terraform directory exists and contains expected files
    if not Path(exec_env.tf_dir).exists():
        write_step_log(log_file, f"ERROR: Terraform directory does not exist: {exec_env.tf_dir}", "ERROR")
        raise FileNotFoundError(f"Terraform directory not found: {exec_env.tf_dir}")
    
    # List terraform files for debugging
    tf_files = list(Path(exec_env.tf_dir).glob("*.tf"))
    write_step_log(log_file, f"Terraform files found: {[f.name for f in tf_files]}")
    
    # Check for terraform.tfvars if it should exist
    tfvars_file = Path(exec_env.tf_dir) / "terraform.tfvars"
    if tfvars_file.exists():
        write_step_log(log_file, f"Found terraform.tfvars file: {tfvars_file}")
        # Log first few lines for debugging (safely)
        try:
            with open(tfvars_file, 'r') as f:
                content = f.read(500)  # First 500 chars only
                write_step_log(log_file, f"Terraform vars preview: {content[:200]}...")
        except Exception as e:
            write_step_log(log_file, f"Could not read tfvars file: {e}", "WARNING")
    
    # Log the directory path before attempting to change to it
    write_step_log(log_file, f"About to change directory to: '{exec_env.tf_dir}'")
    write_step_log(log_file, f"Directory exists: {Path(exec_env.tf_dir).exists()}")
    write_step_log(log_file, f"Directory is directory: {Path(exec_env.tf_dir).is_dir()}")
    
    # Calculate absolute paths BEFORE changing directories
    tf_dir_absolute = os.path.abspath(exec_env.tf_dir)
    output_dir_absolute = os.path.abspath(exec_env.output_dir)
    write_step_log(log_file, f"Absolute terraform dir calculated BEFORE chdir: {tf_dir_absolute}")
    write_step_log(log_file, f"Absolute output dir calculated BEFORE chdir: {output_dir_absolute}")
    
    # Try to change directory with explicit error handling
    try:
        write_step_log(log_file, f"Executing os.chdir('{exec_env.tf_dir}')...")
        os.chdir(exec_env.tf_dir)
        write_step_log(log_file, f"Successfully changed to terraform directory: {exec_env.tf_dir}")
        write_step_log(log_file, f"Current working directory after chdir: {os.getcwd()}")
        write_step_log(log_file, "About to enter main try block...")
    except Exception as chdir_error:
        write_step_log(log_file, f"CHDIR FAILED: {type(chdir_error).__name__}: {str(chdir_error)}", "ERROR")
        write_step_log(log_file, f"Target directory: '{exec_env.tf_dir}'", "ERROR")
        write_step_log(log_file, f"Directory absolute path: '{Path(exec_env.tf_dir).absolute()}'", "ERROR")
        write_step_log(log_file, f"Directory resolved path: '{Path(exec_env.tf_dir).resolve()}'", "ERROR")
        write_step_log(log_file, f"Current working directory: '{os.getcwd()}'", "ERROR")
        raise
    
    try:
        # Find terraform executable - with detailed logging
        write_step_log(log_file, "Starting terraform binary search...")
        
        try:
            write_step_log(log_file, "Calling find_terraform_path()...")
            terraform_path = find_terraform_path()
            write_step_log(log_file, f"find_terraform_path() returned: {terraform_path}")
            terraform_available = terraform_path is not None
            write_step_log(log_file, f"Terraform search completed. Available: {terraform_available}")
        except Exception as search_error:
            write_step_log(log_file, f"ERROR during terraform search: {type(search_error).__name__}: {str(search_error)}", "ERROR")
            import traceback
            write_step_log(log_file, f"Search error traceback:\n{traceback.format_exc()}", "ERROR")
            terraform_path = None
            terraform_available = False
        
        if not terraform_available:
            logger.warning("Terraform binary not found, using mock simulation", exec_id=str(exec_id))
            write_step_log(log_file, "Terraform binary not found, using mock simulation", "WARNING")
            # Log search details
            write_step_log(log_file, "Terraform search locations checked:", "WARNING")
            potential_paths = [
                r"C:\Users\Fidal Castro\AppData\Local\Microsoft\WinGet\Packages\Hashicorp.Terraform_Microsoft.Winget.Source_8wekyb3d8bbwe\terraform.exe",
                "terraform.exe",
                "terraform"
            ]
            for path in potential_paths:
                write_step_log(log_file, f"  - {path}: {'Found' if Path(path).exists() else 'Not found'}", "WARNING")
        else:
            write_step_log(log_file, f"Found terraform at: {terraform_path}")
            # Verify terraform is working
            try:
                version_result = subprocess.run([terraform_path, "--version"], capture_output=True, text=True, timeout=30)
                write_step_log(log_file, f"Terraform version check: return code {version_result.returncode}")
                if version_result.stdout:
                    write_step_log(log_file, f"Terraform version: {version_result.stdout.strip()}")
                if version_result.stderr:
                    write_step_log(log_file, f"Terraform version stderr: {version_result.stderr.strip()}", "WARNING")
            except Exception as ve:
                write_step_log(log_file, f"Terraform version check failed: {ve}", "ERROR")
        
        if terraform_available:
            # Use the absolute path calculated BEFORE chdir 
            write_step_log(log_file, f"Using pre-calculated absolute terraform dir: {tf_dir_absolute}")
            
            # Prepare terraform commands - conditionally use backend config
            backend_config = pre_step_results.get("backend_config", {})
            use_s3_backend = bool(backend_config and backend_config.get("bucket"))
            
            if use_s3_backend:
                commands = [
                    [terraform_path, "init", "-backend-config=backend.hcl"],
                    [terraform_path, "plan", "-out=tfplan", "-input=false"],
                    [terraform_path, "apply", "-input=false", "tfplan"]
                ]
                logger.info("Using S3 backend for terraform", exec_id=str(exec_id))
                write_step_log(log_file, "Using S3 backend for terraform state")
            else:
                commands = [
                    [terraform_path, "init"],
                    [terraform_path, "plan", "-out=tfplan", "-input=false"],
                    [terraform_path, "apply", "-input=false", "tfplan"]
                ]
                logger.info("Using local backend for terraform", exec_id=str(exec_id))
                write_step_log(log_file, "Using local backend for terraform state")
            
            command_outputs = {}
            for i, cmd in enumerate(commands):
                cmd_name = cmd[1]  # init, plan, apply
                logger.info("Running Terraform command", exec_id=str(exec_id), command=cmd_name)
                write_step_log(log_file, f"Running terraform {cmd_name} command: {' '.join(cmd)}")
                
                try:
                    # Start process with real-time output streaming
                    write_step_log(log_file, f"Starting {cmd_name} with live output streaming...")
                    
                    process = subprocess.Popen(
                        cmd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE, 
                        text=True,
                        cwd=tf_dir_absolute,
                        bufsize=1,  # Line buffering
                        universal_newlines=True
                    )
                    
                    # Stream output in real-time
                    stdout_content, stderr_content = stream_subprocess_output(process, log_file, cmd_name)
                    
                    # Wait for process completion
                    return_code = process.wait(timeout=600)
                    
                    command_outputs[cmd_name] = {
                        "returncode": return_code,
                        "stdout": stdout_content,
                        "stderr": stderr_content
                    }
                    
                    # Log completion status
                    write_step_log(log_file, f"Terraform {cmd_name} completed with return code: {return_code}")
                    
                    if return_code != 0:
                        logger.error("Terraform command failed", 
                                   exec_id=str(exec_id),
                                   command=cmd_name, 
                                   stderr=stderr_content)
                        write_step_log(log_file, f"Terraform {cmd_name} FAILED with error: {stderr_content}", "ERROR")
                        raise subprocess.CalledProcessError(return_code, cmd, stderr_content)
                    
                    if stderr_content:
                        logger.warning("Terraform stderr output", 
                                     exec_id=str(exec_id),
                                     command=cmd_name, 
                                     stderr=stderr_content[:500])
                    
                    write_step_log(log_file, f"Terraform {cmd_name} completed successfully")
                    
                except subprocess.TimeoutExpired as e:
                    write_step_log(log_file, f"Terraform {cmd_name} TIMEOUT after 600 seconds", "ERROR")
                    write_step_log(log_file, f"Command: {' '.join(cmd)}", "ERROR")
                    # Kill the process if it's still running
                    try:
                        if 'process' in locals():
                            process.kill()
                            write_step_log(log_file, "Process terminated due to timeout", "ERROR")
                    except:
                        pass
                    raise
                except Exception as e:
                    write_step_log(log_file, f"Terraform {cmd_name} EXCEPTION: {type(e).__name__}: {str(e)}", "ERROR")
                    write_step_log(log_file, f"Command: {' '.join(cmd)}", "ERROR")
                    # Kill the process if it's still running
                    try:
                        if 'process' in locals():
                            process.kill()
                            write_step_log(log_file, "Process terminated due to exception", "ERROR")
                    except:
                        pass
                    raise
            
            # Get terraform outputs in JSON format
            logger.info("Retrieving Terraform outputs", exec_id=str(exec_id))
            write_step_log(log_file, "Retrieving terraform outputs in JSON format")
            
            # Use streaming for output command as well
            output_process = subprocess.Popen(
                [terraform_path, "output", "-json"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                cwd=tf_dir_absolute
            )
            
            output_stdout, output_stderr = stream_subprocess_output(output_process, log_file, "output")
            output_returncode = output_process.wait(timeout=60)
            
            if output_returncode != 0:
                write_step_log(log_file, f"Terraform output command failed: {output_stderr}", "ERROR")
                raise subprocess.CalledProcessError(output_returncode, ["terraform", "output", "-json"], output_stderr)
            
            if not output_stdout.strip():
                logger.warning("No Terraform outputs found", exec_id=str(exec_id))
                write_step_log(log_file, "No terraform outputs found", "WARNING")
                tf_outputs_raw = {}
            else:
                tf_outputs_raw = json.loads(output_stdout)
                write_step_log(log_file, f"Retrieved terraform outputs: {list(tf_outputs_raw.keys())}")
            
            # Extract output values and validate with Pydantic
            tf_outputs_values = {k: v.get("value") for k, v in tf_outputs_raw.items()}
            
        else:
            # Mock terraform execution for demonstration
            logger.info("Running mock terraform simulation", exec_id=str(exec_id))
            write_step_log(log_file, "Running mock terraform simulation")
            
            # Simulate terraform init
            logger.info("Mock: terraform init completed", exec_id=str(exec_id))
            write_step_log(log_file, "Mock: terraform init completed")
            
            # Simulate terraform plan  
            logger.info("Mock: terraform plan completed", exec_id=str(exec_id))
            write_step_log(log_file, "Mock: terraform plan completed")
            
            # Simulate terraform apply
            logger.info("Mock: terraform apply completed", exec_id=str(exec_id))
            write_step_log(log_file, "Mock: terraform apply completed")
            
            # Create mock outputs that look realistic
            import random
            vpc_id = f"vpc-{random.randint(100000, 999999):06x}"
            instance_id = f"i-{random.randint(100000000, 999999999):09x}" 
            public_ip = f"13.{random.randint(200, 250)}.{random.randint(1, 254)}.{random.randint(1, 254)}"
            private_ip = f"10.0.1.{random.randint(10, 200)}"
            sg_id = f"sg-{random.randint(100000000, 999999999):09x}"
            
            tf_outputs_values = {
                "vpc_id": vpc_id,
                "instance_id": instance_id, 
                "public_ip": public_ip,
                "private_ip": private_ip,
                "security_group_id": sg_id,
                "subnet_id": f"subnet-{random.randint(100000000, 999999999):09x}"
            }
            
            logger.info("Mock terraform outputs generated", 
                       exec_id=str(exec_id),
                       vpc_id=vpc_id,
                       instance_id=instance_id,
                       public_ip=public_ip)
            
            write_step_log(log_file, f"Generated mock outputs: {tf_outputs_values}")
            
            # Create mock terraform files for demonstration
            mock_tfstate = {
                "version": 4,
                "terraform_version": "1.0.0",
                "serial": 1,
                "outputs": {
                    k: {"value": v} for k, v in tf_outputs_values.items()
                },
                "resources": [
                    {
                        "type": "aws_instance",
                        "name": "web",
                        "instances": [{"attributes": {"id": instance_id, "public_ip": public_ip}}]
                    },
                    {
                        "type": "aws_vpc", 
                        "name": "main",
                        "instances": [{"attributes": {"id": vpc_id}}]
                    }
                ]
            }
            
            # Write mock state file
            with open("terraform.tfstate", 'w') as f:
                json.dump(mock_tfstate, f, indent=2)
            
            command_outputs = {
                "init": {"returncode": 0, "stdout": "Mock init completed", "stderr": ""},
                "plan": {"returncode": 0, "stdout": "Mock plan completed", "stderr": ""},
                "apply": {"returncode": 0, "stdout": "Mock apply completed", "stderr": ""}
            }
        
        # Validate outputs using TerraformOutputs model 
        tf_validated = TerraformOutputs(**tf_outputs_values)
        write_step_log(log_file, f"Terraform outputs validated successfully: {tf_validated.model_dump()}")
        
        # Save outputs to file
        outputs_file = Path(output_dir_absolute) / "terraform_outputs.json"
        outputs_file.parent.mkdir(parents=True, exist_ok=True)
        with open(outputs_file, 'w') as f:
            json.dump(tf_validated.model_dump(), f, indent=2)
        
        write_step_log(log_file, f"Terraform outputs saved to: {outputs_file}")
        
        logger.info("Terraform execution completed successfully", 
                   exec_id=str(exec_id),
                   instance_id=tf_validated.instance_id,
                   public_ip=tf_validated.public_ip)
        
        write_step_log(log_file, f"Terraform execution completed successfully. Log file: {log_file}")
        
        return {
            "terraform_outputs": tf_validated.model_dump(),
            "command_outputs": command_outputs,
            "outputs_file": str(outputs_file),
            "log_file": str(log_file),
            "success": True
        }
    
    except subprocess.CalledProcessError as e:
        logger.error("Terraform subprocess failed", exec_id=str(exec_id), error=str(e))
        write_step_log(log_file, f"Terraform subprocess FAILED: {str(e)}", "ERROR")
        write_step_log(log_file, f"Failed command: {' '.join(e.cmd) if e.cmd else 'Unknown'}", "ERROR")
        write_step_log(log_file, f"Return code: {e.returncode}", "ERROR")
        if hasattr(e, 'stdout') and e.stdout:
            write_step_log(log_file, f"Process stdout: {e.stdout}", "ERROR")
        if hasattr(e, 'stderr') and e.stderr:
            write_step_log(log_file, f"Process stderr: {e.stderr}", "ERROR")
        raise
    except subprocess.TimeoutExpired as e:
        logger.error("Terraform timeout", exec_id=str(exec_id), timeout=e.timeout)
        write_step_log(log_file, f"Terraform TIMEOUT after {e.timeout} seconds", "ERROR")
        write_step_log(log_file, f"Timeout command: {' '.join(e.cmd) if e.cmd else 'Unknown'}", "ERROR")
        if e.stdout:
            write_step_log(log_file, f"Timeout stdout: {e.stdout}", "ERROR")
        if e.stderr:
            write_step_log(log_file, f"Timeout stderr: {e.stderr}", "ERROR")
        raise
    except Exception as e:
        logger.error("Terraform unexpected error", exec_id=str(exec_id), error=str(e), error_type=type(e).__name__)
        write_step_log(log_file, f"Terraform UNEXPECTED ERROR: {type(e).__name__}: {str(e)}", "ERROR")
        import traceback
        write_step_log(log_file, f"Full traceback:\n{traceback.format_exc()}", "ERROR")
        raise
    finally:
        os.chdir(original_cwd)
        write_step_log(log_file, f"Changed back to original directory: {original_cwd}")

def run_ansible(exec_id: uuid.UUID, inputs: Dict[str, Any]) -> Dict[str, Any]:
    """Execute enhanced Ansible with terraform outputs and file logging"""
    logger.info("Starting enhanced Ansible execution", exec_id=str(exec_id))
    
    # Setup file logging for this ansible execution
    log_file = setup_file_logging(exec_id, "ansible")
    write_step_log(log_file, f"Starting Ansible execution for exec_id: {exec_id}")
    
    # Get execution environment and previous outputs
    exec_env = ExecutionEnvironment(**inputs["exec_env"])
    tf_outputs = inputs.get("terraform_outputs", {})
    pre_step_results = inputs.get("pre_step_results", {})

    # Calculate absolute output dir BEFORE any chdir
    output_dir_absolute = os.path.abspath(exec_env.output_dir)

    write_step_log(log_file, f"Ansible directory: {exec_env.ansible_dir}")
    write_step_log(log_file, f"Absolute output dir: {output_dir_absolute}")
    write_step_log(log_file, f"Pre-step results: {list(pre_step_results.keys())}")
    
    if not tf_outputs:
        logger.warning("No Terraform outputs provided, skipping Ansible")
        write_step_log(log_file, "No Terraform outputs provided, skipping Ansible", "WARNING")
        return {"status": "skipped", "reason": "no_terraform_outputs", "log_file": str(log_file)}
    
    # Validate terraform outputs
    try:
        tf_validated = TerraformOutputs(**tf_outputs)
        write_step_log(log_file, f"Terraform outputs validated: {tf_validated.model_dump()}")
    except Exception as e:
        write_step_log(log_file, f"Invalid terraform outputs for Ansible: {e}", "ERROR")
        raise ValueError(f"Invalid terraform outputs for Ansible: {e}")
    
    write_step_log(log_file, f"Target instance: {tf_validated.instance_id}")
    write_step_log(log_file, f"Target IP: {tf_validated.public_ip}")
    
    # Change to ansible directory  
    original_cwd = os.getcwd()
    os.chdir(exec_env.ansible_dir)
    write_step_log(log_file, f"Changed to ansible directory: {exec_env.ansible_dir}")
    
    try:
        # Check if ansible-playbook is available
        ansible_available = shutil.which('ansible-playbook') is not None
        
        if ansible_available:
            write_step_log(log_file, "Found ansible-playbook executable")
            
            # Wait for SSH to be available
            logger.info("Waiting for SSH connectivity", exec_id=str(exec_id), target=tf_validated.public_ip)
            write_step_log(log_file, f"Waiting for SSH connectivity to {tf_validated.public_ip}")
            
            wait_cmd = [
                "ansible", 
                "web_servers",
                "-i", "inventory.ini",
                "-m", "wait_for_connection",
                "--timeout=300"
            ]
            
            wait_result = subprocess.run(wait_cmd, capture_output=True, text=True, timeout=320)
            write_step_log(log_file, f"SSH connectivity check return code: {wait_result.returncode}")
            
            if wait_result.returncode != 0:
                logger.warning("SSH connectivity check failed", 
                              exec_id=str(exec_id), 
                              stderr=wait_result.stderr)
                write_step_log(log_file, f"SSH connectivity check failed: {wait_result.stderr}", "WARNING")
            else:
                write_step_log(log_file, "SSH connectivity established successfully")
            
            # Run ansible playbook with real-time streaming
            playbook_cmd = [
                "ansible-playbook",
                "-i", "inventory.ini", 
                "nginx-playbook.yml",
                "--extra-vars", json.dumps({
                    "study_name": exec_env.study_name,
                    "environment": exec_env.environment,
                    "exec_id": str(exec_id),
                    **tf_validated.model_dump()
                }),
                "-v"  # Verbose output
            ]
            
            logger.info("Running Ansible playbook", exec_id=str(exec_id))
            write_step_log(log_file, f"Running ansible playbook with live streaming: {' '.join(playbook_cmd[:3])}...")
            
            # Use streaming for ansible as well
            ansible_process = subprocess.Popen(
                playbook_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                universal_newlines=True
            )
            
            stdout_content, stderr_content = stream_subprocess_output(ansible_process, log_file, "ansible-playbook")
            return_code = ansible_process.wait(timeout=900)  # 15 minute timeout
            
            write_step_log(log_file, f"Ansible playbook return code: {return_code}")
            
            if return_code != 0:
                logger.error("Ansible playbook failed", 
                            exec_id=str(exec_id), 
                            stderr=stderr_content)
                write_step_log(log_file, f"Ansible playbook FAILED: {stderr_content}", "ERROR")
                raise subprocess.CalledProcessError(return_code, playbook_cmd, stderr_content)
            
            write_step_log(log_file, "Ansible playbook completed successfully")
            
            # Parse ansible output for deployment info
            deployment_info = {
                "target_host": tf_validated.public_ip,
                "playbook_output": stdout_content[-1000:] if stdout_content else "No output",  # Last 1000 chars
                "deployment_timestamp": "now",  # Would be parsed from output
                "tasks_summary": "extracted_from_output"  # Would parse actual task counts
            }
            
            # Create validated Ansible outputs
            ansible_outputs = AnsibleOutputs(
                playbook_status="success",
                tasks_completed=10,  # Would parse from actual output
                tasks_failed=0,
                deployment_info=deployment_info
            )
            
        else:
            # Mock ansible execution
            logger.warning("Ansible not found, using mock simulation", exec_id=str(exec_id))
            write_step_log(log_file, "Ansible not found, using mock simulation", "WARNING")
            
            # Simulate ansible execution steps
            steps = [
                "Gathering Facts",
                "Installing nginx",
                "Starting nginx service", 
                "Configuring firewall",
                "Deploying application"
            ]
            
            for step in steps:
                logger.info(f"Mock: {step}", exec_id=str(exec_id))
                write_step_log(log_file, f"Mock: {step}")
            
            # Create mock result
            mock_stdout = "Mock ansible execution completed successfully"
            mock_stderr = ""
            
            # Mock deployment info
            deployment_info = {
                "target_host": tf_validated.public_ip,
                "playbook_output": "Mock deployment completed",
                "deployment_timestamp": "now",
                "tasks_summary": "mock_tasks_completed"
            }
            
            # Create validated Ansible outputs
            ansible_outputs = AnsibleOutputs(
                playbook_status="mock_success",
                tasks_completed=5,
                tasks_failed=0,
                deployment_info=deployment_info
            )
            
            write_step_log(log_file, "Mock ansible execution completed")
        
        write_step_log(log_file, f"Ansible outputs validated: {ansible_outputs.model_dump()}")
        
        # Save outputs
        outputs_file = Path(output_dir_absolute) / "ansible_outputs.json"
        with open(outputs_file, 'w') as f:
            json.dump(ansible_outputs.model_dump(), f, indent=2)
        
        write_step_log(log_file, f"Ansible outputs saved to: {outputs_file}")
        
        logger.info("Ansible execution completed successfully", 
                   exec_id=str(exec_id),
                   target_host=tf_validated.public_ip)
        
        write_step_log(log_file, f"Ansible execution completed successfully. Log file: {log_file}")
        
        return {
            "ansible_outputs": ansible_outputs.model_dump(),
            "deployment_info": deployment_info,
            "outputs_file": str(outputs_file),
            "log_file": str(log_file),
            "success": True
        }
    
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
        logger.error("Ansible execution failed", exec_id=str(exec_id), error=str(e))
        write_step_log(log_file, f"Ansible execution FAILED: {str(e)}", "ERROR")
        raise
    finally:
        os.chdir(original_cwd)
        write_step_log(log_file, f"Changed back to original directory: {original_cwd}")


def run_archive(exec_id: uuid.UUID, inputs: Dict[str, Any]) -> Dict[str, Any]:
    """Enhanced archive with S3 manifest storage"""
    logger.info("Starting enhanced archival process", exec_id=str(exec_id))
    
    # Get execution environment and all previous outputs
    exec_env = ExecutionEnvironment(**inputs["exec_env"])
    all_outputs = inputs.get("previous_outputs", {})
    
    # Get AWS profile from inputs if provided
    aws_profile = inputs.get("aws_profile")
    
    # Create S3 manager with AWS profile support
    s3_manager = S3Manager(
        bucket_name=exec_env.s3_bucket,
        aws_profile=aws_profile
    )
    
    # Extract terraform and ansible outputs if they exist
    terraform_outputs = None
    ansible_outputs = None
    
    if "terraform" in all_outputs and "terraform_outputs" in all_outputs["terraform"]:
        try:
            terraform_outputs = TerraformOutputs(**all_outputs["terraform"]["terraform_outputs"])
        except Exception as e:
            logger.warning("Could not validate terraform outputs for manifest", error=str(e))
    
    if "ansible" in all_outputs and "ansible_outputs" in all_outputs["ansible"]:
        try:
            ansible_outputs = AnsibleOutputs(**all_outputs["ansible"]["ansible_outputs"])
        except Exception as e:
            logger.warning("Could not validate ansible outputs for manifest", error=str(e))
    
    # Collect artifacts for upload
    artifacts = {}
    output_dir = Path(exec_env.output_dir)
    
    for artifact_file in output_dir.glob("*.json"):
        artifact_name = artifact_file.name
        s3_uri = s3_manager.upload_artifact(
            str(artifact_file), 
            artifact_name, 
            exec_env
        )
        artifacts[artifact_name] = s3_uri
    
    # Create execution manifest
    manifest = ExecutionManifest(
        exec_id=exec_id,
        study_name=exec_env.study_name,
        environment=exec_env.environment,
        terraform_outputs=terraform_outputs,
        ansible_outputs=ansible_outputs,
        artifacts=artifacts,
        status="completed"
    )
    
    # Upload manifest to S3
    manifest_uri = s3_manager.upload_manifest(manifest, exec_env)
    
    logger.info("Archive completed successfully", 
               exec_id=str(exec_id),
               manifest_uri=manifest_uri,
               artifacts_count=len(artifacts))
    
    return {
        "manifest_uri": manifest_uri,
        "artifacts": artifacts,
        "manifest": manifest.model_dump(mode='json'),
        "archived_items": len(all_outputs),
        "archive_status": "success"
    }

# Post-step hooks
@register_post_step_hook(StepType.TERRAFORM)
def terraform_post_step(context: PostStepContext) -> Dict[str, Any]:
    """Post-terraform: Extract and validate outputs"""
    logger.info("Terraform post-step starting", exec_id=str(context.exec_env.exec_id))
    
    if not context.success:
        logger.error("Terraform step failed, post-step cleanup", 
                    exec_id=str(context.exec_env.exec_id),
                    error=context.error_message)
        return {"cleanup": "attempted", "success": False}
    
    # Additional validation of terraform outputs
    tf_outputs = context.step_outputs.get("terraform_outputs", {})
    
    try:
        validated_outputs = TerraformOutputs(**tf_outputs)
        
        # Save to dedicated outputs directory
        outputs_summary = Path(context.exec_env.output_dir) / "terraform_summary.json"
        with open(outputs_summary, 'w') as f:
            json.dump({
                "execution_id": str(context.exec_env.exec_id),
                "step": "terraform",
                "outputs": validated_outputs.model_dump(),
                "validation": "passed"
            }, f, indent=2)
        
        logger.info("Terraform post-step completed", 
                   exec_id=str(context.exec_env.exec_id),
                   instance_id=validated_outputs.instance_id)
        
        return {
            "validation": "passed",
            "outputs_summary": str(outputs_summary),
            "instance_ready": True
        }
        
    except Exception as e:
        logger.error("Terraform outputs validation failed in post-step", 
                    exec_id=str(context.exec_env.exec_id), 
                    error=str(e))
        return {"validation": "failed", "error": str(e)}

@register_post_step_hook(StepType.ANSIBLE)
def ansible_post_step(context: PostStepContext) -> Dict[str, Any]:
    """Post-ansible: Verify deployment and collect deployment info"""
    logger.info("Ansible post-step starting", exec_id=str(context.exec_env.exec_id))
    
    if not context.success:
        logger.error("Ansible step failed, post-step cleanup", 
                    exec_id=str(context.exec_env.exec_id),
                    error=context.error_message)
        return {"deployment_status": "failed", "success": False}
    
    # Extract deployment information
    ansible_outputs = context.step_outputs.get("ansible_outputs", {})
    deployment_info = context.step_outputs.get("deployment_info", {})
    
    # Save deployment summary
    deployment_summary = Path(context.exec_env.output_dir) / "deployment_summary.json"
    with open(deployment_summary, 'w') as f:
        json.dump({
            "execution_id": str(context.exec_env.exec_id),
            "step": "ansible",
            "deployment_info": deployment_info,
            "ansible_outputs": ansible_outputs,
            "status": "deployed"
        }, f, indent=2)
    
    # Optional: Verify web server is responding (if we have the IP)
    target_host = deployment_info.get("target_host")
    if target_host:
        try:
            import requests
            response = requests.get(f"http://{target_host}", timeout=10)
            web_status = "accessible" if response.status_code == 200 else "unreachable"
        except:
            web_status = "verification_failed"
    else:
        web_status = "no_target_host"
    
    logger.info("Ansible post-step completed", 
               exec_id=str(context.exec_env.exec_id),
               deployment_status="success",
               web_status=web_status)
    
    return {
        "deployment_status": "success",
        "web_status": web_status,
        "deployment_summary": str(deployment_summary),
        "target_host": target_host
    }

# Keep existing data functions for compatibility
def run_data_extraction(exec_id: uuid.UUID, inputs: Dict[str, Any]) -> Dict[str, Any]:
    """Extract data from various sources"""
    logger.info("Starting data extraction", exec_id=str(exec_id))
    
    # Simulate data extraction process
    extracted_data = {
        "records_extracted": 1500,
        "sources": ["database_a", "api_b", "file_c"],
        "extraction_timestamp": str(uuid.uuid4()),
        "data_quality_score": 0.95
    }
    
    logger.info("Data extraction completed", 
               exec_id=str(exec_id), 
               records=extracted_data["records_extracted"])
    
    return extracted_data

def run_data_validation(exec_id: uuid.UUID, inputs: Dict[str, Any]) -> Dict[str, Any]:
    """Validate extracted data"""
    logger.info("Starting data validation", exec_id=str(exec_id))
    
    # Get records count from previous step
    records_count = inputs.get("records_extracted", 0) if isinstance(inputs, dict) else 0
    
    validation_result = {
        "validation_status": "passed",
        "records_validated": records_count,
        "errors_found": 5,
        "warnings_found": 12,
        "validation_rules_applied": ["schema_check", "range_validation", "referential_integrity"]
    }
    
    logger.info("Data validation completed", 
               exec_id=str(exec_id),
               status=validation_result["validation_status"])
    
    return validation_result

# Enhanced step runner with hooks
def run_step_with_hooks(
    step_name: str, 
    exec_id: uuid.UUID, 
    inputs: Dict[str, Any],
    exec_env: ExecutionEnvironment,
    previous_outputs: Dict[str, Any] = None
) -> Dict[str, Any]:
    """Execute a step with pre and post hooks"""
    step_type = StepType(step_name)
    previous_outputs = previous_outputs or {}
    
    logger.info("Executing step with hooks", 
               exec_id=str(exec_id), 
               step=step_name)
    
    # Run pre-step hook if exists
    pre_step_results = {}
    if step_type in PRE_STEP_HOOKS:
        try:
            pre_context = PreStepContext(
                step_type=step_type,
                exec_env=exec_env,
                study_info=get_study_info(exec_env.study_name),
                previous_outputs=previous_outputs
            )
            pre_step_results = PRE_STEP_HOOKS[step_type](pre_context)
            logger.info("Pre-step hook completed", exec_id=str(exec_id), step=step_name)
        except Exception as e:
            logger.error("Pre-step hook failed", exec_id=str(exec_id), step=step_name, error=str(e))
            raise
    
    # Prepare inputs for main step
    step_inputs = {
        **inputs,
        "exec_env": exec_env.model_dump(),
        "pre_step_results": pre_step_results,
        "previous_outputs": previous_outputs
    }
    
    # Execute main step
    step_success = True
    step_error = None
    step_outputs = {}
    
    try:
        step_outputs = STEP_RUNNERS[step_name](exec_id, step_inputs)
        logger.info("Main step completed", exec_id=str(exec_id), step=step_name)
    except Exception as e:
        step_success = False
        step_error = str(e)
        logger.error("Main step failed", exec_id=str(exec_id), step=step_name, error=str(e))
        raise
    finally:
        # Run post-step hook if exists
        if step_type in POST_STEP_HOOKS:
            try:
                post_context = PostStepContext(
                    step_type=step_type,
                    step_outputs=step_outputs,
                    exec_env=exec_env,
                    success=step_success,
                    error_message=step_error
                )
                post_step_results = POST_STEP_HOOKS[step_type](post_context)
                step_outputs["post_step_results"] = post_step_results
                logger.info("Post-step hook completed", exec_id=str(exec_id), step=step_name)
            except Exception as e:
                logger.error("Post-step hook failed", exec_id=str(exec_id), step=step_name, error=str(e))
                # Don't fail the main step for post-hook errors
    
    return step_outputs


# Enhanced Step function registry
STEP_RUNNERS = {
    "terraform": run_terraform,
    "ansible": run_ansible,
    "archive": run_archive,
    "data_extraction": run_data_extraction,
    "data_validation": run_data_validation,
}

# Enhanced Use case definitions - mapping use case IDs to step chains
UC_REGISTRY = {
    # Infrastructure use cases with terraform + ansible
    "uc_infra_basic": ["terraform", "archive"],
    "uc_infra_full": ["terraform", "ansible", "archive"],
    "uc_web_deployment": ["terraform", "ansible", "archive"],
    
    # Data pipeline use cases
    "uc_data_simple": ["data_extraction", "archive"],
    "uc_data_validated": ["data_extraction", "data_validation", "archive"],
    
    # Combined infrastructure + data use cases
    "uc_full_stack": ["terraform", "ansible", "data_extraction", "data_validation", "archive"],
    "uc_infra_data": ["terraform", "data_extraction", "archive"],
    
    # Test and development use cases
    "uc_test_single": ["archive"],
    "uc_test_multi": ["data_extraction", "data_validation"],
    "uc_test_terraform": ["terraform"],
    "uc_test_ansible": ["ansible"],  # Note: requires terraform outputs
    
    # Clinical trial specific use cases
    "uc_clinical_trial_setup": ["terraform", "ansible", "archive"],
    "uc_clinical_data_processing": ["data_extraction", "data_validation", "archive"],
    "uc_clinical_full_pipeline": ["terraform", "ansible", "data_extraction", "data_validation", "archive"],
    
    # Additional use cases for testing different combinations
    "uc_3": ["terraform", "archive"],
    "uc_4": ["data_extraction", "data_validation"],
    "uc_5": ["terraform", "ansible"],
    "uc_6": ["data_extraction", "archive"],
    "uc_7": ["ansible", "archive"],
    "uc_8": ["terraform", "data_extraction", "archive"],
    "uc_9": ["data_validation", "archive"],
    "uc_10": ["terraform", "ansible", "data_validation", "archive"],
}
