# P2P-GPU Mini Colab

Distributed GPU/CPU execution system with real-time logs.

Architecture:
- client/submit.py: package and submit jobs, stream logs, download outputs
- coordinator/index.js: queue, scheduling, status APIs, WebSocket relay
- agent/agent.py: decode package, run in Docker sandbox, stream logs
- docker/: reference Dockerfiles for CPU and GPU base images

## Features

- Submit a Python script plus optional dataset folder as a zipped payload
- FIFO queue with capability-aware scheduling (GPU, RAM, CPU)
- Real-time stdout/stderr streaming from agent to client
- Docker-isolated execution with no network and resource limits
- Result artifact retrieval as zip and local extraction by client
- Agent heartbeat and stale-agent cleanup

## Requirements

Coordinator machine:
- Node.js 18+

Agent machine:
- Python 3.10+
- Docker installed and in PATH
- For GPU jobs: NVIDIA Container Toolkit + accessible GPU

Client machine:
- Python 3.10+

## Install

### 1. Coordinator dependencies

```powershell
cd coordinator
npm install
```

### 2. Python dependencies (agent + client)

```powershell
cd ..
.\.venv\Scripts\python.exe -m pip install requests python-socketio websocket-client
```

## Run

### Terminal 1: Coordinator

```powershell
cd coordinator
npm start
```

### Terminal 2: Agent (contributor machine)

```powershell
cd ..
.\.venv\Scripts\python.exe agent\agent.py --coordinator http://<COORDINATOR_IP>:3000
```

### Terminal 3: Client submit

```powershell
cd ..
.\.venv\Scripts\python.exe client\submit.py train.py --data .\dataset --coordinator http://<COORDINATOR_IP>:3000 --ram-gb 8 --cpu-cores 2
```

## Client CLI

```powershell
python client\submit.py <script.py> --data <folder> --coordinator <url>
```

Options:
- --data: optional dataset folder packed under data/
- --gpu-required: require GPU (default true)
- --no-gpu: allow CPU-only scheduling
- --ram-gb: RAM limit requested (default 8)
- --cpu-cores: CPU limit requested (default 2)
- --output-dir: where results are extracted (default results)

## API

POST /job

Payload:
- job_id (optional)
- owner_socket_id
- code_zip (base64 zip)
- main_script
- gpu_required
- ram_gb
- cpu_cores

GET /job/:id
- status and metadata

GET /job/:id/logs
- paginated logs with from query

GET /job/:id/result
- base64 result zip when available

## Docker Execution Model

Agent runs jobs with this pattern:

```bash
docker run --rm --network none --memory <ram>g --cpus <cores> -v <job_folder>:/workspace -w /workspace [--gpus all] <image> python <main_script>
```

- CPU image default: python:3.10-slim
- GPU image default: pytorch/pytorch:2.3.1-cuda12.1-cudnn8-runtime

## Output Behavior

- Job writes logs to stdout/stderr and they stream to client
- If job writes files into /workspace/output, agent zips and returns them
- Client extracts outputs into results/<job_id>/

## Cross-Machine Checklist

1. Use coordinator host LAN IP (not localhost for remote machines).
2. Open inbound firewall TCP 3000 on coordinator host.
3. Verify from agent machine:

```powershell
Test-NetConnection <COORDINATOR_IP> -Port 3000
```

4. Ensure Docker works on agent:

```powershell
docker --version
docker run --rm python:3.10-slim python --version
```

5. For GPU jobs, verify:

```powershell
nvidia-smi
```
