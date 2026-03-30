import argparse
import base64
import ctypes
import io
import json
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
import zipfile

import socketio


def ensure_websocket_dependency() -> bool:
    try:
        import websocket  # noqa: F401
    except ImportError:
        print(
            "[agent] Missing dependency: websocket-client. Install with: pip install websocket-client",
            file=sys.stderr,
        )
        return False

    return True


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="GPU agent that receives and executes Python jobs")
    parser.add_argument(
        "--coordinator",
        default=os.getenv("COORDINATOR_URL", "http://localhost:3000"),
        help="Coordinator URL (default: http://localhost:3000)",
    )
    parser.add_argument("--docker-image-cpu", default="python:3.10-slim", help="Docker image for CPU jobs")
    parser.add_argument(
        "--docker-image-gpu",
        default="pytorch/pytorch:2.3.1-cuda12.1-cudnn8-runtime",
        help="Docker image for GPU jobs",
    )
    parser.add_argument("--heartbeat-interval", type=float, default=5.0, help="Heartbeat interval in seconds")
    return parser.parse_args()


def stream_reader(pipe, stream_name: str, out_queue: queue.Queue) -> None:
    try:
        for raw_line in iter(pipe.readline, ""):
            out_queue.put((stream_name, raw_line.rstrip("\n")))
    finally:
        pipe.close()


def detect_gpu_available() -> bool:
    try:
        result = subprocess.run(
            ["nvidia-smi", "--query-gpu=name", "--format=csv,noheader"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return result.returncode == 0 and bool(result.stdout.strip())
    except Exception:
        return False


def detect_ram_gb() -> int:
    if os.name == "nt":
        class MEMORYSTATUSEX(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        memory_status = MEMORYSTATUSEX()
        memory_status.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(memory_status))
        return max(1, int(memory_status.ullTotalPhys / (1024**3)))

    if hasattr(os, "sysconf") and "SC_PAGE_SIZE" in os.sysconf_names and "SC_PHYS_PAGES" in os.sysconf_names:
        return max(1, int((os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")) / (1024**3)))

    return 4


def safe_extract_zip(raw_zip: bytes, target_dir: Path) -> None:
    with zipfile.ZipFile(io.BytesIO(raw_zip), mode="r") as zf:
        for info in zf.infolist():
            member = Path(info.filename)
            if member.is_absolute() or ".." in member.parts:
                continue
            zf.extract(info, path=target_dir)


def find_main_script(job_dir: Path, payload: dict) -> str:
    candidate = payload.get("mainScript")
    if isinstance(candidate, str) and candidate.strip():
        script = (job_dir / candidate).resolve()
        if script.exists() and script.is_file() and script.suffix == ".py":
            return str(script.relative_to(job_dir)).replace("\\", "/")

    meta_path = job_dir / "job_meta.json"
    if meta_path.exists():
        try:
            metadata = json.loads(meta_path.read_text(encoding="utf-8"))
            main_script = metadata.get("main_script")
            if isinstance(main_script, str) and main_script.strip():
                script = (job_dir / main_script).resolve()
                if script.exists() and script.is_file() and script.suffix == ".py":
                    return str(script.relative_to(job_dir)).replace("\\", "/")
        except Exception:
            pass

    py_files = sorted([p for p in job_dir.rglob("*.py") if p.is_file()])
    if not py_files:
        raise RuntimeError("No Python script found in submitted job package")
    return str(py_files[0].relative_to(job_dir)).replace("\\", "/")


def build_output_zip_b64(output_dir: Path) -> str | None:
    files = [p for p in output_dir.rglob("*") if p.is_file()]
    if not files:
        return None

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in files:
            zf.write(file_path, arcname=str(file_path.relative_to(output_dir)))
    return base64.b64encode(buffer.getvalue()).decode("ascii")


def run_docker_job(
    sio: socketio.Client,
    job_id: str,
    job_dir: Path,
    main_script: str,
    image: str,
    gpu_required: bool,
    ram_gb: int,
    cpu_cores: float,
) -> tuple[int, str | None]:
    if shutil.which("docker") is None:
        raise RuntimeError("Docker is not installed or not available in PATH")

    output_dir = job_dir / "output"
    output_dir.mkdir(parents=True, exist_ok=True)

    docker_cmd = [
        "docker",
        "run",
        "--rm",
        "--network",
        "none",
        "--memory",
        f"{max(1, int(ram_gb))}g",
        "--cpus",
        str(max(0.25, float(cpu_cores))),
        "-v",
        f"{job_dir}:/workspace",
        "-w",
        "/workspace",
    ]

    if gpu_required:
        docker_cmd.extend(["--gpus", "all"])

    docker_cmd.extend([image, "python", main_script])

    process = subprocess.Popen(
        docker_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )

    line_queue: queue.Queue = queue.Queue()

    stdout_thread = threading.Thread(
        target=stream_reader,
        args=(process.stdout, "stdout", line_queue),
        daemon=True,
    )
    stderr_thread = threading.Thread(
        target=stream_reader,
        args=(process.stderr, "stderr", line_queue),
        daemon=True,
    )

    stdout_thread.start()
    stderr_thread.start()

    while True:
        try:
            stream_name, line = line_queue.get(timeout=0.1)
            sio.emit(
                "job_log",
                {
                    "jobId": job_id,
                    "stream": stream_name,
                    "line": line,
                },
            )
        except queue.Empty:
            pass

        if process.poll() is not None and line_queue.empty() and not stdout_thread.is_alive() and not stderr_thread.is_alive():
            break

    exit_code = process.wait()
    result_zip = build_output_zip_b64(output_dir)
    return int(exit_code), result_zip


def run_job(sio: socketio.Client, payload: dict, args: argparse.Namespace) -> None:
    job_id = payload.get("jobId")
    code_zip_b64 = payload.get("codeZip")

    if not isinstance(job_id, str) or not isinstance(code_zip_b64, str):
        return

    job_dir_path = Path(tempfile.mkdtemp(prefix=f"job_{job_id}_"))

    try:
        code_zip = base64.b64decode(code_zip_b64.encode("ascii"))
        safe_extract_zip(code_zip, job_dir_path)

        main_script = find_main_script(job_dir_path, payload)
        gpu_required = bool(payload.get("gpuRequired", True))
        ram_gb = int(payload.get("ramGb", 8))
        cpu_cores = float(payload.get("cpuCores", 2))

        image = args.docker_image_gpu if gpu_required else args.docker_image_cpu

        exit_code, result_zip = run_docker_job(
            sio=sio,
            job_id=job_id,
            job_dir=job_dir_path,
            main_script=main_script,
            image=image,
            gpu_required=gpu_required,
            ram_gb=ram_gb,
            cpu_cores=cpu_cores,
        )

        sio.emit(
            "job_complete",
            {
                "jobId": job_id,
                "status": "completed" if exit_code == 0 else "failed",
                "exitCode": int(exit_code),
                "resultZip": result_zip,
            },
        )
    except Exception as exc:
        sio.emit(
            "job_log",
            {
                "jobId": job_id,
                "stream": "stderr",
                "line": f"[agent] Job failed before completion: {exc}",
            },
        )
        sio.emit(
            "job_complete",
            {
                "jobId": job_id,
                "status": "failed",
                "exitCode": 1,
            },
        )
    finally:
        shutil.rmtree(job_dir_path, ignore_errors=True)


def main() -> None:
    if not ensure_websocket_dependency():
        raise SystemExit(2)

    args = parse_args()
    capabilities = {
        "gpu": detect_gpu_available(),
        "ram_gb": detect_ram_gb(),
        "cpu_cores": max(1, os.cpu_count() or 1),
    }

    sio = socketio.Client(reconnection=True, logger=False, engineio_logger=False)

    @sio.event
    def connect() -> None:
        print(f"[agent] Connected to {args.coordinator}")
        sio.emit(
            "register_agent",
            {
                "hostname": os.getenv("COMPUTERNAME", "unknown"),
                "capabilities": capabilities,
            },
        )

    @sio.event
    def disconnect() -> None:
        print("[agent] Disconnected")

    @sio.on("assign_job")
    def on_assign_job(payload: dict) -> None:
        job_id = payload.get("jobId")
        if not isinstance(job_id, str):
            return

        print(f"[agent] Running {job_id}")
        run_job(sio, payload, args)
        print(f"[agent] Finished {job_id}")

    def heartbeat_loop() -> None:
        while True:
            try:
                if sio.connected:
                    sio.emit("agent_heartbeat", {"ts": int(time.time())})
                time.sleep(max(1.0, args.heartbeat_interval))
            except Exception:
                time.sleep(1.0)

    sio.connect(
        f"{args.coordinator}?role=agent",
        socketio_path="/socket.io",
        auth=None,
        headers=None,
        wait=True,
        wait_timeout=10,
        namespaces=None,
    )

    hb_thread = threading.Thread(target=heartbeat_loop, daemon=True)
    hb_thread.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        sio.disconnect()


if __name__ == "__main__":
    main()
