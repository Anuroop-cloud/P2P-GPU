import argparse
import base64
import io
import json
import pathlib
import sys
import zipfile

import requests
import socketio


def ensure_websocket_dependency() -> bool:
    try:
        import websocket  # noqa: F401
    except ImportError:
        print(
            "[client] Missing dependency: websocket-client. Install with: pip install websocket-client",
            file=sys.stderr,
        )
        return False

    return True


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Submit Python jobs to remote GPU agent")
    parser.add_argument("file", help="Path to Python file to run")
    parser.add_argument(
        "--data",
        default=None,
        help="Optional dataset folder to include in the job package",
    )
    parser.add_argument(
        "--coordinator",
        default="http://localhost:3000",
        help="Coordinator base URL (default: http://localhost:3000)",
    )
    parser.add_argument("--gpu-required", dest="gpu_required", action="store_true", default=True, help="Require GPU (default: true)")
    parser.add_argument("--no-gpu", dest="gpu_required", action="store_false", help="Allow CPU-only execution")
    parser.add_argument("--ram-gb", type=int, default=8, help="Requested RAM in GB (default: 8)")
    parser.add_argument("--cpu-cores", type=float, default=2.0, help="Requested CPU cores (default: 2)")
    parser.add_argument(
        "--output-dir",
        default="results",
        help="Directory to write downloaded job outputs (default: results)",
    )
    parser.add_argument(
        "--connect-timeout",
        type=float,
        default=10.0,
        help="WebSocket connection timeout in seconds (default: 10)",
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=60.0,
        help="HTTP timeout for job submission in seconds (default: 60)",
    )
    return parser.parse_args()


def package_job(script_path: pathlib.Path, data_dir: pathlib.Path | None) -> str:
    buffer = io.BytesIO()

    with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.write(script_path, arcname=script_path.name)
        zf.writestr("job_meta.json", json.dumps({"main_script": script_path.name}))

        if data_dir is not None:
            for path in data_dir.rglob("*"):
                if path.is_file():
                    rel = path.relative_to(data_dir)
                    zf.write(path, arcname=str(pathlib.Path("data") / rel))

    return base64.b64encode(buffer.getvalue()).decode("ascii")


def save_result_zip(result_zip_b64: str, output_dir: pathlib.Path, job_id: str) -> pathlib.Path:
    raw_zip = base64.b64decode(result_zip_b64.encode("ascii"))
    target_dir = output_dir / job_id
    target_dir.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(io.BytesIO(raw_zip), mode="r") as zf:
        for info in zf.infolist():
            normalized = pathlib.Path(info.filename)
            if normalized.is_absolute() or ".." in normalized.parts:
                continue
            zf.extract(info, path=target_dir)

    return target_dir


def main() -> int:
    if not ensure_websocket_dependency():
        return 2

    args = parse_args()

    file_path = pathlib.Path(args.file)
    if not file_path.exists():
        print(f"[client] File not found: {file_path}", file=sys.stderr)
        return 1

    data_dir: pathlib.Path | None = None
    if args.data is not None:
        data_dir = pathlib.Path(args.data)
        if not data_dir.exists() or not data_dir.is_dir():
            print(f"[client] Dataset folder not found: {data_dir}", file=sys.stderr)
            return 1

    code_zip_b64 = package_job(file_path, data_dir)

    sio = socketio.Client(reconnection=False, logger=False, engineio_logger=False)
    done = {"value": False}
    result = {"status": None, "exitCode": None, "jobId": None, "resultZip": None}

    @sio.event
    def connect() -> None:
        print(f"[client] Connected to {args.coordinator}")

    @sio.event
    def disconnect() -> None:
        if not done["value"]:
            print("[client] Disconnected before job completion", file=sys.stderr)

    @sio.on("job_log")
    def on_job_log(payload: dict) -> None:
        if result.get("jobId") and payload.get("jobId") != result.get("jobId"):
            return
        stream = payload.get("stream", "stdout")
        line = payload.get("line", "")
        print(f"[{stream}] {line}")

    @sio.on("job_status")
    def on_job_status(payload: dict) -> None:
        if result.get("jobId") and payload.get("jobId") != result.get("jobId"):
            return
        status = payload.get("status")
        job_id = payload.get("jobId")
        print(f"[client] Job {job_id} status={status}")

    @sio.on("job_complete")
    def on_job_complete(payload: dict) -> None:
        if result.get("jobId") and payload.get("jobId") != result.get("jobId"):
            return
        status = payload.get("status")
        exit_code = payload.get("exitCode")
        job_id = payload.get("jobId")
        print(f"[client] Job {job_id} finished with status={status}, exitCode={exit_code}")
        result["status"] = status
        result["exitCode"] = exit_code
        result["resultZip"] = payload.get("resultZip")
        done["value"] = True
        sio.disconnect()

    sio.connect(
        f"{args.coordinator}?role=client",
        socketio_path="/socket.io",
        wait=True,
        wait_timeout=args.connect_timeout,
    )

    payload = {
        "owner_socket_id": sio.sid,
        "filename": file_path.name,
        "main_script": file_path.name,
        "code_zip": code_zip_b64,
        "gpu_required": bool(args.gpu_required),
        "ram_gb": int(args.ram_gb),
        "cpu_cores": float(args.cpu_cores),
    }

    response = requests.post(
        f"{args.coordinator}/job",
        json=payload,
        timeout=args.request_timeout,
    )

    if response.status_code >= 300:
        print(f"[client] Submit failed: HTTP {response.status_code} {response.text}", file=sys.stderr)
        sio.disconnect()
        return 2

    ack = response.json()
    result["jobId"] = ack.get("jobId")
    print(f"[client] Submitted {result['jobId']}")
    sio.wait()

    if result.get("status") == "completed" and isinstance(result.get("resultZip"), str) and result.get("resultZip"):
        output_dir = pathlib.Path(args.output_dir)
        extracted_dir = save_result_zip(result["resultZip"], output_dir, result["jobId"])
        print(f"[client] Saved output to {extracted_dir}")

    return 0 if result.get("status") == "completed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
