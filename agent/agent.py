import argparse
import os
import queue
import subprocess
import sys
import threading
import time
from pathlib import Path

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
    return parser.parse_args()


def stream_reader(pipe, stream_name: str, out_queue: queue.Queue) -> None:
    try:
        for raw_line in iter(pipe.readline, ""):
            out_queue.put((stream_name, raw_line.rstrip("\n")))
    finally:
        pipe.close()


def run_job(sio: socketio.Client, job_id: str, code: str) -> None:
    received_path = Path(__file__).resolve().parent / "received.py"
    received_path.write_text(code, encoding="utf-8")

    process = subprocess.Popen(
        [sys.executable, str(received_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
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
    sio.emit("job_complete", {"jobId": job_id, "exitCode": int(exit_code)})


def main() -> None:
    if not ensure_websocket_dependency():
        raise SystemExit(2)

    args = parse_args()

    sio = socketio.Client(reconnection=True, logger=False, engineio_logger=False)

    @sio.event
    def connect() -> None:
        print(f"[agent] Connected to {args.coordinator}")
        sio.emit("register_agent", {"hostname": os.getenv("COMPUTERNAME", "unknown")})

    @sio.event
    def disconnect() -> None:
        print("[agent] Disconnected")

    @sio.on("assign_job")
    def on_assign_job(payload: dict) -> None:
        job_id = payload.get("jobId")
        code = payload.get("code")

        if not isinstance(job_id, str) or not isinstance(code, str):
            return

        print(f"[agent] Running {job_id}")
        run_job(sio, job_id, code)
        print(f"[agent] Finished {job_id}")

    sio.connect(
        f"{args.coordinator}?role=agent",
        transports=["websocket"],
        socketio_path="/socket.io",
        auth=None,
        headers=None,
        wait=True,
        wait_timeout=10,
        namespaces=None,
    )

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        sio.disconnect()


if __name__ == "__main__":
    main()
