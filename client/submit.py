import argparse
import pathlib
import sys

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
        "--coordinator",
        default="http://localhost:3000",
        help="Coordinator base URL (default: http://localhost:3000)",
    )
    parser.add_argument(
        "--connect-timeout",
        type=float,
        default=10.0,
        help="WebSocket connection timeout in seconds (default: 10)",
    )
    return parser.parse_args()


def main() -> int:
    if not ensure_websocket_dependency():
        return 2

    args = parse_args()

    file_path = pathlib.Path(args.file)
    if not file_path.exists():
        print(f"[client] File not found: {file_path}", file=sys.stderr)
        return 1

    code = file_path.read_text(encoding="utf-8")

    sio = socketio.Client(reconnection=False, logger=False, engineio_logger=False)
    done = {"value": False}
    result = {"status": None, "exitCode": None}

    @sio.event
    def connect() -> None:
        print(f"[client] Connected to {args.coordinator}")

    @sio.event
    def disconnect() -> None:
        if not done["value"]:
            print("[client] Disconnected before job completion", file=sys.stderr)

    @sio.on("job_log")
    def on_job_log(payload: dict) -> None:
        stream = payload.get("stream", "stdout")
        line = payload.get("line", "")
        print(f"[{stream}] {line}")

    @sio.on("job_status")
    def on_job_status(payload: dict) -> None:
        status = payload.get("status")
        job_id = payload.get("jobId")
        print(f"[client] Job {job_id} status={status}")

    @sio.on("job_complete")
    def on_job_complete(payload: dict) -> None:
        status = payload.get("status")
        exit_code = payload.get("exitCode")
        job_id = payload.get("jobId")
        print(f"[client] Job {job_id} finished with status={status}, exitCode={exit_code}")
        result["status"] = status
        result["exitCode"] = exit_code
        done["value"] = True
        sio.disconnect()

    sio.connect(
        f"{args.coordinator}?role=client",
        transports=["websocket"],
        socketio_path="/socket.io",
        wait=True,
        wait_timeout=args.connect_timeout,
    )

    ack = sio.call(
        "submit_job",
        {"filename": file_path.name, "code": code},
        timeout=30,
    )

    if not isinstance(ack, dict) or not ack.get("ok"):
        message = ack.get("error") if isinstance(ack, dict) else "Unknown submit error"
        print(f"[client] Submit failed: {message}", file=sys.stderr)
        sio.disconnect()
        return 2

    print(f"[client] Submitted {ack.get('jobId')}")
    sio.wait()

    return 0 if result.get("status") == "completed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
