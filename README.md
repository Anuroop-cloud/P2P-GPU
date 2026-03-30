# P2P-GPU

Minimal peer-to-peer GPU execution over Socket.IO:

- `coordinator/`: WebSocket coordinator that receives jobs and assigns them to connected agents.
- `agent/agent.py`: Worker that receives Python code and executes it on the machine's Python environment.
- `client/submit.py`: Client that sends a Python file and streams logs until completion.

## 1. Install Dependencies

### Coordinator (Node.js)

```powershell
cd coordinator
npm install
```

### Python (Agent + Client)

```powershell
cd ..
.\.venv\Scripts\python.exe -m pip install requests python-socketio websocket-client
```

## 2. Start Coordinator

```powershell
cd coordinator
npm start
```

Coordinator listens on `http://localhost:3000` by default.

## 3. Start Agent (Your Friend's GPU Machine)

```powershell
cd ..
.\.venv\Scripts\python.exe agent\agent.py --coordinator http://<COORDINATOR_HOST>:3000
```

For local testing on one machine, use:

```powershell
.\.venv\Scripts\python.exe agent\agent.py --coordinator http://localhost:3000
```

## 4. Submit a Python File

```powershell
.\.venv\Scripts\python.exe client\submit.py train.py --coordinator http://<COORDINATOR_HOST>:3000
```

You should see:

- job accepted/running status
- streamed stdout/stderr logs
- final completion status and exit code

## Notes

- `websocket-client` is required for Python Socket.IO when forcing WebSocket transport.
- Submitted code is written by agent to `agent/received.py` and then executed with the agent's Python interpreter.