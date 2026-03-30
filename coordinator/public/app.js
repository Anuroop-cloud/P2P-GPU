let socket = null;
let currentJobId = null;

const connectBtn = document.getElementById("connectBtn");
const submitBtn = document.getElementById("submitBtn");
const refreshHealthBtn = document.getElementById("refreshHealthBtn");

const connStatus = document.getElementById("connStatus");
const socketIdEl = document.getElementById("socketId");
const submitStatus = document.getElementById("submitStatus");
const healthBox = document.getElementById("healthBox");
const logBox = document.getElementById("logBox");

const mainScriptInput = document.getElementById("mainScript");
const codeInput = document.getElementById("codeInput");
const gpuRequiredInput = document.getElementById("gpuRequired");
const ramGbInput = document.getElementById("ramGb");
const cpuCoresInput = document.getElementById("cpuCores");

function appendLog(line) {
  logBox.textContent += `${line}\n`;
  logBox.scrollTop = logBox.scrollHeight;
}

function setConnected(isConnected) {
  connStatus.textContent = isConnected ? "Connected" : "Disconnected";
  connStatus.classList.toggle("ok", isConnected);
}

function connectSocket() {
  if (socket && socket.connected) {
    return;
  }

  socket = io({ query: { role: "client" } });

  socket.on("connect", () => {
    setConnected(true);
    socketIdEl.textContent = socket.id;
    appendLog(`[client] connected: ${socket.id}`);
  });

  socket.on("disconnect", () => {
    setConnected(false);
    appendLog("[client] disconnected");
  });

  socket.on("job_status", (payload) => {
    if (!currentJobId || payload.jobId !== currentJobId) {
      return;
    }
    appendLog(`[status] ${payload.jobId} -> ${payload.status}`);
  });

  socket.on("job_log", (payload) => {
    if (!currentJobId || payload.jobId !== currentJobId) {
      return;
    }
    appendLog(`[${payload.stream}] ${payload.line}`);
  });

  socket.on("job_complete", (payload) => {
    if (!currentJobId || payload.jobId !== currentJobId) {
      return;
    }
    appendLog(`[complete] ${payload.jobId} status=${payload.status} exitCode=${payload.exitCode}`);
    submitStatus.textContent = `Job ${payload.jobId} finished: ${payload.status} (exit ${payload.exitCode})`;
  });
}

async function refreshHealth() {
  const res = await fetch("/health");
  const data = await res.json();
  healthBox.textContent = JSON.stringify(data, null, 2);
}

async function submitJob() {
  if (!socket || !socket.connected) {
    appendLog("[error] connect socket first");
    return;
  }

  const payload = {
    owner_socket_id: socket.id,
    filename: mainScriptInput.value || "main.py",
    main_script: mainScriptInput.value || "main.py",
    code: codeInput.value,
    gpu_required: gpuRequiredInput.checked,
    ram_gb: Number(ramGbInput.value || 8),
    cpu_cores: Number(cpuCoresInput.value || 2),
  };

  const res = await fetch("/job", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });

  const body = await res.json();
  if (!res.ok) {
    submitStatus.textContent = `Submit failed: ${body.error || res.status}`;
    appendLog(`[error] submit failed: ${body.error || res.status}`);
    return;
  }

  currentJobId = body.jobId;
  logBox.textContent = "";
  submitStatus.textContent = `Submitted ${body.jobId}`;
  appendLog(`[client] submitted ${body.jobId}`);
}

connectBtn.addEventListener("click", connectSocket);
submitBtn.addEventListener("click", submitJob);
refreshHealthBtn.addEventListener("click", refreshHealth);

refreshHealth().catch(() => {
  healthBox.textContent = "Unable to fetch /health yet.";
});
