const express = require('express');
const http = require('http');
const path = require('path');
const { randomUUID } = require('crypto');
const { Server } = require('socket.io');
const JSZip = require('jszip');

const PORT = Number(process.env.PORT || 3000);
const JOB_BODY_LIMIT = process.env.JOB_BODY_LIMIT || '200mb';
const AGENT_HEARTBEAT_TIMEOUT_MS = Number(process.env.AGENT_HEARTBEAT_TIMEOUT_MS || 30000);

const app = express();
app.use(express.json({ limit: JOB_BODY_LIMIT }));
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
  },
});

const jobs = new Map();
const pendingQueue = [];
const agents = new Map();
const clients = new Set();

function generateJobId() {
  return `job-${randomUUID().slice(0, 8)}`;
}

function normalizeRequirements(payload = {}) {
  return {
    gpuRequired: payload.gpu_required !== false,
    ramGb: Math.max(1, Number(payload.ram_gb || 8)),
    cpuCores: Math.max(0.25, Number(payload.cpu_cores || 2)),
  };
}

async function buildCodeZipFromSource(mainScript, code) {
  const zip = new JSZip();
  zip.file(mainScript, code);
  zip.file('job_meta.json', JSON.stringify({ main_script: mainScript }));
  return zip.generateAsync({ type: 'base64', compression: 'DEFLATE' });
}

async function createJob(payload = {}) {
  const fallbackMainScript =
    typeof payload.main_script === 'string' && payload.main_script.trim().length > 0
      ? payload.main_script.trim()
      : (typeof payload.filename === 'string' && payload.filename.trim().length > 0 ? payload.filename.trim() : 'main.py');

  let codeZip = payload.code_zip;
  if (typeof codeZip !== 'string' || codeZip.trim().length === 0) {
    if (typeof payload.code === 'string' && payload.code.trim().length > 0) {
      codeZip = await buildCodeZipFromSource(fallbackMainScript, payload.code);
    } else {
      throw new Error('Body must include non-empty string field: code_zip (or code for web UI)');
    }
  }

  const req = normalizeRequirements(payload);
  const jobId = typeof payload.job_id === 'string' && payload.job_id.trim() ? payload.job_id.trim() : generateJobId();

  return {
    id: jobId,
    codeZip,
    filename: typeof payload.filename === 'string' && payload.filename.trim() ? payload.filename.trim() : fallbackMainScript,
    mainScript: fallbackMainScript,
    gpuRequired: req.gpuRequired,
    ramGb: req.ramGb,
    cpuCores: req.cpuCores,
    ownerSocketId: typeof payload.owner_socket_id === 'string' ? payload.owner_socket_id : null,
    status: 'queued',
    assignedAgentId: null,
    createdAt: new Date().toISOString(),
    startedAt: null,
    completedAt: null,
    exitCode: null,
    resultZip: null,
    logs: [],
  };
}

function emitToOwner(job, eventName, payload) {
  if (!job) {
    return;
  }

  if (job.ownerSocketId && clients.has(job.ownerSocketId)) {
    io.to(job.ownerSocketId).emit(eventName, payload);
    return;
  }

  // Fallback for single-client submissions where socket ids can drift across transports.
  for (const clientSocketId of clients) {
    io.to(clientSocketId).emit(eventName, payload);
  }
}

function isAgentEligibleForJob(agent, job) {
  if (!agent || agent.busy) {
    return false;
  }

  const caps = agent.capabilities || {};
  const hasGpu = Boolean(caps.gpu);
  const ramGb = Number(caps.ram_gb || 0);
  const cpuCores = Number(caps.cpu_cores || 0);

  if (job.gpuRequired && !hasGpu) {
    return false;
  }
  if (ramGb > 0 && ramGb < job.ramGb) {
    return false;
  }
  if (cpuCores > 0 && cpuCores < job.cpuCores) {
    return false;
  }

  return true;
}

function findEligibleAgent(job) {
  for (const agent of agents.values()) {
    if (isAgentEligibleForJob(agent, job)) {
      return agent;
    }
  }
  return null;
}

function assignJobs() {
  while (pendingQueue.length > 0) {
    const headJobId = pendingQueue[0];
    const job = jobs.get(headJobId);

    if (!job || job.status !== 'queued') {
      pendingQueue.shift();
      continue;
    }

    const selectedAgent = findEligibleAgent(job);
    if (!selectedAgent) {
      break;
    }

    pendingQueue.shift();
    selectedAgent.busy = true;
    selectedAgent.currentJobId = job.id;

    job.status = 'running';
    job.assignedAgentId = selectedAgent.socketId;
    job.startedAt = new Date().toISOString();

    emitToOwner(job, 'job_status', {
      jobId: job.id,
      status: job.status,
      assignedAgentId: job.assignedAgentId,
      startedAt: job.startedAt,
    });

    io.to(selectedAgent.socketId).emit('assign_job', {
      jobId: job.id,
      codeZip: job.codeZip,
      filename: job.filename,
      mainScript: job.mainScript,
      gpuRequired: job.gpuRequired,
      ramGb: job.ramGb,
      cpuCores: job.cpuCores,
    });

    console.log(`[coordinator] Assigned ${job.id} to agent ${selectedAgent.socketId}`);
  }
}

function enqueueJob(job) {
  jobs.set(job.id, job);
  pendingQueue.push(job.id);
  assignJobs();
}

app.get('/health', (_req, res) => {
  const connectedAgents = Array.from(agents.values()).map((a) => ({
    socketId: a.socketId,
    hostname: a.hostname,
    busy: a.busy,
    currentJobId: a.currentJobId,
    capabilities: a.capabilities,
    lastHeartbeat: a.lastHeartbeat,
  }));

  res.json({
    ok: true,
    pendingJobs: pendingQueue.length,
    agentCount: agents.size,
    clientCount: clients.size,
    agents: connectedAgents,
  });
});

app.post('/job', async (req, res) => {
  try {
    const job = await createJob(req.body || {});
    enqueueJob(job);

    return res.status(202).json({
      jobId: job.id,
      status: job.status,
      createdAt: job.createdAt,
    });
  } catch (err) {
    return res.status(400).json({ error: String(err.message || err) });
  }
});

app.get('/job/:id', (req, res) => {
  const job = jobs.get(req.params.id);
  if (!job) {
    return res.status(404).json({ error: 'Job not found' });
  }

  return res.json({
    jobId: job.id,
    status: job.status,
    createdAt: job.createdAt,
    startedAt: job.startedAt,
    completedAt: job.completedAt,
    exitCode: job.exitCode,
    assignedAgentId: job.assignedAgentId,
    gpuRequired: job.gpuRequired,
    ramGb: job.ramGb,
    cpuCores: job.cpuCores,
    logCount: job.logs.length,
    resultAvailable: Boolean(job.resultZip),
  });
});

app.get('/job/:id/logs', (req, res) => {
  const job = jobs.get(req.params.id);
  if (!job) {
    return res.status(404).json({ error: 'Job not found' });
  }

  const from = Math.max(0, Number(req.query.from || 0));
  const logs = job.logs.slice(from);

  return res.json({
    jobId: job.id,
    status: job.status,
    exitCode: job.exitCode,
    nextFrom: from + logs.length,
    logs,
  });
});

app.get('/job/:id/result', (req, res) => {
  const job = jobs.get(req.params.id);
  if (!job) {
    return res.status(404).json({ error: 'Job not found' });
  }
  if (!job.resultZip) {
    return res.status(404).json({ error: 'Result not available' });
  }
  return res.json({ jobId: job.id, resultZip: job.resultZip });
});

io.on('connection', (socket) => {
  const role = socket.handshake.query.role;

  if (role === 'agent') {
    agents.set(socket.id, {
      socketId: socket.id,
      hostname: 'unknown',
      capabilities: {
        gpu: false,
        ram_gb: 0,
        cpu_cores: 0,
      },
      busy: false,
      currentJobId: null,
      lastHeartbeat: Date.now(),
    });

    console.log(`[coordinator] Agent connected: ${socket.id}`);

    socket.on('register_agent', (payload = {}) => {
      const agent = agents.get(socket.id);
      if (!agent) {
        return;
      }
      agent.hostname = typeof payload.hostname === 'string' ? payload.hostname : 'unknown';
      agent.capabilities = payload.capabilities || agent.capabilities;
      agent.lastHeartbeat = Date.now();
      console.log(`[coordinator] Agent registered: ${socket.id}`, payload);
      assignJobs();
    });

    socket.on('agent_heartbeat', () => {
      const agent = agents.get(socket.id);
      if (agent) {
        agent.lastHeartbeat = Date.now();
      }
    });

    socket.on('job_log', (payload = {}) => {
      const { jobId } = payload;
      if (typeof jobId !== 'string') {
        return;
      }

      const job = jobs.get(jobId);
      if (!job) {
        return;
      }

      const logEntry = {
        index: job.logs.length,
        stream: payload.stream === 'stderr' ? 'stderr' : 'stdout',
        line: typeof payload.line === 'string' ? payload.line : String(payload.line ?? ''),
        ts: new Date().toISOString(),
      };

      job.logs.push(logEntry);
      emitToOwner(job, 'job_log', { jobId, ...logEntry });
    });

    socket.on('job_complete', (payload = {}) => {
      const { jobId } = payload;
      if (typeof jobId !== 'string') {
        return;
      }

      const job = jobs.get(jobId);
      if (!job) {
        return;
      }

      const agent = agents.get(socket.id);
      if (agent) {
        agent.busy = false;
        agent.currentJobId = null;
        agent.lastHeartbeat = Date.now();
      }

      job.exitCode = Number.isFinite(Number(payload.exitCode)) ? Number(payload.exitCode) : 1;
      job.status = typeof payload.status === 'string' ? payload.status : (job.exitCode === 0 ? 'completed' : 'failed');
      job.completedAt = new Date().toISOString();
      job.resultZip = typeof payload.resultZip === 'string' ? payload.resultZip : null;

      emitToOwner(job, 'job_complete', {
        jobId: job.id,
        status: job.status,
        exitCode: job.exitCode,
        completedAt: job.completedAt,
        resultZip: job.resultZip,
      });

      console.log(`[coordinator] Job ${job.id} finished with exit code ${job.exitCode}`);
      assignJobs();
    });

    socket.on('disconnect', () => {
      const agent = agents.get(socket.id);
      if (agent && agent.busy && agent.currentJobId) {
        const job = jobs.get(agent.currentJobId);
        if (job && job.status === 'running') {
          job.status = 'failed';
          job.exitCode = 1;
          job.completedAt = new Date().toISOString();
          const logEntry = {
            index: job.logs.length,
            stream: 'stderr',
            line: '[coordinator] Agent disconnected before completion',
            ts: new Date().toISOString(),
          };
          job.logs.push(logEntry);
          emitToOwner(job, 'job_log', { jobId: job.id, ...logEntry });
          emitToOwner(job, 'job_complete', {
            jobId: job.id,
            status: job.status,
            exitCode: job.exitCode,
            completedAt: job.completedAt,
          });
        }
      }

      agents.delete(socket.id);
      console.log(`[coordinator] Agent disconnected: ${socket.id}`);
    });

    return;
  }

  if (role === 'client') {
    clients.add(socket.id);
    console.log(`[coordinator] Client connected: ${socket.id}`);

    socket.on('disconnect', () => {
      clients.delete(socket.id);
      console.log(`[coordinator] Client disconnected: ${socket.id}`);
    });
    return;
  }

  socket.emit('error_message', { message: 'Unsupported websocket role. Use role=agent or role=client.' });
  socket.disconnect(true);
});

setInterval(() => {
  const now = Date.now();
  for (const [socketId, agent] of agents.entries()) {
    if (now - agent.lastHeartbeat <= AGENT_HEARTBEAT_TIMEOUT_MS) {
      continue;
    }
    console.warn(`[coordinator] Removing stale agent ${socketId}`);
    agents.delete(socketId);
  }
  assignJobs();
}, 5000);

server.listen(PORT, () => {
  console.log(`[coordinator] Listening on http://0.0.0.0:${PORT}`);
});
