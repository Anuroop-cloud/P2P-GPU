const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;

const app = express();
app.use(express.json({ limit: '5mb' }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
  },
});

const jobs = new Map();
const pendingQueue = [];
const idleAgents = new Set();
const agentState = new Map(); // socketId -> { busy: boolean, currentJobId: string | null }
const clientState = new Set();
let nextJobId = 1;

function generateJobId() {
  const id = `job-${nextJobId}`;
  nextJobId += 1;
  return id;
}

function getJob(jobId) {
  return jobs.get(jobId);
}

function enqueueJob(job) {
  jobs.set(job.id, job);
  pendingQueue.push(job.id);
}

function emitToJobOwner(job, eventName, payload) {
  if (!job || !job.ownerSocketId) {
    return;
  }
  io.to(job.ownerSocketId).emit(eventName, payload);
}

function assignJobs() {
  while (pendingQueue.length > 0 && idleAgents.size > 0) {
    const jobId = pendingQueue.shift();
    const job = getJob(jobId);

    if (!job || job.status !== 'queued') {
      continue;
    }

    const [agentSocketId] = idleAgents;
    idleAgents.delete(agentSocketId);

    const state = agentState.get(agentSocketId);
    if (!state) {
      continue;
    }

    state.busy = true;
    state.currentJobId = jobId;

    job.status = 'running';
    job.assignedAgentId = agentSocketId;
    job.startedAt = new Date().toISOString();

    emitToJobOwner(job, 'job_status', {
      jobId: job.id,
      status: job.status,
      assignedAgentId: job.assignedAgentId,
      startedAt: job.startedAt,
    });

    io.to(agentSocketId).emit('assign_job', {
      jobId: job.id,
      code: job.code,
      filename: job.filename,
    });

    console.log(`[coordinator] Assigned ${job.id} to agent ${agentSocketId}`);
  }
}

app.get('/health', (_req, res) => {
  res.json({
    ok: true,
    pendingJobs: pendingQueue.length,
    connectedAgents: agentState.size,
    idleAgents: idleAgents.size,
  });
});

app.post('/job', (req, res) => {
  const { code, filename } = req.body || {};

  if (typeof code !== 'string' || code.trim().length === 0) {
    return res.status(400).json({ error: 'Body must include non-empty string field: code' });
  }

  const job = {
    id: generateJobId(),
    filename: typeof filename === 'string' && filename.trim().length > 0 ? filename : 'received.py',
    code,
    status: 'queued',
    createdAt: new Date().toISOString(),
    startedAt: null,
    completedAt: null,
    ownerSocketId: null,
    assignedAgentId: null,
    exitCode: null,
    logs: [], // { index, stream, line, ts }
  };

  enqueueJob(job);
  assignJobs();

  return res.status(202).json({
    jobId: job.id,
    status: job.status,
  });
});

app.get('/job/:jobId', (req, res) => {
  const job = getJob(req.params.jobId);

  if (!job) {
    return res.status(404).json({ error: 'Job not found' });
  }

  return res.json({
    jobId: job.id,
    status: job.status,
    createdAt: job.createdAt,
    startedAt: job.startedAt,
    completedAt: job.completedAt,
    ownerSocketId: job.ownerSocketId,
    exitCode: job.exitCode,
    assignedAgentId: job.assignedAgentId,
    totalLogs: job.logs.length,
  });
});

app.get('/job/:jobId/logs', (req, res) => {
  const job = getJob(req.params.jobId);

  if (!job) {
    return res.status(404).json({ error: 'Job not found' });
  }

  const fromRaw = req.query.from;
  const from = Number.isFinite(Number(fromRaw)) ? Math.max(0, Number(fromRaw)) : 0;
  const logs = job.logs.slice(from);

  return res.json({
    jobId: job.id,
    status: job.status,
    exitCode: job.exitCode,
    completed: job.status === 'completed' || job.status === 'failed',
    nextFrom: from + logs.length,
    logs,
  });
});

io.on('connection', (socket) => {
  const role = socket.handshake.query.role;

  if (role === 'agent') {
    agentState.set(socket.id, { busy: false, currentJobId: null });
    idleAgents.add(socket.id);

    console.log(`[coordinator] Agent connected: ${socket.id}`);
    assignJobs();

    socket.on('register_agent', (payload = {}) => {
      console.log(`[coordinator] Agent registered: ${socket.id}`, payload);
    });

    socket.on('job_log', (payload = {}) => {
      const { jobId, line, stream } = payload;

      if (typeof jobId !== 'string') {
        return;
      }

      const job = getJob(jobId);
      if (!job) {
        return;
      }

      const logEntry = {
        index: job.logs.length,
        stream: stream === 'stderr' ? 'stderr' : 'stdout',
        line: typeof line === 'string' ? line : String(line ?? ''),
        ts: new Date().toISOString(),
      };

      job.logs.push(logEntry);
      emitToJobOwner(job, 'job_log', { jobId, ...logEntry });
    });

    socket.on('job_complete', (payload = {}) => {
      const { jobId, exitCode } = payload;

      if (typeof jobId !== 'string') {
        return;
      }

      const job = getJob(jobId);
      if (!job) {
        return;
      }

      job.exitCode = Number.isInteger(exitCode) ? exitCode : Number(exitCode ?? 1);
      job.status = job.exitCode === 0 ? 'completed' : 'failed';
      job.completedAt = new Date().toISOString();

      const state = agentState.get(socket.id);
      if (state) {
        state.busy = false;
        state.currentJobId = null;
        idleAgents.add(socket.id);
      }

      emitToJobOwner(job, 'job_complete', {
        jobId: job.id,
        status: job.status,
        exitCode: job.exitCode,
        completedAt: job.completedAt,
      });

      console.log(`[coordinator] Job ${job.id} finished with exit code ${job.exitCode}`);
      assignJobs();
    });

    socket.on('disconnect', () => {
      const state = agentState.get(socket.id);

      if (state && state.busy && state.currentJobId) {
        const job = getJob(state.currentJobId);
        if (job && job.status === 'running') {
          job.status = 'failed';
          job.completedAt = new Date().toISOString();
          const logEntry = {
            index: job.logs.length,
            stream: 'stderr',
            line: '[coordinator] Agent disconnected before completion',
            ts: new Date().toISOString(),
          };
          job.logs.push(logEntry);

          emitToJobOwner(job, 'job_log', { jobId: job.id, ...logEntry });
          emitToJobOwner(job, 'job_complete', {
            jobId: job.id,
            status: job.status,
            exitCode: 1,
            completedAt: job.completedAt,
          });
        }
      }

      agentState.delete(socket.id);
      idleAgents.delete(socket.id);
      console.log(`[coordinator] Agent disconnected: ${socket.id}`);
    });

    return;
  }

  if (role === 'client') {
    clientState.add(socket.id);
    console.log(`[coordinator] Client connected: ${socket.id}`);

    socket.on('submit_job', (payload = {}, ack) => {
      const { code, filename } = payload || {};

      if (typeof code !== 'string' || code.trim().length === 0) {
        if (typeof ack === 'function') {
          ack({ ok: false, error: 'Payload must include non-empty string field: code' });
        }
        return;
      }

      const job = {
        id: generateJobId(),
        filename: typeof filename === 'string' && filename.trim().length > 0 ? filename : 'received.py',
        code,
        status: 'queued',
        createdAt: new Date().toISOString(),
        startedAt: null,
        completedAt: null,
        ownerSocketId: socket.id,
        assignedAgentId: null,
        exitCode: null,
        logs: [],
      };

      enqueueJob(job);
      assignJobs();

      const acceptedPayload = {
        ok: true,
        jobId: job.id,
        status: job.status,
        createdAt: job.createdAt,
      };

      if (typeof ack === 'function') {
        ack(acceptedPayload);
      }

      socket.emit('job_accepted', acceptedPayload);
    });

    socket.on('disconnect', () => {
      clientState.delete(socket.id);
      console.log(`[coordinator] Client disconnected: ${socket.id}`);
    });

    return;
  }

  socket.emit('error_message', { message: 'Unsupported websocket role. Use role=agent or role=client.' });
  socket.disconnect(true);
});

server.listen(PORT, () => {
  console.log(`[coordinator] Listening on http://0.0.0.0:${PORT}`);
});
