import { parentPort, workerData } from 'node:worker_threads';
import pg from 'pg';

const { Pool, types } = pg;

// Normalize PostgreSQL wire types to match SQLite/JS expectations across repositories.
types.setTypeParser(20, (val) => (val === null ? null : Number(val))); // INT8 / BIGINT / COUNT(*)
types.setTypeParser(1184, (val) => (val === null ? null : new Date(val).toISOString())); // TIMESTAMPTZ
types.setTypeParser(1114, (val) => (val === null ? null : new Date(`${val}Z`).toISOString())); // TIMESTAMP

function resolveSslOption(connectionString) {
  if (process.env.PGSSLMODE === 'disable') return false;
  try {
    const u = new URL(connectionString);
    const host = (u.hostname || '').toLowerCase();
    const sslMode = u.searchParams.get('sslmode');
    if (sslMode === 'disable') return false;
    if (sslMode === 'require' || sslMode === 'verify-ca' || sslMode === 'verify-full') {
      return { rejectUnauthorized: false };
    }
    if (host === 'localhost' || host === '127.0.0.1' || host === '::1') {
      return false;
    }
    return { rejectUnauthorized: false };
  } catch {
    return process.env.VERCEL === '1' ? { rejectUnauthorized: false } : false;
  }
}

const pool = new Pool({
  connectionString: workerData.connectionString,
  max: Number(process.env.PG_POOL_MAX || (process.env.VERCEL === '1' ? 3 : 10)),
  idleTimeoutMillis: 15000,
  connectionTimeoutMillis: 10000,
  ssl: resolveSslOption(workerData.connectionString)
});

let txClient = null;

function sanitizeIdentifier(name) {
  if (!/^[a-zA-Z0-9_]+$/.test(name || '')) {
    throw new Error(`Invalid SQL savepoint identifier: ${name}`);
  }
  return name;
}

async function handleRequest(msg) {
  const { op, sql, params = [], savepoint } = msg;
  const target = txClient || pool;

  switch (op) {
    case 'query': {
      const res = await target.query(sql, params);
      return { ok: true, data: res.rows };
    }
    case 'queryOne': {
      const res = await target.query(sql, params);
      return { ok: true, data: res.rows[0] ?? null };
    }
    case 'execute': {
      const res = await target.query(sql, params);
      return { ok: true, data: { changes: res.rowCount ?? 0, lastInsertRowid: 0 } };
    }
    case 'exec': {
      await target.query(sql);
      return { ok: true, data: null };
    }
    case 'begin': {
      if (!txClient) {
        txClient = await pool.connect();
        await txClient.query('BEGIN');
      }
      return { ok: true, data: null };
    }
    case 'commit': {
      if (txClient) {
        try {
          await txClient.query('COMMIT');
        } finally {
          txClient.release();
          txClient = null;
        }
      }
      return { ok: true, data: null };
    }
    case 'rollback': {
      if (txClient) {
        try {
          await txClient.query('ROLLBACK');
        } finally {
          txClient.release();
          txClient = null;
        }
      }
      return { ok: true, data: null };
    }
    case 'savepoint': {
      const name = sanitizeIdentifier(savepoint);
      if (txClient) await txClient.query(`SAVEPOINT ${name}`);
      return { ok: true, data: null };
    }
    case 'release': {
      const name = sanitizeIdentifier(savepoint);
      if (txClient) await txClient.query(`RELEASE SAVEPOINT ${name}`);
      return { ok: true, data: null };
    }
    case 'rollbackTo': {
      const name = sanitizeIdentifier(savepoint);
      if (txClient) await txClient.query(`ROLLBACK TO SAVEPOINT ${name}`);
      return { ok: true, data: null };
    }
    case 'close': {
      if (txClient) {
        try { txClient.release(); } catch {}
        txClient = null;
      }
      await pool.end();
      return { ok: true, data: null };
    }
    default:
      throw new Error(`Unsupported pg-worker op: ${op}`);
  }
}

parentPort.on('message', async (msg) => {
  const { replyPort, signalBuffer, ...payload } = msg;
  const ctrl = new Int32Array(signalBuffer);
  let response;
  try {
    response = await handleRequest(payload);
  } catch (err) {
    response = {
      ok: false,
      error: {
        message: err?.message || String(err),
        code: err?.code,
        detail: err?.detail,
        constraint: err?.constraint
      }
    };
  }
  replyPort.postMessage(response);
  replyPort.close();
  Atomics.store(ctrl, 0, 1);
  Atomics.notify(ctrl, 0);
});
