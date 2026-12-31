import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { Worker, MessageChannel, receiveMessageOnPort } from 'node:worker_threads';
import { runMigrations } from './migrate.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const repoRoot = path.resolve(__dirname, '../../..');

const POSTGRES_BOOLEAN_COLS = new Set([
  'is_active',
  'is_slot_busy',
  'is_successful',
  'is_merchant_enabled',
  'is_phone_verified'
]);

/**
 * Checks if core tables exist and executes migrations if not yet initialized.
 * @param {Database} db
 */
export function ensureDatabaseInitialized(db) {
  try {
    if (db.dialect === 'postgres') {
      const row = db.queryOne(
        "SELECT count(*) as count FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'merchants'"
      );
      if (!row || Number(row.count) === 0) {
        return runMigrations(db);
      }
      return;
    }
    const row = db.queryOne("SELECT count(*) as count FROM sqlite_master WHERE type='table' AND name='merchants'");
    if (!row || Number(row.count) === 0) {
      return runMigrations(db);
    }
  } catch {
    return runMigrations(db);
  }
}

export class DatabaseBusyError extends Error {
  constructor(message = 'Database lock contention timeout after bounded retries', originalError = null) {
    super(message);
    this.name = 'DatabaseBusyError';
    this.code = 'DATABASE_BUSY';
    this.isRetryable = true;
    this.originalError = originalError;
  }
}

export function isRetryableSqliteError(err) {
  if (!err) return false;
  const msg = (err.message || '').toLowerCase();
  const code = (err.code || '').toUpperCase();
  return (
    msg.includes('database is locked') ||
    msg.includes('busy') ||
    code === 'SQLITE_BUSY' ||
    code === 'SQLITE_LOCKED'
  );
}

/**
 * Translates SQLite-style SQL and parameters to PostgreSQL ($1, $2, booleans, NOW()).
 * @param {string} sql
 * @param {any[]} [params=[]]
 * @returns {{ sql: string, params: any[] }}
 */
export function normalizeSqlForPostgres(sql, params = []) {
  const nextParams = Array.isArray(params) ? [...params] : [];
  let out = sql
    .replace(/datetime\(\s*'now'\s*,\s*'(-?\d+\s+\w+)'\s*\)/gi, "(NOW() + INTERVAL '$1')")
    .replace(/datetime\(\s*'now'\s*\)/gi, 'NOW()')
    .replace(/\b(is_active|is_slot_busy|is_successful|is_merchant_enabled|is_phone_verified)\s*=\s*1\b/gi, '$1 = true')
    .replace(/\b(is_active|is_slot_busy|is_successful|is_merchant_enabled|is_phone_verified)\s*=\s*0\b/gi, '$1 = false');

  // Map ? placeholders outside single-quoted string literals to $1, $2, ...
  let paramIdx = 0;
  let inSingleQuote = false;
  let mapped = '';
  const placeholderPositions = [];
  for (let i = 0; i < out.length; i++) {
    const ch = out[i];
    if (ch === "'") {
      if (inSingleQuote && out[i + 1] === "'") {
        mapped += "''";
        i++;
        continue;
      }
      inSingleQuote = !inSingleQuote;
      mapped += ch;
    } else if (ch === '?' && !inSingleQuote) {
      paramIdx++;
      placeholderPositions.push({ paramIndex: paramIdx - 1, charIndex: i });
      mapped += `$${paramIdx}`;
    } else {
      mapped += ch;
    }
  }
  out = mapped;

  // Coerce 0/1 integer params bound to PostgreSQL BOOLEAN columns.
  const insertMatch = /INSERT\s+INTO\s+\w+\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)/i.exec(out);
  if (insertMatch) {
    const cols = insertMatch[1].split(',').map(c => c.trim().toLowerCase());
    const vals = insertMatch[2].split(',').map(v => v.trim());
    cols.forEach((col, idx) => {
      if (!POSTGRES_BOOLEAN_COLS.has(col) || idx >= vals.length) return;
      const v = vals[idx];
      const dollar = /^\$(\d+)$/.exec(v);
      if (dollar) {
        const pIdx = Number(dollar[1]) - 1;
        if (pIdx >= 0 && pIdx < nextParams.length && (nextParams[pIdx] === 0 || nextParams[pIdx] === 1)) {
          nextParams[pIdx] = nextParams[pIdx] === 1;
        }
      } else if (v === '1' || v === '0') {
        vals[idx] = v === '1' ? 'true' : 'false';
      }
    });
    const rebuiltValues = vals.join(', ');
    out = out.replace(insertMatch[0], out.slice(insertMatch.index, insertMatch.index + insertMatch[0].length).replace(insertMatch[2], rebuiltValues));
  }

  const assignRegex = /\b(is_active|is_slot_busy|is_successful|is_merchant_enabled|is_phone_verified)\s*=\s*\$(\d+)/gi;
  let m;
  while ((m = assignRegex.exec(out)) !== null) {
    const pIdx = Number(m[2]) - 1;
    if (pIdx >= 0 && pIdx < nextParams.length && (nextParams[pIdx] === 0 || nextParams[pIdx] === 1)) {
      nextParams[pIdx] = nextParams[pIdx] === 1;
    }
  }

  return { sql: out, params: nextParams };
}

class SyncPostgresBridge {
  constructor(connectionString) {
    this.worker = new Worker(new URL('./pg-worker.js', import.meta.url), {
      workerData: { connectionString }
    });
    this.worker.unref();
  }

  call(payload) {
    const { port1, port2 } = new MessageChannel();
    const signalBuffer = new SharedArrayBuffer(4);
    const ctrl = new Int32Array(signalBuffer);
    this.worker.postMessage({ ...payload, replyPort: port2, signalBuffer }, [port2]);
    Atomics.wait(ctrl, 0, 0);
    const msg = receiveMessageOnPort(port1);
    port1.close();
    const res = msg?.message;
    if (!res) {
      throw new Error('PostgreSQL worker returned an empty response');
    }
    if (!res.ok) {
      const err = new Error(res.error?.message || 'PostgreSQL query failed');
      if (res.error?.code) err.code = res.error.code;
      if (res.error?.detail) err.detail = res.error.detail;
      if (res.error?.constraint) err.constraint = res.error.constraint;
      throw err;
    }
    return res.data;
  }

  close() {
    try {
      this.call({ op: 'close' });
    } finally {
      this.worker.terminate();
    }
  }
}

/**
 * Universal Database Client for YOUPI PG.
 * Supports PostgreSQL (via DATABASE_URL) for production/serverless deployments
 * and native node:sqlite for zero-dependency local operation, both with full ACID transactions.
 */
export class Database {
  /**
   * @param {{ dbPath?: string, inMemory?: boolean, autoMigrate?: boolean, databaseUrl?: string, dialect?: 'sqlite' | 'postgres' }} [options={}]
   */
  constructor(options = {}) {
    const envDbUrl = (process.env.DATABASE_URL || '').trim();
    const useSqliteFallback = process.env.USE_SQLITE_FALLBACK === 'true';
    const resolvedPgUrl = options.databaseUrl || (!options.inMemory && !options.dbPath && !useSqliteFallback && envDbUrl ? envDbUrl : '');

    if (options.dialect === 'postgres' || resolvedPgUrl) {
      if (!resolvedPgUrl) {
        throw new Error('DATABASE_URL is required when dialect is postgres');
      }
      this.dialect = 'postgres';
      this.pg = new SyncPostgresBridge(resolvedPgUrl);
      this.db = null;
      if (options.autoMigrate !== false) {
        ensureDatabaseInitialized(this);
      }
      return;
    }

    this.dialect = 'sqlite';
    if (options.inMemory) {
      this.db = new DatabaseSync(':memory:');
    } else {
      let dbPath;
      if (options.dbPath) {
        dbPath = path.isAbsolute(options.dbPath)
          ? options.dbPath
          : path.resolve(process.cwd(), options.dbPath);
      } else if (process.env.SQLITE_DB_PATH) {
        dbPath = path.isAbsolute(process.env.SQLITE_DB_PATH)
          ? process.env.SQLITE_DB_PATH
          : path.resolve(repoRoot, process.env.SQLITE_DB_PATH);
      } else if (process.env.VERCEL === '1') {
        dbPath = path.join(os.tmpdir(), 'youpi_pg.sqlite');
        console.warn('[db] DATABASE_URL is not set on Vercel; falling back to ephemeral /tmp/youpi_pg.sqlite. Configure DATABASE_URL for persistent production storage.');
      } else {
        dbPath = path.resolve(repoRoot, 'data/youpi_pg.sqlite');
      }
      const dir = path.dirname(dbPath);
      if (!fs.existsSync(dir)) {
        fs.mkdirSync(dir, { recursive: true });
      }
      this.db = new DatabaseSync(dbPath);
    }

    // Enable foreign keys, busy timeout, and WAL mode for maximum concurrency and integrity
    this.db.exec('PRAGMA foreign_keys = ON;');
    this.db.exec('PRAGMA busy_timeout = 5000;');
    try {
      this.db.exec('PRAGMA journal_mode = WAL;');
    } catch {}

    // Auto-initialize SQLite on first boot if core tables do not exist
    if (!options.inMemory && options.autoMigrate !== false) {
      ensureDatabaseInitialized(this);
    }
  }

  /**
   * Normalizes parameter markers from PostgreSQL style ($1, $2) to SQLite style (?, ?).
   * @param {string} sql
   * @returns {string}
   */
  normalizeSql(sql) {
    return sql.replace(/\$\d+/g, '?');
  }

  /**
   * Executes a statement (INSERT, UPDATE, DELETE, DDL).
   * @param {string} sql
   * @param {any[]} [params=[]]
   * @returns {{ changes: number, lastInsertRowid: number | bigint }}
   */
  execute(sql, params = []) {
    if (this.dialect === 'postgres') {
      const norm = normalizeSqlForPostgres(sql, params);
      return this.pg.call({ op: 'execute', sql: norm.sql, params: norm.params });
    }
    const normalized = this.normalizeSql(sql);
    const stmt = this.db.prepare(normalized);
    return stmt.run(...params);
  }

  run(sql, params = []) {
    return this.execute(sql, params);
  }

  /**
   * Queries multiple rows.
   * @param {string} sql
   * @param {any[]} [params=[]]
   * @returns {any[]}
   */
  query(sql, params = []) {
    if (this.dialect === 'postgres') {
      const norm = normalizeSqlForPostgres(sql, params);
      return this.pg.call({ op: 'query', sql: norm.sql, params: norm.params });
    }
    const normalized = this.normalizeSql(sql);
    const stmt = this.db.prepare(normalized);
    return stmt.all(...params);
  }

  /**
   * Queries a single row.
   * @param {string} sql
   * @param {any[]} [params=[]]
   * @returns {any | null}
   */
  queryOne(sql, params = []) {
    if (this.dialect === 'postgres') {
      const norm = normalizeSqlForPostgres(sql, params);
      return this.pg.call({ op: 'queryOne', sql: norm.sql, params: norm.params });
    }
    const normalized = this.normalizeSql(sql);
    const stmt = this.db.prepare(normalized);
    const res = stmt.get(...params);
    return res !== undefined ? res : null;
  }

  /**
   * Executes a batch of DDL or SQL statements.
   * @param {string} sql
   */
  exec(sql) {
    if (this.dialect === 'postgres') {
      return this.pg.call({ op: 'exec', sql });
    }
    this.db.exec(sql);
  }


  /**
   * Executes a callback within an ACID database transaction.
   * Automatically rolls back on exception.
   * Defaults to BEGIN IMMEDIATE to acquire write intent upfront and avoid lock upgrade deadlocks.
   * @template T
   * @param {() => T} callback
   * @param {{ mode?: 'DEFERRED' | 'IMMEDIATE' | 'EXCLUSIVE' }} [options={}]
   * @returns {T}
   */
  transaction(callback, options = {}) {
    const mode = options.mode || 'IMMEDIATE';
    const isNested = (this._transactionDepth || 0) > 0;
    const nextDepth = (this._transactionDepth || 0) + 1;
    const savepointName = `sp_${nextDepth}`;

    if (this.dialect === 'postgres') {
      if (isNested) {
        this.pg.call({ op: 'savepoint', savepoint: savepointName });
      } else {
        this.pg.call({ op: 'begin' });
      }
      this._transactionDepth = nextDepth;
      try {
        const result = callback();
        if (isNested) {
          this.pg.call({ op: 'release', savepoint: savepointName });
        } else {
          this.pg.call({ op: 'commit' });
        }
        return result;
      } catch (err) {
        try {
          if (isNested) {
            this.pg.call({ op: 'rollbackTo', savepoint: savepointName });
          } else {
            this.pg.call({ op: 'rollback' });
          }
        } catch {}
        throw err;
      } finally {
        this._transactionDepth--;
      }
    }

    if (isNested) {
      this.db.exec(`SAVEPOINT ${savepointName};`);
    } else {
      this.db.exec(`BEGIN ${mode} TRANSACTION;`);
    }
    // A rejected BEGIN or SAVEPOINT must not leave a phantom nested transaction.
    this._transactionDepth = nextDepth;

    try {
      const result = callback();
      if (isNested) {
        this.db.exec(`RELEASE SAVEPOINT ${savepointName};`);
      } else {
        this.db.exec('COMMIT;');
      }
      return result;
    } catch (err) {
      try {
        if (isNested) {
          this.db.exec(`ROLLBACK TO SAVEPOINT ${savepointName};`);
        } else {
          this.db.exec('ROLLBACK;');
        }
      } catch {
        // Ignore rollback error if already rolled back
      }
      throw err;
    } finally {
      this._transactionDepth--;
    }
  }

  /**
   * Executes a database operation with bounded retries and exponential backoff on retryable lock contention.
   * @template T
   * @param {() => T} operation
   * @param {number} [maxRetries=3]
   * @param {number} [baseDelayMs=50]
   * @returns {T}
   */
  withRetry(operation, maxRetries = 3, baseDelayMs = 50) {
    let attempt = 0;
    while (true) {
      try {
        return operation();
      } catch (err) {
        attempt++;
        if (attempt > maxRetries || !isRetryableSqliteError(err)) {
          if (isRetryableSqliteError(err)) {
            throw new DatabaseBusyError(`Database lock contention after ${attempt} retry attempt(s): ${err.message}`, err);
          }
          throw err;
        }
        const delay = Math.min(baseDelayMs * Math.pow(2, attempt - 1), 500) + Math.floor(Math.random() * 20);
        const end = Date.now() + delay;
        while (Date.now() < end) {}
      }
    }
  }

  /**
   * Closes the database connection.
   */
  close() {
    if (this.dialect === 'postgres' && this.pg) {
      this.pg.close();
      return;
    }
    this.db.close();
  }
}

let defaultDbInstance = null;

/**
 * Returns the singleton database instance.
 * @param {{ dbPath?: string, inMemory?: boolean }} [options={}]
 * @returns {Database}
 */
export function getDatabase(options = {}) {
  if (!defaultDbInstance) {
    defaultDbInstance = new Database(options);
    ensureDatabaseInitialized(defaultDbInstance);
  }
  return defaultDbInstance;
}
