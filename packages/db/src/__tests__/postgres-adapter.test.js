import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { normalizeSqlForPostgres } from '../database.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, '../../../..');

describe('PostgreSQL Adapter & Vercel Readiness', () => {
  test('normalizeSqlForPostgres converts ? placeholders to $1, $2 while ignoring string literals', () => {
    const { sql, params } = normalizeSqlForPostgres(
      "SELECT * FROM merchants WHERE slug = ? AND note = 'why?' AND id = ?",
      ['demo-store', '123']
    );
    assert.equal(sql, "SELECT * FROM merchants WHERE slug = $1 AND note = 'why?' AND id = $2");
    assert.deepEqual(params, ['demo-store', '123']);
  });

  test('normalizeSqlForPostgres translates datetime(now) and boolean integer literals', () => {
    const { sql } = normalizeSqlForPostgres(
      "SELECT * FROM android_devices WHERE is_active = 1 AND last_heartbeat_at >= datetime('now', '-5 minutes') AND updated_at <= datetime('now')"
    );
    assert.equal(
      sql,
      "SELECT * FROM android_devices WHERE is_active = true AND last_heartbeat_at >= (NOW() + INTERVAL '-5 minutes') AND updated_at <= NOW()"
    );
  });

  test('normalizeSqlForPostgres coerces 0/1 params on boolean columns in INSERT and UPDATE', () => {
    const ins = normalizeSqlForPostgres(
      'INSERT INTO payment_receiving_accounts (id, is_merchant_enabled, is_active, is_slot_busy) VALUES (?, ?, ?, ?)',
      ['acc-1', 1, 1, 0]
    );
    assert.equal(ins.sql, 'INSERT INTO payment_receiving_accounts (id, is_merchant_enabled, is_active, is_slot_busy) VALUES ($1, $2, $3, $4)');
    assert.deepEqual(ins.params, ['acc-1', true, true, false]);

    const upd = normalizeSqlForPostgres(
      'UPDATE customer_sessions SET is_active = ?, updated_at = ? WHERE token = ?',
      [0, '2026-01-01T00:00:00Z', 'tok']
    );
    assert.equal(upd.sql, 'UPDATE customer_sessions SET is_active = $1, updated_at = $2 WHERE token = $3');
    assert.deepEqual(upd.params, [false, '2026-01-01T00:00:00Z', 'tok']);
  });

  test('schema.sql contains valid PostgreSQL trigger syntax without SQLite BEGIN/INSERT OR IGNORE', () => {
    const schema = fs.readFileSync(path.join(__dirname, '..', 'schema.sql'), 'utf8');
    assert.equal(schema.includes('INSERT OR IGNORE'), false);
    assert.equal(schema.includes("strftime('%Y-%m-%dT%H:%M:%fZ'"), false);
    assert.ok(schema.includes('RETURNS TRIGGER AS $$'));
    assert.ok(schema.includes('ON CONFLICT (payment_id, event_type) DO NOTHING'));
  });

  test('vercel.json defines all 8 services with existing entrypoints and valid rewrite targets', () => {
    const vercelConfig = JSON.parse(fs.readFileSync(path.join(repoRoot, 'vercel.json'), 'utf8'));
    const serviceNames = Object.keys(vercelConfig.services || {});
    assert.equal(serviceNames.length, 8);

    for (const [name, cfg] of Object.entries(vercelConfig.services)) {
      const entry = path.join(repoRoot, cfg.root, cfg.entrypoint);
      assert.ok(fs.existsSync(entry), `Missing Vercel entrypoint for ${name}: ${entry}`);
    }

    for (const rw of vercelConfig.rewrites || []) {
      const targetService = rw.destination?.service;
      assert.ok(serviceNames.includes(targetService), `Rewrite ${rw.source} targets unknown service: ${targetService}`);
    }
  });
});
