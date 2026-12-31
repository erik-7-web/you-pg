import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import { isInternalServiceRequest, getInternalServiceToken, resolveSecret } from '../secrets.js';

describe('Vercel Secrets & Internal Service Auth', () => {
  test('isInternalServiceRequest requires loopback outside Vercel', () => {
    const prevVercel = process.env.VERCEL;
    const prevToken = process.env.INTERNAL_SERVICE_TOKEN;
    try {
      delete process.env.VERCEL;
      process.env.INTERNAL_SERVICE_TOKEN = 'test-internal-secret-123';
      const token = getInternalServiceToken();

      assert.equal(
        isInternalServiceRequest({
          socket: { remoteAddress: '10.0.0.5' },
          headers: { authorization: `Bearer ${token}` }
        }),
        false
      );
      assert.equal(
        isInternalServiceRequest({
          socket: { remoteAddress: '127.0.0.1' },
          headers: { authorization: `Bearer ${token}` }
        }),
        true
      );
    } finally {
      if (prevVercel === undefined) delete process.env.VERCEL;
      else process.env.VERCEL = prevVercel;
      if (prevToken === undefined) delete process.env.INTERNAL_SERVICE_TOKEN;
      else process.env.INTERNAL_SERVICE_TOKEN = prevToken;
    }
  });

  test('isInternalServiceRequest accepts valid INTERNAL_SERVICE_TOKEN on Vercel across service boundaries', () => {
    const prevVercel = process.env.VERCEL;
    const prevToken = process.env.INTERNAL_SERVICE_TOKEN;
    try {
      process.env.VERCEL = '1';
      process.env.INTERNAL_SERVICE_TOKEN = 'vercel-shared-internal-token-xyz';

      assert.equal(
        isInternalServiceRequest({
          socket: { remoteAddress: '76.76.21.21' },
          headers: { authorization: 'Bearer vercel-shared-internal-token-xyz' }
        }),
        true
      );
      assert.equal(
        isInternalServiceRequest({
          socket: { remoteAddress: '76.76.21.21' },
          headers: { authorization: 'Bearer wrong-token' }
        }),
        false
      );
    } finally {
      if (prevVercel === undefined) delete process.env.VERCEL;
      else process.env.VERCEL = prevVercel;
      if (prevToken === undefined) delete process.env.INTERNAL_SERVICE_TOKEN;
      else process.env.INTERNAL_SERVICE_TOKEN = prevToken;
    }
  });

  test('resolveSecret returns env var when set and never throws under VERCEL=1', () => {
    const prevVercel = process.env.VERCEL;
    const prevCustom = process.env.TEST_VERCEL_SECRET_KEY;
    try {
      process.env.VERCEL = '1';
      process.env.TEST_VERCEL_SECRET_KEY = 'explicit-secret-val';
      assert.equal(resolveSecret('test_vercel_secret_key', 'TEST_VERCEL_SECRET_KEY'), 'explicit-secret-val');
    } finally {
      if (prevVercel === undefined) delete process.env.VERCEL;
      else process.env.VERCEL = prevVercel;
      if (prevCustom === undefined) delete process.env.TEST_VERCEL_SECRET_KEY;
      else process.env.TEST_VERCEL_SECRET_KEY = prevCustom;
    }
  });
});
