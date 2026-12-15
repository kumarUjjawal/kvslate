// Run through the published LunaTV container's HTTP API using only local fixture data.
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';

const phase = process.argv[2];
const username = 'pilot-viewer';
const password = process.env.LUNA_PILOT_VIEWER_PASSWORD || 'pilot-viewer-ephemeral';
const key = 'local+qualification';
const singleFavorite = 'favorites?' + new URLSearchParams({ key });
const favorite = {
  title: 'Qualification fixture',
  source_name: 'Local',
  save_time: 1780000000000,
};
const record = { ...favorite, index: 1, play_time: 30, total_time: 60 };
const seedHistory = Array.from({ length: 20 }, (_, i) => 'Local query ' + (24 - i));
const observations = [];

function client() {
  let cookie;
  return async (path, { method = 'GET', body, status = 200 } = {}) => {
    const start = performance.now();
    const response = await fetch('http://127.0.0.1:3000/api/' + path, {
      method,
      body: body === undefined ? undefined : JSON.stringify(body),
      headers: {
        'Content-Type': 'application/json',
        ...(cookie ? { Cookie: cookie } : {}),
      },
      signal: AbortSignal.timeout(15000),
      redirect: 'manual',
    });
    const text = await response.text();
    observations.push({ method, path, status: response.status, elapsed_ms: performance.now() - start });
    assert.equal(response.status, status, method + ' ' + path);
    const header = response.headers.get('set-cookie');
    if (header) cookie = header.split(';', 1)[0];
    return response.headers.get('content-type')?.includes('application/json') ? JSON.parse(text) : text;
  };
}

const post = (request, path, body, status) => request(path, { method: 'POST', body, status });
const remove = (request, path) => request(path, { method: 'DELETE' });

async function checkState(request, expectedRecord, history) {
  assert.deepEqual(await request('favorites'), { [key]: favorite });
  assert.deepEqual(await request(singleFavorite), favorite);
  assert.deepEqual(await request('playrecords'), { [key]: expectedRecord });
  assert.deepEqual(await request('searchhistory'), history);
}

async function measure() {
  const clients = await Promise.all(Array.from({ length: 4 }, async () => {
    const request = client();
    assert.deepEqual(await post(request, 'login', { username, password }), { ok: true });
    return request;
  }));
  const first = observations.length;
  await Promise.all(clients.map(async (request, index) => {
    const own = 'local+pilot-load-' + index;
    for (let round = 0; round < 40; round++) {
      assert.deepEqual(await request(singleFavorite), favorite);
      const progress = { ...record, play_time: round + 1 };
      assert.deepEqual(await post(request, 'playrecords', {
        key: own, record: progress,
      }), { success: true });
      assert.deepEqual((await request('playrecords'))[own], progress);
    }
  }));
  const measured = observations.slice(first);
  function p99(method) {
    const values = measured.filter(item => item.method === method)
      .map(item => item.elapsed_ms).sort((left, right) => left - right);
    return values[Math.ceil(0.99 * values.length) - 1];
  }
  await Promise.all(clients.map(async (request, index) => {
    const own = 'local+pilot-load-' + index;
    assert.deepEqual(await remove(request, 'playrecords?' + new URLSearchParams({ key: own })), {
      success: true,
    });
  }));
  return { requests: measured.length, read_p99_ms: p99('GET'), write_p99_ms: p99('POST') };
}

try {
  assert.ok(['seed', 'verify', 'exercise', 'verify-updated', 'measure'].includes(phase), phase);
  const viewer = client();
  if (phase === 'seed') {
    const owner = client();
    assert.deepEqual(await post(owner, 'login', {
      username: process.env.USERNAME,
      password: process.env.PASSWORD,
    }), { ok: true });
    assert.deepEqual(await post(owner, 'admin/user', {
      action: 'add', targetUsername: username, targetPassword: password,
    }), { ok: true });
  }
  // Use a fresh session every time, including after the writer restarts.
  await viewer('favorites', { status: 401 });
  await post(viewer, 'login', { username, password: 'wrong-pilot-password' }, 401);
  assert.deepEqual(await post(viewer, 'login', { username, password }), { ok: true });

  if (phase === 'seed') {
    assert.deepEqual(await viewer('favorites'), {});
    assert.deepEqual(await post(viewer, 'favorites', { key, favorite }), { success: true });
    assert.deepEqual(await post(viewer, 'playrecords', { key, record }), { success: true });
    for (let i = 0; i < 25; i++) {
      await post(viewer, 'searchhistory', { keyword: 'Local query ' + i });
    }
  }
  const updatedRecord = { ...record, play_time: 45 };
  const updatedHistory = [seedHistory[4], ...seedHistory.filter((_, i) => i !== 4 && i !== 1)];
  if (phase === 'exercise') {
    await checkState(viewer, record, seedHistory);
    assert.deepEqual(await remove(viewer, singleFavorite), { success: true });
    assert.equal(await viewer(singleFavorite), null);
    assert.deepEqual(await post(viewer, 'favorites', { key, favorite }), { success: true });
    assert.deepEqual(await post(viewer, 'playrecords', { key, record: updatedRecord }), { success: true });
    await post(viewer, 'searchhistory', { keyword: seedHistory[4] });
    await remove(viewer, 'searchhistory?' + new URLSearchParams({ keyword: seedHistory[1] }));
  }
  const updated = phase === 'exercise' || phase === 'verify-updated';
  await checkState(viewer, updated ? updatedRecord : record, updated ? updatedHistory : seedHistory);
  const load = phase === 'measure' ? await measure() : undefined;
  console.log(JSON.stringify({ phase, result: 'pass', observations, load }));
} catch (error) {
  console.error(JSON.stringify({ phase, result: 'fail', observations, error: String(error) }));
  process.exitCode = 1;
}
