// Run from Core root with Node 22.18+ / Node 24:
// node --experimental-strip-types --test scripts/test-shipment-tracking-cache-v1.cjs
// Default suite is isolated: no database, carrier API or production connection.
// Optional actual PostgreSQL query test: set CACHE_V1_TEST_DATABASE_URL to a
// local disposable database named the1970_cache_test, with pg installed.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { createHash } = require('node:crypto');
const { join } = require('node:path');
const { isDeepStrictEqual } = require('node:util');
const { saveShipmentTrackingCache } = require('../src/shipment/shipment-tracking-cache.ts');

const originalFlag = process.env.SHIPMENT_TRACKING_CACHE_DEDUPE_ENABLED;
delete process.env.SHIPMENT_TRACKING_CACHE_DEDUPE_ENABLED;
const at = (minutes) => new Date(Date.UTC(2026, 11, 26, 0, minutes));
function input(minutes = 0, extra = {}) {
  return {
    shipmentId: 'test-shipment-1', carrier: 'GHN', trackingCode: 'TEST-GHN-1',
    payloadJson: { status: 'delivering', cod_amount: 200000, log: [{ status: 'picked', time: '2026-12-25T00:00:00Z' }] },
    normalizedJson: { shippingStatus: 'DELIVERING', codAmount: 200000, shippingFee: 30000, timeline: [{ status: 'PICKING', time: '2026-12-25T00:00:00Z' }] },
    fetchedAt: at(minutes), expiresAt: at(minutes + 12),
    ...extra,
  };
}

// Model the contract of the tagged SQL in an isolated map. This is not
// PostgreSQL itself; the optional test below exercises the actual statement.
function memoryDb() {
  const rows = new Map();
  const calls = [];
  let legacy = 0;
  const tx = {
    async $executeRaw(strings, ...params) {
      const sql = strings.join('?');
      assert.match(sql, /INSERT INTO "ShipmentTrackingCache"/);
      assert.match(sql, /ON CONFLICT \("id"\) DO UPDATE SET\s+"fetchedAt" = EXCLUDED\."fetchedAt",\s+"expiresAt" = EXCLUDED\."expiresAt"\s+WHERE "ShipmentTrackingCache"\."fetchedAt" < EXCLUDED\."fetchedAt"/);
      assert.doesNotMatch(sql, /DELETE|TRUNCATE|UPDATE\s+"ShipmentTimelineEvent"|UPDATE\s+"Order"|UPDATE\s+"Shipment"/i);
      assert.equal(params.length, 8);
      const [id, shipmentId, carrier, trackingCode, payload, normalized, fetchedAt, expiresAt] = params;
      assert.match(id, /^stc-v1-[a-f0-9]{64}$/);
      assert.equal(typeof fetchedAt, 'string');
      assert.ok(!sql.includes(trackingCode), 'tracking code must be an SQL parameter');
      calls.push({ sql, params });
      const previous = rows.get(id);
      if (!previous) {
        rows.set(id, { id, shipmentId, carrier, trackingCode,
          payloadJson: JSON.parse(payload), normalizedJson: JSON.parse(normalized), fetchedAt, expiresAt });
        return 1;
      }
      if (previous.fetchedAt < fetchedAt) {
        rows.set(id, { ...previous, fetchedAt, expiresAt });
        return 1;
      }
      return 0;
    },
    shipmentTrackingCache: {
      async create({ data }) {
        const id = 'legacy-' + (++legacy);
        rows.set(id, { id, ...data });
      },
    },
  };
  return { tx, rows, calls };
}
const only = (rows) => { assert.equal(rows.size, 1); return [...rows.values()][0]; };

test('100 identical GHN refreshes: one V1 row, all payload/history preserved', async () => {
  const { tx, rows, calls } = memoryDb();
  for (let m = 0; m < 100; m++) await saveShipmentTrackingCache(tx, input(m));
  const row = only(rows);
  assert.deepEqual(row.payloadJson, input().payloadJson);
  assert.deepEqual(row.normalizedJson, input().normalizedJson);
  assert.equal(row.fetchedAt, at(99).toISOString());
  assert.equal(row.expiresAt, at(111).toISOString());
  assert.equal(calls.length, 100);
});
test('existing legacy cache rows remain byte-for-byte untouched', async () => {
  const { tx, rows } = memoryDb();
  const legacy = { id: 'c-old-example', ...input(-30) };
  rows.set(legacy.id, structuredClone(legacy));
  const before = structuredClone(rows.get(legacy.id));
  await saveShipmentTrackingCache(tx, input());
  await saveShipmentTrackingCache(tx, input(15));
  assert.equal(rows.size, 2);
  assert.deepEqual(rows.get(legacy.id), before);
});
test('JSON object key ordering does not create duplicates; Date equals ISO', async () => {
  const { tx, rows } = memoryDb();
  await saveShipmentTrackingCache(tx, input(0, { payloadJson: { b: [1, 2], a: { y: 1, x: 2 } }, normalizedJson: { at: at(10), status: 'PICKING' } }));
  await saveShipmentTrackingCache(tx, input(1, { payloadJson: { a: { x: 2, y: 1 }, b: [1, 2] }, normalizedJson: { status: 'PICKING', at: at(10).toISOString() } }));
  assert.equal(rows.size, 1);
});
test('new carrier state, COD, fee, events and raw-only changes are distinct', async () => {
  const { tx, rows } = memoryDb();
  await saveShipmentTrackingCache(tx, input());
  const initial = input();
  const variants = [
    { normalizedJson: { ...initial.normalizedJson, shippingStatus: 'DELIVERED' } },
    { normalizedJson: { ...initial.normalizedJson, shippingStatus: 'DELIVERY_FAILED' } },
    { normalizedJson: { ...initial.normalizedJson, shippingStatus: 'RETURNED' } },
    { normalizedJson: { ...initial.normalizedJson, codAmount: 170000 } },
    { normalizedJson: { ...initial.normalizedJson, shippingFee: 35000 } },
    { normalizedJson: { ...initial.normalizedJson, timeline: [...initial.normalizedJson.timeline, { status: 'DELIVERING', time: '2026-12-26T00:00:00Z' }] } },
    { payloadJson: { ...initial.payloadJson, new_field: 'carrier evidence' } },
  ];
  for (const [i, v] of variants.entries()) {
    await saveShipmentTrackingCache(tx, input(i + 1, v));
  }
  assert.equal(rows.size, variants.length + 1);
  for (const v of variants) {
    assert.ok([...rows.values()].some((row) =>
      isDeepStrictEqual(row.payloadJson, v.payloadJson || initial.payloadJson) &&
      isDeepStrictEqual(row.normalizedJson, v.normalizedJson || initial.normalizedJson)));
  }
});
test('Ahamove: duplicate payload coalesces; driver, ETA and location changes preserved', async () => {
  const { tx, rows } = memoryDb();
  const carrier = { carrier: 'AHAMOVE', trackingCode: 'TEST-AHA-1' };
  const v = { ...carrier, normalizedJson: { carrier: 'AHAMOVE', shippingStatus: 'DELIVERING', driver: { name: 'test', eta: '10 min' }, trackingUrl: 'https://example.invalid/track' } };
  await saveShipmentTrackingCache(tx, input(0,v));
  await saveShipmentTrackingCache(tx, input(1,v));
  assert.equal(rows.size, 1);
  await saveShipmentTrackingCache(tx, input(2, { ...v, normalizedJson: { ...v.normalizedJson, driver: { name: 'test', eta: '5 min', locationText: 'New location' } } }));
  assert.equal(rows.size, 2);
});
test('identity includes shipment, carrier and tracking code; no cross-shipment reuse', async () => {
  const { tx, rows } = memoryDb();
  await saveShipmentTrackingCache(tx, input());
  await saveShipmentTrackingCache(tx, input(1, { shipmentId: 'shipment-2' }));
  await saveShipmentTrackingCache(tx, input(2, { carrier: 'AHAMOVE' }));
  await saveShipmentTrackingCache(tx, input(3, { trackingCode: 'TEST-GHN-2' }));
  assert.equal(rows.size, 4);
});
test('arrays preserve sequence and null is distinct from absent property', async () => {
  const { tx, rows } = memoryDb();
  for (const payloadJson of [{ log: [1,2], x: null }, { log: [2,1], x: null }, { log: [1,2] }]) {
    await saveShipmentTrackingCache(tx, input(0, { payloadJson }));
  }
  assert.equal(rows.size, 3);
});
test('older and equal timestamp do not move freshness backwards', async () => {
  const { tx, rows } = memoryDb();
  await saveShipmentTrackingCache(tx, input(25));
  await saveShipmentTrackingCache(tx, input(5));
  await saveShipmentTrackingCache(tx, input(25));
  assert.equal(only(rows).fetchedAt, at(25).toISOString());
  assert.equal(only(rows).expiresAt, at(37).toISOString());
});
test('parallel identical writes use the same primary key', async () => {
  const { tx, rows, calls } = memoryDb();
  await Promise.all(Array.from({length:40}, (_,i) => saveShipmentTrackingCache(tx, input(i))));
  assert.equal(rows.size, 1);
  assert.equal(new Set(calls.map(x => x.params[0])).size, 1);
  assert.equal(only(rows).fetchedAt, at(39).toISOString());
});
test('recurring content A → B → A retains distinct payloads and newest cache', async () => {
  const { tx, rows } = memoryDb();
  await saveShipmentTrackingCache(tx, input(0));
  await saveShipmentTrackingCache(tx, input(1, { payloadJson: { status:'failed' }, normalizedJson:{ shippingStatus:'DELIVERY_FAILED' } }));
  await saveShipmentTrackingCache(tx, input(2));
  assert.equal(rows.size, 2);
  const latest = [...rows.values()].sort((a,b)=>b.fetchedAt.localeCompare(a.fetchedAt))[0];
  assert.deepEqual(latest.normalizedJson, input().normalizedJson);
  assert.equal(latest.fetchedAt, at(2).toISOString());
});
test('rollback flag restores original append-only Prisma create behavior', async () => {
  const { tx, rows, calls } = memoryDb();
  process.env.SHIPMENT_TRACKING_CACHE_DEDUPE_ENABLED = 'false';
  try {
    await saveShipmentTrackingCache(tx, input());
    await saveShipmentTrackingCache(tx, input(1));
    assert.equal(rows.size, 2);
    assert.equal(calls.length, 0);
  } finally {
    delete process.env.SHIPMENT_TRACKING_CACHE_DEDUPE_ENABLED;
  }
});
test('unsupported carriers and nonrepresentable JSON use the original path', async () => {
  const { tx, rows, calls } = memoryDb();
  await saveShipmentTrackingCache(tx, input(0, { carrier: 'VIETTELPOST' }));
  await saveShipmentTrackingCache(tx, input(0, { normalizedJson: { codAmount: NaN } }));
  await saveShipmentTrackingCache(tx, input(0, { payloadJson: null }));
  await saveShipmentTrackingCache(tx, input(0, { trackingCode: '' }));
  assert.equal(rows.size, 4);
  assert.equal(calls.length, 0);
});
test('SQL failure propagates; no silent fallback or double write within the transaction', async () => {
  const failure = new Error('test transaction failure');
  let creates = 0;
  const tx = { $executeRaw: async () => { throw failure; }, shipmentTrackingCache: { create: async () => { creates++; } } };
  await assert.rejects(saveShipmentTrackingCache(tx, input()), e => e===failure);
  assert.equal(creates, 0);
});
test('exact regression diff: only three cache writes, projection and helper import changed', () => {
  let source = readFileSync(join(__dirname, '../src/shipment/shipment.service.ts'), 'utf8').replace(/\r\n/g,'\n');
  assert.equal((source.match(/await saveShipmentTrackingCache\(tx,/g)||[]).length, 3);
  assert.equal((source.match(/tx\.shipmentTrackingCache\.create\(/g)||[]).length, 0);
  source = source.replace('import { saveShipmentTrackingCache } from "./shipment-tracking-cache";\n','');
  source = source.replace('          select: { fetchedAt: true, expiresAt: true, normalizedJson: true },\n','');
  source = source.replace(/await saveShipmentTrackingCache\(tx, \{\n([\s\S]*?)\n( +)\}\);/g,
    (_match,body,indent) => 'await tx.shipmentTrackingCache.create({\n'+indent+'  data: {\n'+body.split('\n').map(l=>'  '+l).join('\n')+'\n'+indent+'  },\n'+indent+'});');
  // Full original source must match: all shipment/order/timeline/COD,
  // Live/cron/force, return and webhook code and response shape unchanged.
  assert.equal(createHash('sha256').update(source).digest('hex'), '039b00e586f44746defcf1279f1fb76bdd3265d999eb09f16bc70da862361270');
});

test('optional actual PostgreSQL SQL verification in local disposable TEMP table', {skip: !process.env.CACHE_V1_TEST_DATABASE_URL}, async () => {
  const url = new URL(process.env.CACHE_V1_TEST_DATABASE_URL);
  assert.ok(['localhost','127.0.0.1','[::1]'].includes(url.hostname), 'only local PostgreSQL allowed');
  assert.equal(url.pathname, '/the1970_cache_test', 'use explicitly named disposable database');
  // pg is a dependency of Core. No production DATABASE_URL is ever read.
  const { Client } = require('pg');
  const client = new Client({ connectionString: url.toString(), statement_timeout: 10000 });
  await client.connect();
  try {
    await client.query('BEGIN');
    await client.query(`CREATE TEMP TABLE "ShipmentTrackingCache" (
      "id" TEXT PRIMARY KEY, "shipmentId" TEXT NOT NULL, "carrier" TEXT NOT NULL,
      "trackingCode" TEXT NOT NULL, "payloadJson" JSONB, "normalizedJson" JSONB NOT NULL,
      "fetchedAt" TIMESTAMP(3) NOT NULL, "expiresAt" TIMESTAMP(3) NOT NULL
    ) ON COMMIT DROP`);
    // Explicitly verify the TEMP table shadows the real name; no persistent table writes.
    const { rows:[check] } = await client.query(`SELECT to_regclass('"ShipmentTrackingCache"') = to_regclass('pg_temp."ShipmentTrackingCache"') AS safe`);
    assert.equal(check.safe, true);
    await client.query(`INSERT INTO pg_temp."ShipmentTrackingCache" VALUES ('legacy-id','test-shipment-1','GHN','TEST-GHN-1','{}','{}', '2026-12-25 00:00:00','2026-12-25 00:12:00')`);
    const tx = {
      async $executeRaw(strings, ...values) {
        const sql = strings.reduce((s,x,i) => s + (i ? '$'+i : '') + x, '');
        return (await client.query(sql, values)).rowCount;
      },
      shipmentTrackingCache:{create:async()=>{throw new Error('unexpected legacy path');}}
    };
    for (const m of [0,10,1,20]) await saveShipmentTrackingCache(tx, input(m));
    await saveShipmentTrackingCache(tx,input(21,{normalizedJson:{shippingStatus:'DELIVERED',codAmount:200000}}));
    const { rows } = await client.query(`SELECT id, "payloadJson", "normalizedJson", to_char("fetchedAt",'YYYY-MM-DD HH24:MI:SS') AS fetched FROM pg_temp."ShipmentTrackingCache" ORDER BY "fetchedAt"`);
    assert.equal(rows.length,3);
    assert.equal(rows[0].id,'legacy-id');
    assert.equal(rows[0].fetched,'2026-12-25 00:00:00');
    assert.equal(rows[1].fetched,'2026-12-26 00:20:00');
    assert.deepEqual(rows[1].payloadJson,input().payloadJson);
    assert.equal(rows[2].normalizedJson.shippingStatus,'DELIVERED');
  } finally {
    try { await client.query('ROLLBACK'); } finally { await client.end(); }
  }
});

test.after(() => {
  if (originalFlag === undefined) delete process.env.SHIPMENT_TRACKING_CACHE_DEDUPE_ENABLED;
  else process.env.SHIPMENT_TRACKING_CACHE_DEDUPE_ENABLED = originalFlag;
});
