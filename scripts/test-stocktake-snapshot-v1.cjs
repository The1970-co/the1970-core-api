const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { stripTypeScriptTypes } = require('node:module');
const helper = require('../src/stocktake-session/stocktake-snapshot-v1.ts');
const { ensureStocktakeSnapshotV1: ensure, summaryFromStoredStocktakeResultV1: storedSummary } = helper;

const SERVICE = path.join(__dirname, '../src/stocktake-session/stocktake-session.service.ts');
const source = fs.readFileSync(SERVICE, 'utf8');
// Execute the actual service implementation in isolation (no Nest app, no database,
// no environment variables). Strip imports/decorator only; stub framework exceptions.
const serviceSource = stripTypeScriptTypes(source
  .replace(/^import[\s\S]*?;\s*$/gm, '')
  .replace(/^@Injectable\(\)\s*$/m, '')
  .replace('export class StocktakeSessionService', 'class StocktakeSessionService'),
  { mode: 'transform' });
class BadRequestException extends Error {}
class NotFoundException extends Error {}
class ForbiddenException extends Error {}
const Service = new Function(
  'ensureStocktakeSnapshotV1', 'hasStocktakeSnapshot', 'isSnapshotClosed',
  'summaryFromStoredStocktakeResultV1', 'BadRequestException', 'NotFoundException',
  'ForbiddenException', 'InventoryMovementType',
  serviceSource + '\nreturn StocktakeSessionService;'
)(helper.ensureStocktakeSnapshotV1, helper.hasStocktakeSnapshot, helper.isSnapshotClosed,
  helper.summaryFromStoredStocktakeResultV1, BadRequestException, NotFoundException,
  ForbiddenException, { ADJUSTMENT: 'ADJUSTMENT' });

const s = (overrides = {}) => ({ id: 's1', branchId: 'TH', status: 'IN_PROGRESS',
  snapshotPurgedAt: null, startedAt: new Date('2026-12-01T00:00:00Z'),
  createdAt: new Date('2026-12-01T00:00:00Z'), ...overrides });
const owner = { role: 'owner' };
const copy = (v) => structuredClone(v);

function fakeDb(options = {}) {
  let current = options.session || s();
  const snapshots = copy(options.snapshots || []);
  const inventory = options.inventory || [
    { branchId: 'TH', variantId: 'a', availableQty: 5 },
    { branchId: 'TH', variantId: 'b', availableQty: 0 },
    { branchId: 'TH', variantId: 'c', availableQty: -2 },
    { branchId: 'CL', variantId: 'a', availableQty: 100 },
  ];
  const counts = options.counts || [];
  const events = options.events || [];
  const calls = { exists: 0, lock: 0, readInventory: 0, create: 0,
    result: 0, movements: 0, snapshotRead: 0, sessionUpdate: 0, scan: 0, tx: 0 };
  const matches = (r, w) => (!w.sessionId || r.sessionId === w.sessionId) &&
    (!w.branchId || r.branchId === w.branchId) &&
    (!w.variantId || (w.variantId.not === null ? r.variantId != null :
      w.variantId.in ? w.variantId.in.includes(r.variantId) : r.variantId === w.variantId));
  const db = {
    stocktakeSnapshot: {
      count: async () => { throw new Error('unexpected COUNT(*)'); },
      findFirst: async ({ where, select }) => {
        calls.exists++;
        assert.deepEqual(select, { id: true });
        return snapshots.find(r => matches(r, where)) ? { id: 'exists' } : null;
      },
      findMany: async ({ where, select }) => {
        calls.snapshotRead++;
        if (options.onSnapshotRead) current = options.onSnapshotRead(current, snapshots);
        assert.deepEqual(select, { variantId: true, snapshotQty: true });
        return snapshots.filter(r => matches(r, where)).map(r => ({
          variantId: r.variantId, snapshotQty: r.snapshotQty,
        }));
      },
      createMany: async ({ data, skipDuplicates }) => {
        calls.create++;
        assert.equal(skipDuplicates, true);
        if (options.failCreate) throw new Error('write failed');
        for (const row of data) if (!snapshots.some(r => r.sessionId === row.sessionId &&
          r.branchId === row.branchId && r.variantId === row.variantId)) snapshots.push(copy(row));
        return { count: data.length };
      },
      deleteMany: async () => { throw new Error('unexpected delete'); },
    },
    stocktakeSession: {
      findUnique: async () => current && copy(current),
      update: async ({ where, data }) => {
        calls.sessionUpdate++;
        assert.deepEqual(where.status.notIn, ['FINISHED', 'APPLIED', 'CANCELLED']);
        assert.equal(where.snapshotPurgedAt, null);
        current = { ...current, ...data }; return copy(current);
      },
      updateMany: async ({ where, data }) => {
        calls.sessionUpdate++;
        assert.deepEqual(where.status.notIn, ['FINISHED', 'APPLIED', 'CANCELLED']);
        assert.equal(where.snapshotPurgedAt, null);
        if (!helper.isSnapshotClosed(current)) { current = { ...current, ...data }; return { count: 1 }; }
        return { count: 0 };
      },
    },
    inventoryItem: {
      findMany: async ({ where }) => {
        calls.readInventory++;
        return copy(inventory.filter(r => r.branchId === where.branchId));
      },
    },
    stocktakeCount: {
      findFirst: async ({ where }) => counts.find(r => matches(r, where)) || null,
      findMany: async ({ where }) => copy(counts.filter(r => matches(r, where))),
    },
    stocktakeScanEvent: {
      findFirst: async ({ where }) => events.find(r => matches(r, where)) || null,
      findMany: async ({ where }) => copy(events.filter(r => matches(r, where))),
      create: async ({ data }) => { calls.scan++; return { id: 'scan1', ...data }; },
    },
    stocktakeResult: {
      findUnique: async ({ where }) => { calls.result++; assert.equal(where.sessionId, current.id); return options.result || null; },
    },
    inventoryMovement: {
      groupBy: async ({ where }) => {
        calls.movements++;
        assert.equal(where.branchId, current.branchId);
        return options.movements || [];
      },
    },
    productVariant: { findFirst: async () => ({ id: 'a', sku: 'SKU-A' }) },
  };
  let serial = Promise.resolve();
  db.$transaction = async (fn, opts) => {
    calls.tx++;
    assert.equal(opts.isolationLevel, 'ReadCommitted');
    let release;
    const previous = serial;
    serial = new Promise(resolve => { release = resolve; });
    await previous;
    try {
      return await fn({ ...db, $queryRaw: async (strings, id) => {
        calls.lock++;
        assert.match(strings.join('?'), /FROM "StocktakeSession"\s+WHERE "id" = \?\s+FOR UPDATE/);
        assert.equal(id, options.lockId || 's1');
        if (options.onLock) current = options.onLock(current);
        return current ? [copy(current)] : [];
      } });
    } finally { release(); }
  };
  return { db, snapshots, calls, inventory, get current() { return current; },
    set current(v) { current = v; } };
}

const existing = (overrides = {}) => ({
  id: 'old-row', sessionId: 's1', branchId: 'TH', variantId: 'a', snapshotQty: 7,
  createdAt: new Date('2026-10-01T00:00:00Z'), ...overrides
});
const count = (overrides = {}) => ({
  id: 'count1', sessionId: 's1', branchId: 'TH', workerId: 'w1', variantId: 'a',
  sku: 'SKU-A', countedQty: 4, eventCount: 2, status: 'OK', zone: 'Z1',
  areaId: 'A1', rackId: 'R1', rackCode: 'R1', locationCode: 'L1',
  lastScannedAt: new Date('2026-12-01T00:01:00Z'), ...overrides
});
const resultItem = (overrides = {}) => ({
  ...count(), snapshotQty: 7, countedQty: 4, diffQty: -3,
  beforeApplyQty: 9, afterApplyQty: 6, status: 'MISMATCH', ...overrides
});

test('100 repeated checks: existence only, no COUNT, no inventory query or writes, legacy row stays identical', async () => {
  const f = fakeDb({ snapshots: [existing()] }); const before = copy(f.snapshots);
  for (let i = 0; i < 100; i++) assert.equal(await ensure(f.db, s()), 'existing');
  assert.equal(f.calls.exists, 100); assert.equal(f.calls.tx, 0);
  assert.equal(f.calls.readInventory, 0); assert.equal(f.calls.create, 0);
  assert.deepEqual(f.snapshots, before);
});
test('first snapshot: full original branch inventory including zero and negative quantities', async () => {
  const f = fakeDb({ snapshots: [existing({ sessionId: 'old' })] });
  const before = copy(f.snapshots[0]);
  assert.equal(await ensure(f.db, s()), 'created');
  assert.deepEqual(f.snapshots.slice(1).map(x => [x.branchId,x.variantId,x.snapshotQty]),
    [['TH','a',5],['TH','b',0],['TH','c',-2]]);
  assert.deepEqual(f.snapshots[0], before);
});
test('concurrent initialize: one inventory read, one batch, locked recheck on other callers', async () => {
  const f = fakeDb();
  const results = await Promise.all(Array.from({length: 20}, () => ensure(f.db, s())));
  assert.equal(results.filter(x => x === 'created').length, 1);
  assert.equal(f.calls.readInventory, 1);
  assert.equal(f.calls.create, 1);
  assert.equal(f.snapshots.length, 3);
});
test('different branches and sessions never share snapshots', async () => {
  const f = fakeDb({ snapshots: [existing(), existing({sessionId: 's2', branchId: 'TH'})],
    session: s({id: 's2', branchId: 'CL'}), lockId: 's2' });
  assert.equal(await ensure(f.db, f.current), 'created');
  assert.deepEqual(f.snapshots[2], { sessionId: 's2', branchId: 'CL', variantId: 'a', snapshotQty: 100 });
});
test('closed and purged sessions never initialize, even if their status was incorrectly reopened', async () => {
  for (const state of [s({status:'FINISHED'}),s({status:'APPLIED'}),s({status:'CANCELLED'}),s({snapshotPurgedAt: new Date()})]) {
    const f = fakeDb({session:state});
    assert.equal(await ensure(f.db,state), 'closed');
    assert.equal(f.calls.exists,0); assert.equal(f.calls.create,0);
  }
});
test('stale active request: recheck APPLIED after acquiring lock', async () => {
  const f = fakeDb({ onLock: x => ({ ...x, status:'APPLIED',snapshotPurgedAt:new Date() }) });
  assert.equal(await ensure(f.db,s()),'closed');
  assert.equal(f.calls.readInventory,0);
});
test('deleted session or changed branch under lock: no snapshot', async () => {
  for (const onLock of [() => null, x => ({...x,branchId:'CL'})]) {
    const f = fakeDb({onLock});
    assert.equal(await ensure(f.db,s()),'missing');
    assert.equal(f.calls.create,0);
  }
});
test('empty branch and database failure retain original behavior, no false initialization', async () => {
  const f = fakeDb({inventory:[]}); assert.equal(await ensure(f.db,s()),'empty');
  assert.equal(f.calls.create,0);
  const g = fakeDb({failCreate:true});
  await assert.rejects(ensure(g.db,s()),/write failed/);
  assert.equal(g.snapshots.length,0);
});
test('actual summary: normal active calculation, movements, worker, scan metadata preserved', async () => {
  const f = fakeDb({snapshots:[existing()],counts:[count()],movements:[{variantId:'a',_sum:{qty:2}}]});
  const rows = await new Service(f.db).getSessionSummary('s1',owner);
  assert.deepEqual(rows,[{ variantId:'a',workerId:'w1',sku:'SKU-A',counted:4,countedQty:4,
    status:'OK',events:2,eventCount:2,zone:'Z1',areaId:'A1',rackId:'R1',rackCode:'R1',
    locationCode:'L1',lastScannedAt:count().lastScannedAt,snapshotQty:7,system:7,diff:-3,
    movementDuringStocktake:2,finalQty:6 }]);
  assert.equal(f.calls.create,0); assert.equal(f.calls.result,0);
});
test('actual summary: untouched draft returns empty, never creates branch-wide snapshot', async () => {
  const f = fakeDb({session:s({status:'DRAFT',startedAt:null})});
  assert.deepEqual(await new Service(f.db).getSessionSummary('s1',owner),[]);
  assert.equal(f.calls.exists,0); assert.equal(f.calls.create,0);
});
test('actual summary and worker summary: applied uses frozen result, not current inventory or regenerated legacy snapshot', async () => {
  const f = fakeDb({session:s({status:'APPLIED',snapshotPurgedAt:new Date()}),
    snapshots:[existing({snapshotQty:999})],result:{items:[resultItem()]}});
  const service = new Service(f.db); const before = copy(f.snapshots);
  for (let i=0;i<30;i++) {
    const rows = await service.getSessionSummary('s1',owner);
    assert.equal(rows.length,1); assert.equal(rows[0].snapshotQty,7);
    assert.equal(rows[0].countedQty,4); assert.equal(rows[0].diff,-3);
    assert.equal(rows[0].finalQty,6); assert.equal(rows[0].movementDuringStocktake,2);
  }
  assert.equal((await service.getWorkerSummary('s1','w1',owner)).length,1);
  assert.equal((await service.getWorkerSummary('s1','w2',owner)).length,0);
  assert.equal(f.calls.readInventory,0); assert.equal(f.calls.create,0);
  assert.equal(f.calls.snapshotRead,0); assert.equal(f.calls.movements,0);
  assert.deepEqual(f.snapshots,before);
});
test('stored summary preserves counted zero, unknown SKU, and zero after-apply', () => {
  const rows = storedSummary([resultItem({countedQty:0,diffQty:-7,beforeApplyQty:7,afterApplyQty:0}),
    resultItem({variantId:null,sku:'UNKNOWN',countedQty:2,snapshotQty:0,diffQty:2,afterApplyQty:0})]);
  assert.equal(rows[0].countedQty,0); assert.equal(rows[0].finalQty,0);
  assert.equal(rows[1].finalQty,2); assert.equal(rows[1].movementDuringStocktake,0);
});
test('actual summary: finished legacy session with intact snapshot preserves quantities', async () => {
  const f = fakeDb({session:s({status:'FINISHED'}),snapshots:[existing()],counts:[count()]});
  const rows = await new Service(f.db).getSessionSummary('s1',owner);
  assert.equal(rows[0].snapshotQty,7); assert.equal(rows[0].diff,-3);
  assert.equal(f.calls.create,0); assert.equal(f.calls.readInventory,0);
});
test('actual summary: legacy closed session missing baseline rejects instead of inventing one', async () => {
  for (const state of [s({status:'FINISHED'}),s({status:'APPLIED',snapshotPurgedAt:new Date()})]) {
    const f = fakeDb({session:state,counts:[count()]});
    await assert.rejects(new Service(f.db).getSessionSummary('s1',owner),/thiếu snapshot/);
    assert.equal(f.calls.create,0); assert.equal(f.calls.readInventory,0);
  }
});
test('actual summary: request from active session which applies during lock returns persisted result', async () => {
  const f = fakeDb({result:{items:[resultItem()]},onLock:x=>({...x,status:'APPLIED',snapshotPurgedAt:new Date()})});
  const rows = await new Service(f.db).getSessionSummary('s1',owner);
  assert.equal(rows[0].snapshotQty,7); assert.equal(f.calls.create,0);
});
test('actual summary: apply deletes snapshot between fast-path check and lookup; read applied result, not invented zero', async () => {
  const f = fakeDb({snapshots:[existing()],counts:[count()],result:{items:[resultItem()]},
    onSnapshotRead: (session,snapshots)=>{snapshots.splice(0);return {...session,status:'APPLIED',snapshotPurgedAt:new Date()};}});
  const rows = await new Service(f.db).getSessionSummary('s1',owner);
  assert.equal(rows[0].snapshotQty,7);assert.equal(rows[0].diff,-3);assert.equal(f.calls.create,0);
});
test('actual start/resume creates once then reuses; scan event and aggregate same path', async () => {
  const f = fakeDb({session:s({status:'DRAFT',startedAt:null})}); const svc = new Service(f.db);
  await svc.startSession('s1',owner);
  f.current = {...f.current,status:'PAUSED'};
  await svc.resumeSession('s1',owner);
  const aggregates=[];
  svc.markAreaAndRackInProgress = async ()=>({code:'R1',aisle:'Z1'});
  svc.updateRealtimeCount = async input => aggregates.push(input);
  const result=await svc.scan({sessionId:'s1',workerId:'w1',code:'SKU-A',qtyDelta:-1},owner);
  assert.equal(f.calls.create,1); assert.equal(f.calls.readInventory,1);
  assert.equal(result.event.qtyDelta,-1); assert.equal(aggregates[0].qtyDelta,-1);
  assert.equal(result.event.branchId,'TH'); assert.equal(f.calls.scan,1);
});
test('actual start/resume/scan reject closed and purged session without any snapshot or scan write', async () => {
  for (const state of [s({ status:'APPLIED' }),s({status:'FINISHED'}),s({snapshotPurgedAt:new Date()})]) {
    const f = fakeDb({session:state});const svc=new Service(f.db);
    await assert.rejects(svc.startSession('s1',owner),/đã kết thúc/);
    await assert.rejects(svc.resumeSession('s1',owner),/đã kết thúc/);
    await assert.rejects(svc.scan({sessionId:'s1',code:'SKU-A'},owner),/đã kết thúc/);
    assert.equal(f.calls.create,0); assert.equal(f.calls.scan,0); assert.equal(f.calls.sessionUpdate,0);
  }
});
test('actual apply retains inventory delta, movement, stored result and normal deletion, ordered after APPLIED inside transaction', async () => {
  const operations=[]; const state=s({status:'FINISHED',name:'test'});
  const db={
    $transaction: async fn=>fn({
      inventoryItem:{
        findUnique:async()=>({availableQty:9}),
        update:async({data})=>{operations.push(['inventory',data.availableQty]);}
      },
      inventoryMovement:{create:async({data})=>operations.push(['movement',data.qty,data.beforeQty,data.afterQty])},
      stocktakeSession:{update:async({data})=>{operations.push(['status',data.status]);return {...state,...data};}},
      stocktakeSnapshot:{deleteMany:async()=>{operations.push(['normal-apply-cleanup']);return {count:3};}},
    })
  };
  const svc=new Service(db);
  svc.buildSessionDetail=async()=>({session:state,rows:[{variantId:'a',isCounted:true,diff:-3,snapshotQty:7,countedQty:4,sku:'SKU-A'}],uncountedRows:[],kpi:{discrepancySku:1}});
  svc.persistStocktakeResult=async(_tx,_session,_detail,map)=>{operations.push(['result',map.get('a')]);return {resultItemCount:1};};
  const result=await svc.applySession('s1',{},owner);
  assert.deepEqual(operations,[['inventory',6],['movement',-3,9,6],['result',{beforeQty:9,afterQty:6}],['status','APPLIED'],['normal-apply-cleanup']]);
  assert.equal(result.totalDelta,-3);assert.equal(result.deletedSnapshots,3);
});
