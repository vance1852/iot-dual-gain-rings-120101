import test from 'node:test';
import assert from 'node:assert/strict';
import { HoldLedger } from './hold.mjs';

test('锁存配额按两路合计占用，可同时锁不连续区间', () => {
  const ledger = new HoldLedger(22, ['hi', 'lo']);
  const a = ledger.request({ id: 'a', lane: 'hi', range: [11, 20], requestTick: 15, dedupKey: 'e1' });
  const b = ledger.request({ id: 'b', lane: 'lo', range: [15, 24], requestTick: 19, dedupKey: 'e2' });
  assert.equal(a.status, 'reserved');
  assert.equal(b.status, 'reserved');
  assert.equal(ledger.used, 9 + 9);
  assert.equal(ledger.remaining(), 4);
});

test('同一触发重复到达复用既有锁存，不再消耗配额（且分支路去重）', () => {
  const ledger = new HoldLedger(22, ['hi', 'lo']);
  ledger.request({ id: 'h1', lane: 'hi', range: [11, 20], requestTick: 15, dedupKey: 'e1' });
  const sameLane = ledger.request({ id: 'h1b', lane: 'hi', range: [11, 20], requestTick: 15, dedupKey: 'e1' });
  const otherLane = ledger.request({ id: 'h2', lane: 'lo', range: [11, 20], requestTick: 15, dedupKey: 'e1' });
  assert.equal(sameLane.status, 'duplicate');
  assert.equal(sameLane.hold.id, 'h1');
  assert.equal(otherLane.status, 'reserved'); // 不同支路必须能分别锁存
  assert.equal(ledger.used, 18);
});

test('配额耗尽只拒绝本次申请，不抛异常也不阻断后续独立事件', () => {
  const ledger = new HoldLedger(10, ['hi', 'lo']);
  const big = ledger.request({ id: 'big', lane: 'hi', range: [0, 9], requestTick: 1, dedupKey: 'x' });
  assert.equal(big.status, 'reserved');
  const overflow = ledger.request({ id: 'ov', lane: 'lo', range: [0, 9], requestTick: 2, dedupKey: 'y' });
  assert.equal(overflow.status, 'rejected');
  assert.equal(overflow.reason, 'hold-quota-exhausted');
  assert.equal(overflow.available, 1);
  // 长异常释放后，后续事件可以重新拿到配额。
  ledger.confirm('big', 3);
  ledger.release('big', 5);
  const later = ledger.request({ id: 'later', lane: 'lo', range: [10, 14], requestTick: 10, dedupKey: 'z' });
  assert.equal(later.status, 'reserved');
  assert.equal(ledger.used, 4);
});
