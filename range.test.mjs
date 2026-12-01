import test from 'node:test';
import assert from 'node:assert/strict';
import {
  describeRange,
  intersection,
  mergeRanges,
  rangeContains,
  rangeLength,
  rangeSlots,
  subtractMany,
  subtractRange,
  tickSlot,
} from './range.mjs';
import { RingBuffer } from './ring.mjs';

test('区间半开运算：长度、包含、交集与扣除', () => {
  assert.equal(rangeLength([11, 20]), 9);
  assert.ok(rangeContains([11, 20], 19));
  assert.ok(!rangeContains([11, 20], 20));
  assert.deepEqual(intersection([11, 20], [15, 24]), [15, 20]);
  assert.equal(intersection([11, 15], [20, 24]), null);
  assert.deepEqual(subtractRange([11, 20], [15, 18]), [[11, 15], [18, 20]]);
  assert.deepEqual(
    subtractMany([11, 24], [[15, 18], [20, 22]]),
    [[11, 15], [18, 20], [22, 24]],
  );
  assert.deepEqual(mergeRanges([[1, 4], [3, 7], [9, 10]]), [[1, 7], [9, 10]]);
  assert.equal(describeRange([11, 20]), '[11,20)');
});

test('槽位映射与跨 16 槽回卷的区间槽序列', () => {
  assert.equal(tickSlot(16, 16), 0);
  assert.equal(tickSlot(31, 16), 15);
  const slots = rangeSlots([14, 19], 16);
  assert.deepEqual(slots, [14, 15, 0, 1, 2]); // 跨回卷
});

test('未锁存槽在回卷时覆盖并记录，锁存槽按 holdId 独立保护', () => {
  const ring = new RingBuffer(4, ['hi', 'lo']);
  for (let tick = 0; tick < 4; tick += 1) ring.tick(tick);
  assert.equal(ring.overwrites.length, 0); // 环未写满
  ring.tick(4); // 挤出 tick0
  assert.deepEqual(
    ring.overwrites.filter((entry) => entry.lane === 'hi').map((entry) => entry.displaced),
    [0],
  );
  assert.equal(ring.residentTick('hi', 0), false);
  assert.equal(ring.residentTick('hi', 4), true);

  // 在干净环上验证按 holdId 独立钉住同一槽。
  const clean = new RingBuffer(4, ['hi', 'lo']);
  clean.write('hi', 1); // 槽1 放 tick1
  clean.pin('hi', [1, 2], 'hA');
  clean.pin('hi', [1, 2], 'hB');
  clean.write('hi', 5); // 槽1 被两个锁存钉住，原件 tick1 保留
  assert.equal(clean.occupant.hi[1], 1);
  clean.unpin('hi', [1, 2], 'hA');
  clean.write('hi', 9); // 仍被 hB 钉住：写槽1 但不覆盖
  assert.equal(clean.occupant.hi[1], 1);
  assert.deepEqual(clean.pinnedBy('hi', 1), ['hB']);
  clean.unpin('hi', [1, 2], 'hB');
  clean.write('hi', 9); // 全部释放后再次写槽1 才允许覆盖
  assert.equal(clean.occupant.hi[1], 9);
  assert.equal(clean.residentTick('hi', 1), false);
});
