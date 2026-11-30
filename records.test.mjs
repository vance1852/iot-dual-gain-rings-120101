import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';

test("早波形跨 16 槽回卷且削顶后温升，两个事件部分共享样本。", async () => {
  const source = new URL('./fixtures/records.json', import.meta.url);
  const records = JSON.parse(await readFile(source, 'utf8'));
  assert.equal(records.head.slots,16);
  assert.equal(records.samples.hi[6],records.head.max);
  assert.equal(records.samples.hi[7],records.head.max);
  assert.ok(records.events[2].tick - records.events[0].tick < records.head.pre + records.head.post);
});
