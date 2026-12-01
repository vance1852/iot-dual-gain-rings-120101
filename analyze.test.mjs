import test from 'node:test';
import assert from 'node:assert/strict';
import { readInput } from './input.mjs';
import { analyzeRecords } from './analyze.mjs';

const { records } = await readInput();
const report = analyzeRecords(records);
const byId = Object.fromEntries(report.events.map((event) => [event.id, event]));

test('三个触发分别落在真实漏光/无法定论，且削顶事件保留下限不给假峰值', () => {
  assert.equal(byId.e1.verdict.outcome, 'real-leak');
  assert.equal(byId.e2.verdict.outcome, 'real-leak');
  assert.equal(byId.e3.verdict.outcome, 'inconclusive');
  assert.ok(byId.e1.verdict.quantifiablePeak.clipped);
  assert.equal(byId.e1.verdict.quantifiablePeak.maxTrustworthyHi, 410);
  assert.ok(byId.e1.verdict.reasons.some((reason) => reason.code === 'hi-clipped'));
});

test('削顶及随后 recovery 个样本标记为不可判区，窗口内不得插补', () => {
  assert.deepEqual(report.clipZones[0].range, [16, 21]); // 削顶 16,17 + 恢复 18,19,20
  const e1 = byId.e1;
  const clipped = e1.lanes.hi.samples.filter((sample) => sample.flags.includes('clipped'));
  const recovery = e1.lanes.hi.samples.filter((sample) => sample.flags.includes('recovery'));
  assert.deepEqual(clipped.map((sample) => sample.tick), [16, 17]);
  assert.deepEqual(recovery.map((sample) => sample.tick), [18, 19]);
  for (const sample of [...clipped, ...recovery]) assert.equal(sample.trustworthy, false);
});

test('lo noise 内无分辨力：标记 below-noise-floor 且不参与光强定量', () => {
  const e2 = byId.e2;
  const noisy = e2.lanes.lo.samples.find((sample) => sample.tick === 23);
  assert.ok(noisy.flags.includes('below-noise-floor'));
  assert.equal(noisy.hiEquivalent, undefined);
});

test('温升后 22℃ 标定仅作提示，e2 用包络且在包络一致越限时仍判定漏光', () => {
  assert.equal(byId.e2.calibration.status, 'hint-only');
  const mapped = byId.e2.lanes.lo.samples.find((sample) => sample.tick === 15);
  assert.equal(mapped.hiEquivalent.status, 'hint-envelope');
  assert.ok(mapped.hiEquivalent.min >= records.head.leakMinHiEquivalent);
  assert.ok(byId.e2.verdict.reasons.some((reason) => reason.code === 'lo-envelope-above-threshold'));
});

test('重复触发 e1 被识别且没有产生第二份锁存配额占用', () => {
  assert.deepEqual(byId.e1.duplicateTriggerTicks, [15]);
  const holdCount = report.latch.holds.filter((hold) => hold.dedupKey === 'e1').length;
  assert.equal(holdCount, 1);
});

test('e3 无任何回读：两路窗口缺失并逐条说明，判无法定论', () => {
  const e3 = byId.e3;
  assert.deepEqual(e3.lanes.hi.missingRanges, [[21, 30]]);
  assert.ok(e3.lanes.lo.missingRanges.some((range) => range[0] === 24));
  const codes = e3.verdict.reasons.map((reason) => reason.code);
  assert.ok(codes.includes('hi-readback-incomplete'));
  assert.ok(codes.includes('lo-readback-incomplete'));
  assert.ok(e3.readbackDeadline.hi.status === 'never-read');
});

test('安静证据与历史分档：e1 有完整前窗安静区，e2/e3 只有不完整/丢失记录', () => {
  assert.ok(byId.e1.quietEvidence.coversFullPreWindow);
  assert.deepEqual(report.history.withQuietEvidence, ['e1']);
  assert.deepEqual(report.history.lossOnly, ['e2', 'e3']);
});

test('共享触发前区间被识别，相邻事件互相挂链', () => {
  // e2 前窗 [15,19) 与 e1 已锁窗口 [11,20) 重叠 [15,19)。
  const links = new Map(report.sharedQuietZones.map((zone) => [zone.events.join('+'), zone.range]));
  assert.deepEqual(links.get('e1+e2'), [15, 19]);
  assert.ok(byId.e1.sharedWith.some((link) => link.event === 'e2'));
  assert.ok(byId.e2.sharedWith.some((link) => link.event === 'e1'));
});

test('放弃回读先解释影响：设备覆盖与环几何推导对账一致', () => {
  assert.ok(report.ring.reconciliation.consistent);
  const deviceLoss = report.lossRecords.find((record) => record.source === 'device-overwritten-report');
  assert.equal(deviceLoss.lane, 'hi');
  // e1 的 hi 已回读，物理环原件丢失不影响判定证据。
  assert.match(deviceLoss.impact, /e1/);
  const unlatched = report.lossRecords.filter((record) => record.source === 'unlatched-window');
  assert.ok(unlatched.some((record) => record.affectedEvents.includes('e3')));
});

test('波形区间携带量程与原计数引用（tick/槽位/原始计数/标记）', () => {
  const ref = byId.e1.lanes.hi.samples.find((sample) => sample.tick === 16);
  assert.equal(ref.slot, 0); // 跨回卷槽位
  assert.equal(ref.rawCount, records.head.max);
  assert.ok(ref.inReadback);
  assert.ok(ref.flags.includes('clipped'));
});

function makeQuietRecords() {
  // 构造一个两路完整回读、所有可信证据低于门槛、无削顶的安静事件。
  const head = { ...records.head };
  const ticks = [10, 11, 12, 13, 14, 15, 16, 17, 18];
  const hi = [18, 17, 22, 29, 30, 31, 28, 25, 20]; // 全部 < 65
  const lo = [3, 4, 5, 4, 6, 5, 4, 3, 4]; // 全部 <= noise
  return {
    head,
    standards: records.standards,
    samples: { ticks, hi, lo },
    events: [
      { device: 'trig', kind: 'edge', tick: 14, id: 'q1' },
      { device: 'head', kind: 'hold', requestTick: 14, tick: 14, lane: 'hi', range: [10, 19], id: 'qh1' },
      { device: 'head', kind: 'hold', requestTick: 14, tick: 14, lane: 'lo', range: [10, 19], id: 'qh2' },
      { device: 'head', kind: 'read', lane: 'hi', tick: 19, range: [10, 19] },
      { device: 'head', kind: 'read', lane: 'lo', tick: 19, range: [10, 19] },
    ],
  };
}

test('完整安静事件判 not-detected，且 lo noise 内不会被误称为有光', () => {
  const quietReport = analyzeRecords(makeQuietRecords());
  const event = quietReport.events[0];
  assert.equal(event.verdict.outcome, 'not-detected');
  assert.ok(event.lanes.hi.fullyReadBack && event.lanes.lo.fullyReadBack);
});
