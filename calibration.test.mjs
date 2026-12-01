import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import {
  analyzeCalibration,
  calibrationAtTick,
  fitGroup,
  toHiEquivalent,
} from './calibration.mjs';

const records = JSON.parse(await readFile(new URL('./fixtures/records.json', import.meta.url)));
const CAP = records.head.calibrationMaxResidual;

test('19℃ 标样精确落在一条直线上，残差为 0，给出权威 gain/offset', () => {
  const group = fitGroup(records.standards[0], CAP);
  assert.ok(group.valid);
  assert.equal(group.maxResidual, 0);
  assert.equal(group.gain, 4);
  assert.equal(group.offset, -16);
  assert.equal(toHiEquivalent(records.standards[0], 14), 40);
});

test('22℃ 第二组残差 4.49 超过上限 4，不再被四舍五入放行', () => {
  const clean = fitGroup(records.standards[1], CAP);
  const noisy = fitGroup(records.standards[2], CAP);
  assert.ok(clean.valid);
  assert.equal(noisy.valid, false);
  assert.ok(noisy.maxResidual > CAP && noisy.maxResidual < 4.5);
});

test('同温两组共量程不相容：最大分歧超过上限，整温度降级为仅提示', () => {
  const calibration = analyzeCalibration(records.standards, CAP);
  const t22 = calibration.authoritativeTemperature.get(22);
  assert.equal(t22.authoritative, false);
  assert.equal(t22.reason, 'same-temperature-group-exceeds-residual-cap');
  const mismatch = calibration.mismatches.find((m) => m.temperature === 22);
  assert.ok(mismatch.maxGap > CAP);
  assert.equal(mismatch.compatible, false);
  // 分歧点保留两路 hi 等效，不强行合并。
  const at17 = mismatch.rows.find((row) => row.lo === 17);
  assert.notEqual(at17.hiEquivalentA, at17.hiEquivalentB);
});

test('温升前后取不同标定：旧温度倍率不作用于新温度事件', () => {
  const calibration = analyzeCalibration(records.standards, CAP);
  const tempEvents = records.events.filter((event) => event.kind === 'temperature');
  const before = calibrationAtTick(calibration, tempEvents, 15);
  const after = calibrationAtTick(calibration, tempEvents, 19);
  assert.equal(before.status, 'no-temperature-yet');
  assert.equal(after.status, 'hint-only');
  assert.equal(after.temperature, 22);
});
