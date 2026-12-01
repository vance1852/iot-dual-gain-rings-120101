// 命令行入口：
//   node service.mjs replay [资料目录]   重放合成设备记录并输出逐事件取证报告
//   node service.mjs live [资料目录]     用虚拟采集头+采集服务跑一遍确定性实时采集
//   node service.mjs demo [资料目录]     放大配额/环长的成功流，演示三事件两路完整回读
//   node service.mjs summary [资料目录]  只输出判定与丢失摘要
// 报告中的波形区间均带量程标记与原始计数引用；无法定论处逐条说明缺失证据。

import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { readInput } from './input.mjs';
import { analyzeRecords } from './analyze.mjs';
import { ingestSessions } from './wire.mjs';
import { runSession, runWithAdequateQuota } from './live.mjs';
import { describeRange } from './range.mjs';

const OUTCOME_LABEL = {
  'real-leak': '真实漏光',
  'not-detected': '未检出',
  inconclusive: '无法定论',
};

export function renderReport(report) {
  const lines = [];
  lines.push('== 双量程触发取证报告 ==');
  lines.push(`采样域 ${describeRange(report.sampleDomain)}，环长 ${report.head.slots}，锁存配额 ${report.latch.used}/${report.latch.quota}`);
  lines.push('');
  lines.push('-- 标定 --');
  for (const group of report.calibration.groups) {
    lines.push(
      `温度 ${group.temperature}℃ 标样 ticks [${group.ticks}]：` +
        (group.valid
          ? `通过（最大残差 ${fmt(group.maxResidual)} ≤ ${group.residualCap}），gain=${fmt(group.gain)} offset=${fmt(group.offset)}`
          : `超残差上限（最大残差 ${fmt(group.maxResidual)} > ${group.residualCap}）`),
    );
  }
  for (const mismatch of report.calibration.mismatches) {
    lines.push(
      `同温 ${mismatch.temperature}℃ 两组共量程${mismatch.compatible ? '相容' : '不相容'}：` +
        `最大分歧 ${fmt(mismatch.maxGap)}（上限 ${mismatch.cap}），两路原计数均保留，倍率仅作提示`,
    );
  }
  lines.push('');
  lines.push('-- 削顶/恢复不可判区 --');
  for (const zone of report.clipZones) {
    lines.push(`${describeRange(zone.range)} ${zone.reason}`);
  }
  lines.push('');

  for (const event of report.events) {
    lines.push(`-- 事件 ${event.id}（触发 tick ${event.triggerTick}，最小窗 ${describeRange(event.window)}）--`);
    lines.push(`判定：${OUTCOME_LABEL[event.verdict.outcome]}（标定状态：${event.verdict.calibrationStatus}）`);
    if (event.duplicateTriggerTicks.length) {
      lines.push(`重复触发 tick [${event.duplicateTriggerTicks}]：复用既有锁存，未再消耗配额`);
    }
    for (const lane of ['hi', 'lo']) {
      const evidence = event.lanes[lane];
      lines.push(
        `  ${lane} 路回读区间 ${evidence.readRanges.map(describeRange).join(' ') || '无'}` +
          `，未回读 ${evidence.missingRanges.map(describeRange).join(' ') || '无'}`,
      );
      const refs = evidence.samples
        .filter((sample) => sample.inReadback && sample.rawCount !== null)
        .map((sample) => {
          const flags = sample.flags.length ? `(${sample.flags.join(',')})` : '';
          const mapped = sample.hiEquivalent
            ? `=${sample.hiEquivalent.status === 'authoritative'
                ? fmt(sample.hiEquivalent.value)
                : `[${fmt(sample.hiEquivalent.min)},${fmt(sample.hiEquivalent.max)}]`}hi`
            : '';
          return `t${sample.tick}/s${sample.slot}:${sample.rawCount}${flags}${mapped}`;
        });
      if (refs.length) lines.push(`    原计数引用 ${refs.join(' ')}`);
    }
    for (const zone of event.clipZonesIntersecting) {
      lines.push(`  窗口内削顶/恢复盲区 ${describeRange(zone)}：不得插补确定光强`);
    }
    if (event.verdict.quantifiablePeak) {
      const peak = event.verdict.quantifiablePeak;
      lines.push(
        `  峰值：可信 hi 上限 ${peak.maxTrustworthyHi}，门槛 ${peak.threshold}` +
          (peak.clipped ? '；峰值削顶，只能给下限' : ''),
      );
    }
    lines.push(
      `  前窗安静证据：${event.quietEvidence.coversFullPreWindow ? '完整覆盖' : '不完整'}，` +
        `安静区间 ${event.quietEvidence.quietRanges.map(describeRange).join(' ') || '无'}`,
    );
    for (const lane of ['hi', 'lo']) {
      const deadline = event.readbackDeadline[lane];
      lines.push(`  ${lane} 回读时限 tick<=${deadline.due}：${deadline.status}`);
    }
    if (event.sharedWith.length) {
      lines.push(`  共享触发前区间：${event.sharedWith.map((link) => `${link.event}@${describeRange(link.range)}`).join('，')}`);
    }
    for (const reason of event.verdict.reasons) {
      lines.push(`  理由 [${reason.code}] ${reason.detail ?? ''}`);
    }
    lines.push('');
  }

  lines.push('-- 放弃/丢失的回读与证据影响 --');
  for (const loss of report.lossRecords) {
    const rangeText = Array.isArray(loss.lostRange[0])
      ? loss.lostRange.map(describeRange).join(' ')
      : describeRange(loss.lostRange);
    lines.push(`[${loss.source}] ${loss.lane} 路 ${rangeText}（tick ${loss.atTick}）-> ${loss.impact}`);
  }
  lines.push('');
  lines.push('-- 历史分档 --');
  lines.push(`有完整安静证据：${report.history.withQuietEvidence.join(', ') || '无'}`);
  lines.push(`只有丢失记录：${report.history.lossOnly.join(', ') || '无'}`);
  return lines.join('\n');
}

function fmt(value) {
  if (value === null || value === undefined) return 'n/a';
  return Number.isInteger(value) ? String(value) : value.toFixed(2);
}

async function loadWire(folder) {
  try {
    return JSON.parse(await readFile(resolve(folder, 'wire.json'), 'utf8'));
  } catch {
    return null;
  }
}

async function main() {
  const [command = 'replay', folderArg = 'fixtures'] = process.argv.slice(2);
  const folder = resolve(folderArg);
  const { records } = await readInput(folder);

  if (command === 'live') {
    const scenarioEvents = records.events.filter((event) =>
      ['edge', 'temperature'].includes(event.kind));
    const result = runSession({
      head: records.head,
      samples: records.samples,
      scenarioEvents,
    });
    console.log(JSON.stringify({ mode: 'live', ...result.snapshot }, null, 2));
    return;
  }

  if (command === 'demo') {
    // 放大配额/环长的成功流：演示三事件两路在时限内完整回读（不改规程原值）。
    const result = runWithAdequateQuota(records);
    console.log(JSON.stringify({
      mode: 'demo-adequate-quota',
      slots: result.virtualHead.head.slots,
      holdQuota: result.virtualHead.head.holdSamples,
      missedDeadlines: result.snapshot.missedDeadlines,
      events: result.snapshot.events.map((event) => ({
        id: event.id,
        lanes: Object.fromEntries(['hi', 'lo'].map((lane) => [
          lane,
          {
            points: event.lanes[lane].reads[0]?.points.length ?? 0,
            lost: event.lanes[lane].reads[0]?.lost ?? [],
            deadline: event.lanes[lane].deadlineStatus,
          },
        ])),
      })),
    }, null, 2));
    return;
  }

  const wire = await loadWire(folder);
  let wireSummary = null;
  if (wire) {
    const ingested = ingestSessions(wire);
    wireSummary = {
      sessions: ingested.sessionCount,
      envelopes: ingested.envelopes.length,
      perSession: ingested.envelopes.reduce((acc, envelope) => {
        acc[envelope.sessionIndex] = (acc[envelope.sessionIndex] ?? 0) + 1;
        return acc;
      }, {}),
    };
  }
  const report = analyzeRecords(records, { wireSessions: wire });
  if (wireSummary) report.wire = wireSummary;

  if (command === 'summary') {
    console.log(JSON.stringify({
      outcomes: report.events.map((event) => ({
        id: event.id,
        outcome: event.verdict.outcome,
        reasons: event.verdict.reasons.map((reason) => reason.code),
      })),
      history: report.history,
      latch: report.latch.used,
      lossRecords: report.lossRecords.length,
      wire: report.wire,
    }, null, 2));
    return;
  }

  console.log(renderReport(report));
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  main().catch((error) => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
