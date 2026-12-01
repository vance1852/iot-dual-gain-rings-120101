// 采集分析引擎：把合成设备记录重放成可审计的逐事件取证报告。
// 判定只基于“已回读/已锁存”的证据；物理环里仍存在但没回读的样本不得当作证据。
// 三类判定：real-leak（真实漏光）、not-detected（有充分安静证据的未检出）、
// inconclusive（无法定论，必须附理由与丢失说明）。

import { RingBuffer } from './ring.mjs';
import { HoldLedger } from './hold.mjs';
import {
  analyzeCalibration,
  calibrationAtTick,
  toHiEquivalent,
} from './calibration.mjs';
import {
  describeRange,
  intersection,
  mergeRanges,
  rangeContains,
  rangeLength,
  rangesIntersect,
  subtractMany,
  tickSlot,
} from './range.mjs';

const LANES = ['hi', 'lo'];

export function analyzeRecords(records, { wireSessions = null } = {}) {
  const head = records.head;
  const events = records.events;
  const sampleIndex = buildSampleIndex(records.samples);

  const edges = [];
  const edgeById = new Map();
  const temperatureEvents = [];
  const holdEvents = [];
  const readEvents = [];
  const releaseEvents = [];
  const overwriteReports = [];
  for (const event of events) {
    if (event.kind === 'edge') {
      if (!edgeById.has(event.id)) {
        const edge = { ...event, duplicateTicks: [] };
        edgeById.set(event.id, edge);
        edges.push(edge);
      } else {
        edgeById.get(event.id).duplicateTicks.push(event.tick);
      }
    } else if (event.kind === 'temperature') temperatureEvents.push(event);
    else if (event.kind === 'hold') holdEvents.push(event);
    else if (event.kind === 'read') readEvents.push(event);
    else if (event.kind === 'release') releaseEvents.push(event);
    else if (event.kind === 'overwritten') overwriteReports.push(event);
  }

  const calibration = analyzeCalibration(records.standards ?? [], head.calibrationMaxResidual);
  const clipZones = computeClipZones(records.samples, head);

  const ring = new RingBuffer(head.slots, LANES);
  const ledger = new HoldLedger(head.holdSamples, LANES);
  const ringOverwrites = [];

  // 按设备记录的到达顺序驱动锁存台账（仅记录配额与状态，不直接操作环）。
  for (const event of holdEvents) {
    ledger.request({
      id: event.id,
      lane: event.lane,
      range: event.range,
      requestTick: event.requestTick,
      dedupKey: dedupForHold(event, edgeById, head),
    });
    ledger.confirm(event.id, event.tick);
  }

  // 物理环重演：在锁存确认 tick 按 holdId 钉住，在释放 tick 解开；
  // 多个锁存引用同一槽时各自独立，一个释放不影响另一个的证据副本。
  const confirmsByTick = new Map();
  for (const event of holdEvents) {
    if (!confirmsByTick.has(event.tick)) confirmsByTick.set(event.tick, []);
    confirmsByTick.get(event.tick).push(event);
  }
  const releasesByTick = new Map();
  for (const event of releaseEvents) {
    if (!releasesByTick.has(event.tick)) releasesByTick.set(event.tick, []);
    releasesByTick.get(event.tick).push(event);
  }

  const tickStart = records.samples.ticks[0];
  const tickEnd = records.samples.ticks[records.samples.ticks.length - 1] + 1;
  for (let tick = tickStart; tick < tickEnd; tick += 1) {
    for (const lane of LANES) {
      const before = ring.overwrites.length;
      ring.write(lane, tick);
      const entry = ring.overwrites[before];
      if (entry) ringOverwrites.push(entry);
    }
    for (const holdEvent of confirmsByTick.get(tick) ?? []) {
      ring.pin(holdEvent.lane, holdEvent.range, holdEvent.id);
    }
    for (const releaseEvent of releasesByTick.get(tick) ?? []) {
      const hold = ledger.holds.get(releaseEvent.id);
      if (hold) ring.unpin(hold.lane, hold.range, releaseEvent.id);
      ledger.release(releaseEvent.id, releaseEvent.tick);
    }
  }

  // 回读与锁存对账：每个 read 找到同路且包含其区间的锁存。
  const readBindings = readEvents.map((read) => {
    const hold = [...ledger.holds.values()].find(
      (candidate) =>
        candidate.lane === read.lane &&
        candidate.range[0] <= read.range[0] &&
        candidate.range[1] >= read.range[1],
    );
    if (hold) ledger.attachRead(hold.id, read);
    return { read, holdId: hold ? hold.id : null, protectedByLatch: Boolean(hold) };
  });

  const overwriteReconciliation = reconcileOverwrites(overwriteReports, ringOverwrites);

  const eventReports = edges.map((edge) =>
    buildEventReport({
      edge,
      head,
      sampleIndex,
      ring,
      ledger,
      readEvents,
      readBindings,
      clipZones,
      calibration,
      temperatureEvents,
      edgeById,
    }),
  );

  linkSharedQuiet(eventReports);

  const lossRecords = buildLossRecords({
    eventReports,
    overwriteReports,
    ringOverwrites,
    head,
    tickEnd,
  });

  const history = splitHistory(eventReports);

  return {
    head,
    sampleDomain: [tickStart, tickEnd],
    calibration: summarizeCalibration(calibration),
    clipZones,
    latch: {
      quota: head.holdSamples,
      used: ledger.used,
      holds: [...ledger.holds.values()].map(serializeHold),
      rejections: ledger.rejections,
    },
    ring: {
      slots: head.slots,
      derivedOverwrites: ringOverwrites,
      deviceOverwriteReports: overwriteReports,
      reconciliation: overwriteReconciliation,
    },
    readback: readBindings,
    events: eventReports,
    sharedQuietZones: buildSharedQuiet(eventReports),
    lossRecords,
    history,
    wire: wireSessions ? summarizeWire(wireSessions) : null,
  };
}

function dedupForHold(holdEvent, edgeById, head) {
  // 锁存区间由某个触发的前后窗生成时，用该触发 id 去重。
  for (const edge of edgeById.values()) {
    const window = [edge.tick - head.pre, edge.tick + head.post];
    if (
      rangesIntersect(holdEvent.range, window) &&
      holdEvent.requestTick >= edge.tick - 1 &&
      holdEvent.requestTick <= edge.tick + 2
    ) {
      return edge.id;
    }
  }
  return null;
}

function buildSampleIndex(samples) {
  const map = new Map();
  samples.ticks.forEach((tick, i) => {
    map.set(tick, { tick, hi: samples.hi[i], lo: samples.lo[i] });
  });
  return map;
}

function computeClipZones(samples, head) {
  const clippedTicks = [];
  samples.ticks.forEach((tick, i) => {
    if (samples.hi[i] >= head.max) clippedTicks.push(tick);
  });
  const raw = clippedTicks.map((tick) => [tick, tick + 1 + head.recovery]);
  const merged = mergeRanges(raw);
  return merged.map((range) => ({
    range,
    clipped: mergeRanges(clippedTicks.map((tick) => [tick, tick + 1])).filter(([s]) =>
      rangeContains(range, s),
    ),
    kind: 'clipping-and-recovery',
    reason: `hi 达到 ${head.max} 削顶，随后 ${head.recovery} 个恢复样本不可用于定量`,
  }));
}

function buildEventReport(context) {
  const {
    edge,
    head,
    sampleIndex,
    ring,
    readEvents,
    clipZones,
    calibration,
    temperatureEvents,
  } = context;
  const window = [edge.tick - head.pre, edge.tick + head.post];
  const laneEvidence = {};
  for (const lane of LANES) {
    laneEvidence[lane] = buildLaneEvidence({
      lane,
      window,
      head,
      sampleIndex,
      ring,
      readEvents,
      clipZones,
    });
  }

  const calib = calibrationAtTick(calibration, temperatureEvents, edge.tick);
  applyCalibration(laneEvidence.lo, calib, head, calibration);

  const verdict = decideVerdict({ window, laneEvidence, calib, head, edge });
  const quiet = assessQuiet({ window, laneEvidence, head });
  const deadline = assessDeadline({ edge, window, readEvents, head });

  return {
    id: edge.id,
    triggerTick: edge.tick,
    window,
    duplicateTriggerTicks: edge.duplicateTicks,
    lanes: laneEvidence,
    calibration: serializeCalibContext(calib),
    clipZonesIntersecting: clipZones
      .filter((zone) => rangesIntersect(zone.range, window))
      .map((zone) => intersection(zone.range, window)),
    verdict,
    quietEvidence: quiet,
    readbackDeadline: deadline,
    sharedWith: [],
  };
}

function buildLaneEvidence({ lane, window, head, sampleIndex, ring, readEvents, clipZones }) {
  const coveringReads = readEvents.filter(
    (read) => read.lane === lane && rangesIntersect(read.range, window),
  );
  const readRanges = mergeRanges(coveringReads.map((read) => read.range));
  const readInside = mergeRanges(readRanges.map((range) => intersection(range, window))).filter(
    Boolean,
  );
  const missing = subtractMany(window, readInside);

  const samples = [];
  for (let tick = window[0]; tick < window[1]; tick += 1) {
    const point = sampleIndex.get(tick);
    const value = point ? point[lane] : null;
    const inReadback = readInside.some((range) => rangeContains(range, tick));
    const resident = ring.residentTick(lane, tick);
    const sample = {
      tick,
      slot: tickSlot(tick, head.slots),
      rawCount: value,
      inReadback,
      residentInRing: resident,
      trustworthy: false,
      flags: [],
    };
    if (lane === 'hi') {
      if (value !== null && value >= head.max) sample.flags.push('clipped');
      const inRecovery = clipZones.some(
        (zone) => rangeContains(zone.range, tick) && value !== null && value < head.max,
      );
      if (inRecovery) sample.flags.push('recovery');
      sample.trustworthy = inReadback && value !== null && sample.flags.length === 0;
    } else {
      if (value !== null && value <= head.noise) sample.flags.push('below-noise-floor');
      // lo 原始计数本身可信，但 noise 内没有光强分辨力。
      sample.trustworthy = inReadback && value !== null && value > head.noise;
    }
    samples.push(sample);
  }

  return {
    lane,
    readRanges: readInside,
    readSources: coveringReads.map((read) => ({ atTick: read.tick, range: read.range })),
    missingRanges: missing,
    fullyReadBack: missing.length === 0,
    samples,
  };
}

function applyCalibration(loEvidence, calib, head, calibration) {
  if (calib.status !== 'authoritative') {
    // 非权威：用所有通过残差上限的候选标定给出包络，只在包络一致越限时才采信。
    // 旧温度倍率也只作为包络中的一个提示，不作为当次权威。
    const candidates = calibration.standards.filter((standard, index) =>
      calibration.groups[index].valid);
    for (const sample of loEvidence.samples) {
      if (sample.rawCount === null || sample.rawCount <= head.noise) continue;
      const equivalents = candidates
        .map((standard) => toHiEquivalent(standard, sample.rawCount))
        .filter((value) => value !== null);
      if (equivalents.length) {
        sample.hiEquivalent = {
          status: 'hint-envelope',
          min: Math.min(...equivalents),
          max: Math.max(...equivalents),
        };
      }
    }
    return;
  }
  for (const sample of loEvidence.samples) {
    if (sample.rawCount === null || sample.rawCount <= head.noise) continue;
    sample.hiEquivalent = {
      status: 'authoritative',
      value: toHiEquivalent(calib.standard, sample.rawCount),
    };
  }
}

function decideVerdict({ window, laneEvidence, calib, head }) {
  const reasons = [];
  let positive = false;

  // hi 支路：可信且高于漏光门槛，或削顶本身即证明超量程强光。
  for (const sample of laneEvidence.hi.samples) {
    if (!sample.inReadback) continue;
    if (sample.flags.includes('clipped')) {
      positive = true;
      reasons.push({
        code: 'hi-clipped',
        tick: sample.tick,
        detail: `hi 削顶于 ${head.max}，光强超过高量程上限，无法定量`,
      });
    } else if (sample.trustworthy && sample.rawCount >= head.leakMinHiEquivalent) {
      positive = true;
      reasons.push({
        code: 'hi-above-threshold',
        tick: sample.tick,
        rawCount: sample.rawCount,
        detail: `hi 原始计数 ${sample.rawCount} ≥ 门槛 ${head.leakMinHiEquivalent}`,
      });
    }
  }

  // lo 支路：noise 以上才有分辨力；用标定包络判断是否稳健越限。
  let calibrationBlocked = false;
  for (const sample of laneEvidence.lo.samples) {
    if (!sample.inReadback || sample.flags.includes('below-noise-floor')) continue;
    const equivalent = sample.hiEquivalent;
    if (!equivalent) {
      calibrationBlocked = true;
      continue;
    }
    if (equivalent.status === 'authoritative') {
      if (equivalent.value >= head.leakMinHiEquivalent) {
        positive = true;
        reasons.push({
          code: 'lo-mapped-above-threshold',
          tick: sample.tick,
          rawCount: sample.rawCount,
          hiEquivalent: equivalent.value,
          detail: `lo 原始 ${sample.rawCount} 权威换算 ${equivalent.value} ≥ 门槛`,
        });
      }
    } else if (equivalent.min >= head.leakMinHiEquivalent) {
      positive = true;
      reasons.push({
        code: 'lo-envelope-above-threshold',
        tick: sample.tick,
        rawCount: sample.rawCount,
        envelope: [equivalent.min, equivalent.max],
        detail: `lo 原始 ${sample.rawCount} 在全部候选标定下 hi 等效仍 ≥ 门槛`,
      });
    } else if (equivalent.max >= head.leakMinHiEquivalent) {
      calibrationBlocked = true;
      reasons.push({
        code: 'lo-envelope-straddles-threshold',
        tick: sample.tick,
        rawCount: sample.rawCount,
        envelope: [equivalent.min, equivalent.max],
        detail: '候选标定分歧使该样本是否越限无法定论',
      });
    }
  }

  if (positive) {
    return {
      outcome: 'real-leak',
      reasons,
      calibrationStatus: calib.status,
      quantifiablePeak: peakQuantifiable(laneEvidence, head),
    };
  }

  // 未检出：窗口两路都完整回读，所有可信证据都在门槛/noise 以下，且没有削顶恢复盲区。
  const hiComplete = laneEvidence.hi.fullyReadBack;
  const loComplete = laneEvidence.lo.fullyReadBack;
  const hiBlind = laneEvidence.hi.samples.some(
    (sample) => sample.inReadback && (sample.flags.includes('clipped') || sample.flags.includes('recovery')),
  );
  const hiQuiet = laneEvidence.hi.samples
    .filter((sample) => sample.inReadback && sample.trustworthy)
    .every((sample) => sample.rawCount < head.leakMinHiEquivalent);
  const loQuiet = laneEvidence.lo.samples
    .filter((sample) => sample.inReadback && sample.trustworthy)
    .every((sample) => {
      const upper = sample.hiEquivalent?.max ?? sample.hiEquivalent?.value ?? null;
      // 标定失效时 lo 越界样本不能支撑“未检出”。
      if (upper === null) return false;
      return upper < head.leakMinHiEquivalent;
    });

  if (hiComplete && loComplete && !hiBlind && hiQuiet && loQuiet && !calibrationBlocked) {
    return {
      outcome: 'not-detected',
      reasons: [{ code: 'full-window-quiet', detail: '窗口完整回读且可信证据全部低于漏光门槛' }],
      calibrationStatus: calib.status,
    };
  }

  // 其余一切都归无法定论，并逐条解释缺什么证据。
  const inconclusiveReasons = [...reasons];
  if (!hiComplete) {
    inconclusiveReasons.push({
      code: 'hi-readback-incomplete',
      missing: laneEvidence.hi.missingRanges,
      detail: `hi 未回读子区间 ${laneEvidence.hi.missingRanges.map(describeRange).join(',')}`,
    });
  }
  if (!loComplete) {
    inconclusiveReasons.push({
      code: 'lo-readback-incomplete',
      missing: laneEvidence.lo.missingRanges,
      detail: `lo 未回读子区间 ${laneEvidence.lo.missingRanges.map(describeRange).join(',')}`,
    });
  }
  if (hiBlind) {
    inconclusiveReasons.push({
      code: 'hi-clipping-recovery-blind',
      detail: 'hi 削顶/恢复期内不得插补确定光强',
    });
  }
  if (calibrationBlocked) {
    inconclusiveReasons.push({
      code: 'calibration-not-authoritative',
      detail:
        calib.status === 'hint-only'
          ? `温度 ${calib.temperature}℃ 标定不相容，旧倍率仅作提示`
          : '缺少可用共量程标定',
    });
  }
  return {
    outcome: 'inconclusive',
    reasons: inconclusiveReasons,
    calibrationStatus: calib.status,
  };
}

function peakQuantifiable(laneEvidence, head) {
  const hiTrustworthy = laneEvidence.hi.samples
    .filter((sample) => sample.inReadback && sample.trustworthy)
    .map((sample) => sample.rawCount);
  const clipped = laneEvidence.hi.samples.some(
    (sample) => sample.inReadback && sample.flags.includes('clipped'),
  );
  return {
    maxTrustworthyHi: hiTrustworthy.length ? Math.max(...hiTrustworthy) : null,
    clipped,
    detail: clipped ? '峰值落入削顶区，只能给可信下限，不能给确定峰值' : undefined,
    threshold: head.leakMinHiEquivalent,
  };
}

function assessQuiet({ window, laneEvidence, head }) {
  // 安静证据：回读样本中 hi 可信且低于门槛，或 lo 处于 noise 内/换算后低于门槛。
  const quietTicks = new Set();
  const evidence = [];
  for (const lane of LANES) {
    for (const sample of laneEvidence[lane].samples) {
      if (!sample.inReadback) continue;
      let quiet = false;
      if (lane === 'hi') {
        quiet = sample.trustworthy && sample.rawCount < head.leakMinHiEquivalent;
      } else if (sample.flags.includes('below-noise-floor')) {
        quiet = true; // noise 内不能声称有光，可作安静旁证但非光强证据
      } else if (sample.hiEquivalent) {
        const upper = sample.hiEquivalent.max ?? sample.hiEquivalent.value;
        quiet = upper < head.leakMinHiEquivalent;
      }
      if (quiet) {
        quietTicks.add(sample.tick);
        evidence.push({ lane, tick: sample.tick, rawCount: sample.rawCount });
      }
    }
  }
  const quietRanges = mergeRanges([...quietTicks].map((tick) => [tick, tick + 1]));
  return {
    hasQuietEvidence: quietTicks.size > 0,
    quietRanges,
    samples: evidence,
    // 安静区是否完整覆盖前窗（触发前 pre 个计数）。
    coversFullPreWindow: quietRanges.some(
      (range) => range[0] <= window[0] && range[1] >= window[0] + head.pre,
    ),
  };
}

function assessDeadline({ edge, window, readEvents, head }) {
  const due = edge.tick + head.readDue;
  const perLane = {};
  for (const lane of LANES) {
    // 只认覆盖本事件窗口的回读；仅边缘相交的邻居事件回读不算本事件取证。
    const reads = readEvents.filter(
      (read) =>
        read.lane === lane &&
        read.range[0] <= window[0] &&
        read.range[1] >= window[1],
    );
    if (!reads.length) {
      perLane[lane] = { status: 'never-read', due };
      continue;
    }
    const late = reads.filter((read) => read.tick > due);
    perLane[lane] = {
      status: late.length ? 'late' : 'on-time',
      due,
      readTicks: reads.map((read) => read.tick),
      late: late.map((read) => read.tick),
    };
  }
  return perLane;
}

function linkSharedQuiet(eventReports) {
  for (let i = 0; i < eventReports.length; i += 1) {
    for (let j = i + 1; j < eventReports.length; j += 1) {
      const a = eventReports[i];
      const b = eventReports[j];
      // 相邻触发共享的安静证据 = 后一事件的前窗 与 前一事件已锁窗口 的重叠。
      const later = a.triggerTick <= b.triggerTick ? b : a;
      const earlier = a.triggerTick <= b.triggerTick ? a : b;
      const shared = intersection([later.window[0], later.triggerTick], earlier.window);
      if (shared && rangeLength(shared) > 0) {
        earlier.sharedWith.push({ event: later.id, range: shared });
        later.sharedWith.push({ event: earlier.id, range: shared });
      }
    }
  }
}

function buildSharedQuiet(eventReports) {
  const seen = new Set();
  const zones = [];
  for (const report of eventReports) {
    for (const link of report.sharedWith) {
      const key = [report.id, link.event].sort().join('+') + `@${link.range.join(',')}`;
      if (seen.has(key)) continue;
      seen.add(key);
      zones.push({ range: link.range, events: [report.id, link.event].sort() });
    }
  }
  return zones;
}

function buildLossRecords({ eventReports, overwriteReports, ringOverwrites, head, tickEnd }) {
  const records = [];
  // 设备显式上报的覆盖。
  for (const report of overwriteReports) {
    const affected = eventReports
      .filter((event) => {
        const laneEvidence = event.lanes[report.lane];
        return laneEvidence.readRanges.some((range) => rangesIntersect(range, report.prior)) ||
          rangesIntersect(event.window, report.prior);
      })
      .map((event) => event.id);
    records.push({
      source: 'device-overwritten-report',
      lane: report.lane,
      atTick: report.tick,
      lostRange: report.prior,
      affectedEvents: affected,
      impact: impactText(report.lane, report.prior, eventReports, head),
    });
  }
  // 环几何推导出、但设备尚未显式上报的覆盖（去重）。
  const reported = new Set(
    overwriteReports.map((report) => `${report.lane}:${report.prior[0]}:${report.prior[1]}`),
  );
  for (const overwrite of ringOverwrites) {
    const key = `${overwrite.lane}:${overwrite.displaced}:${overwrite.displaced + 1}`;
    if (reported.has(key)) continue;
    const range = [overwrite.displaced, overwrite.displaced + 1];
    const affected = eventReports
      .filter((event) => rangesIntersect(event.window, range))
      .map((event) => event.id);
    records.push({
      source: 'ring-derived-overwrite',
      lane: overwrite.lane,
      atTick: overwrite.tick,
      lostRange: range,
      affectedEvents: affected,
      impact: impactText(overwrite.lane, range, eventReports, head),
    });
  }
  // 从未锁存/回读的事件窗口：仿真域结束时仍在环里但无保护，标注为待覆盖风险。
  for (const event of eventReports) {
    for (const lane of LANES) {
      const evidence = event.lanes[lane];
      if (evidence.fullyReadBack) continue;
      records.push({
        source: 'unlatched-window',
        lane,
        atTick: tickEnd,
        lostRange: evidence.missingRanges,
        affectedEvents: [event.id],
        impact: `事件 ${event.id} 的 ${lane} 路窗口未锁存回读，证据只存在于物理环，后续回卷将永久丢失`,
      });
    }
  }
  return records;
}

function impactText(lane, range, eventReports, head) {
  const hits = eventReports.filter((event) => rangesIntersect(event.window, range));
  if (!hits.length) {
    return `${lane} 路 ${describeRange(range)} 不在任何事件最小窗内，丢失的是更深的触发前安静旁证`;
  }
  return hits
    .map((event) => {
      const evidence = event.lanes[lane];
      const stillRead = evidence.readRanges.some((read) => rangesIntersect(read, range));
      return `事件 ${event.id}：${stillRead ? '锁存副本已回读，判定证据不受影响，但物理环原件丢失' : '该区间无回读副本，丢失' + lane + '路原始计数'}（门槛 ${head.leakMinHiEquivalent}）`;
    })
    .join('；');
}

function splitHistory(eventReports) {
  return {
    // 有完整前窗安静证据的事件，与只剩丢失记录的历史分开归档。
    withQuietEvidence: eventReports
      .filter((event) => event.quietEvidence.coversFullPreWindow)
      .map((event) => event.id),
    lossOnly: eventReports
      .filter((event) => !event.quietEvidence.coversFullPreWindow)
      .map((event) => event.id),
  };
}

function reconcileOverwrites(deviceReports, ringOverwrites) {
  const ringSet = new Set(
    ringOverwrites.map((entry) => `${entry.lane}:${entry.displaced}`),
  );
  const unmatched = [];
  for (const report of deviceReports) {
    for (let tick = report.prior[0]; tick < report.prior[1]; tick += 1) {
      if (!ringSet.has(`${report.lane}:${tick}`)) {
        unmatched.push({ source: 'device', lane: report.lane, tick });
      }
    }
  }
  return {
    consistent: unmatched.length === 0,
    unmatched,
    ringDerivedCount: ringOverwrites.length,
    deviceReportedCount: deviceReports.length,
  };
}

function summarizeCalibration(calibration) {
  return {
    groups: calibration.groups,
    mismatches: calibration.mismatches,
    authoritativeTemperatures: [...calibration.authoritativeTemperature.entries()].map(
      ([temperature, entry]) => ({
        temperature,
        authoritative: entry.authoritative,
        reason: entry.reason ?? null,
      }),
    ),
  };
}

function serializeCalibContext(calib) {
  if (calib.status === 'authoritative') {
    return {
      status: 'authoritative',
      temperature: calib.temperature,
      gain: calib.group.gain,
      offset: calib.group.offset,
      maxResidual: calib.group.maxResidual,
    };
  }
  if (calib.status === 'hint-only') {
    return {
      status: 'hint-only',
      temperature: calib.temperature,
      reason: calib.reason,
    };
  }
  return { status: 'no-temperature-yet' };
}

function serializeHold(hold) {
  return {
    id: hold.id,
    lane: hold.lane,
    range: hold.range,
    requestTick: hold.requestTick,
    confirmTick: hold.confirmTick,
    state: hold.state,
    dedupKey: hold.dedupKey,
    reads: hold.reads.map((read) => ({ atTick: read.tick, range: read.range })),
  };
}

function summarizeWire(wireSessions) {
  return {
    sessions: wireSessions.length,
    recordsPerSession: wireSessions.map((chunks) => chunks.length),
  };
}
