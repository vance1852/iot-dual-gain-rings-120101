// 确定性实时运行器：用同一 tick 时钟驱动虚拟头与采集服务。
// 每个 tick：设备推进 -> 事件喂给服务 -> 服务在回读时限内主动回读 -> 截止检查。
// 重接采集头（新温度/新工况）通过新的 session 完成，历史会话证据保留不覆盖。

import { VirtualHead } from './device.mjs';
import { AcquisitionService } from './collector.mjs';

export function runSession({ head, samples, scenarioEvents }, { label = 'session-0' } = {}) {
  const virtualHead = new VirtualHead(head, { samples, scenarioEvents });
  const service = new AcquisitionService(head);
  service.attachLocal(virtualHead);
  service.sessionLabel = label;

  const start = samples.ticks[0];
  const end = samples.ticks[samples.ticks.length - 1];

  for (let tick = start; tick <= end; tick += 1) {
    const { events, done } = virtualHead.step();
    if (done) break;
    for (const event of events) service.ingest(event);

    // 锁存可在触发时立即确认（设备允许预留未写入槽），但回读必须等整窗落环：
    // 在窗口结束 tick（触发后 post 个计数）发起，且不得晚于回读截止。
    for (const id of service.order) {
      const event = service.eventsById.get(id);
      const windowEnd = event.window[1];
      for (const lane of ['hi', 'lo']) {
        const laneState = event.lanes[lane];
        const confirmed = laneState.holds.some((node) => node.state === 'confirmed');
        const alreadyRead = laneState.reads.length > 0;
        if (confirmed && !alreadyRead && tick === windowEnd && tick <= laneState.deadline) {
          service.requestRead(id, lane);
        }
      }
    }
    service.tick(tick);
  }

  // 仿真域结束时仍 pending 的时限，按是否拿到回读做最终结算（截止点可能落在域之后）。
  service.settleDeadlines(end);

  return {
    label,
    service,
    snapshot: service.snapshot(),
    virtualHead,
  };
}

// 工程师重接采集头：另起一个会话，旧会话证据原样保留。
export function reconnectHead(previous, config) {
  const next = runSession(config, { label: `session-${previous.length}` });
  return [...previous, next];
}

// 放大锁存配额的成功流：用于演示三个事件两路窗口都能在回读时限内完整取得。
// 不改变规程原值，只在演示配置上单独提高配额并把样本域延伸到最晚回读截止之后，
// 避免把“配额/样本域受限”误当成程序缺陷。
export function runWithAdequateQuota(records) {
  const edgeTicks = records.events.filter((event) => event.kind === 'edge').map((event) => event.tick);
  const lastDue = Math.max(...edgeTicks) + records.head.readDue;
  const originalEnd = records.samples.ticks[records.samples.ticks.length - 1];
  const ticks = [...records.samples.ticks];
  const hi = [...records.samples.hi];
  const lo = [...records.samples.lo];
  // 延伸段填安静底噪，保证环有数据可写、窗口可回读。
  for (let tick = originalEnd + 1; tick <= lastDue; tick += 1) {
    ticks.push(tick);
    hi.push(records.head.noise + 1);
    lo.push(records.head.noise);
  }
  const neededPerWindow = (records.head.pre + records.head.post) * 2; // 两路各一个窗
  // 演示设备环长要超过整个样本域跨度，保证任意锁存窗内不发生槽位自重叠。
  const domainSpan = lastDue - ticks[0] + 1;
  const head = {
    ...records.head,
    holdSamples: neededPerWindow * edgeTicks.length,
    slots: Math.max(records.head.slots, domainSpan + 1),
  };
  const scenarioEvents = records.events.filter((event) => ['edge', 'temperature'].includes(event.kind));
  return runSession(
    { head, samples: { ticks, hi, lo }, scenarioEvents },
    { label: 'adequate-quota' },
  );
}
