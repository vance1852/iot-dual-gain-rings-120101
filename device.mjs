// 虚拟采集头（设备端）：同一 ADC 时钟驱动 hi/lo 两路循环缓冲与触发器。
// 设备维护自己的锁存配额与环槽，采集服务通过行分隔 JSON 指令请求锁存/回读。
// 设计为可确定性驱动：每个 tick 由 step() 推进，便于测试与回放，不依赖墙钟。

import { RingBuffer } from './ring.mjs';
import { HoldLedger } from './hold.mjs';
import { tickSlot } from './range.mjs';
import { encodeFrame } from './wire.mjs';

const LANES = ['hi', 'lo'];

export class VirtualHead {
  constructor(head, { samples, scenarioEvents = [] } = {}) {
    this.head = head;
    this.ring = new RingBuffer(head.slots, LANES);
    this.ledger = new HoldLedger(head.holdSamples, LANES);
    this.samples = samples; // { ticks, hi, lo }
    this.sampleByTick = new Map(samples.ticks.map((tick, i) => [tick, { hi: samples.hi[i], lo: samples.lo[i] }]));
    this.scenarioEvents = [...scenarioEvents].sort((a, b) => a.tick - b.tick);
    this.tick = samples.ticks[0] - 1;
    this.lastTick = samples.ticks[samples.ticks.length - 1];
    this.holdSeq = 1;
    this.temperature = null;
    this.emitted = []; // 已发出的设备事件（供测试断言）
  }

  valueAt(lane, tick) {
    return this.sampleByTick.get(tick)?.[lane] ?? null;
  }

  // 推进一个采样计数：两路各写一环槽，触发该 tick 的场景事件。
  step() {
    if (this.tick >= this.lastTick) return { done: true };
    this.tick += 1;
    const events = [];
    for (const lane of LANES) {
      const result = this.ring.write(lane, this.tick);
      if (result.displaced !== null && !result.pinned) {
        events.push(this.emit({
          device: 'head',
          kind: 'overwritten',
          tick: this.tick,
          lane,
          prior: [result.displaced, result.displaced + 1],
        }));
      }
    }
    for (const scenario of this.scenarioEvents.filter((event) => event.tick === this.tick)) {
      if (scenario.kind === 'edge') {
        events.push(this.emit({ device: 'trig', kind: 'edge', tick: this.tick, id: scenario.id }));
      } else if (scenario.kind === 'temperature') {
        this.temperature = scenario.value;
        events.push(this.emit({ device: 'head', kind: 'temperature', tick: this.tick, value: scenario.value }));
      }
    }
    return { done: false, tick: this.tick, events };
  }

  emit(record) {
    this.emitted.push(record);
    return record;
  }

  nextHoldId() {
    const id = `h${this.holdSeq}`;
    this.holdSeq += 1;
    return id;
  }

  // 处理采集服务指令。返回零或多个应答/异步事件帧。
  handleCommand(command) {
    switch (command.cmd) {
      case 'hold':
        return this.handleHold(command);
      case 'read':
        return this.handleRead(command);
      case 'release':
        return this.handleRelease(command);
      case 'status':
        return [{ device: 'head', kind: 'status', tick: this.tick, temperature: this.temperature,
          holdUsed: this.ledger.used, holdQuota: this.head.holdSamples }];
      default:
        return [{ device: 'head', kind: 'error', tick: this.tick, reason: `unknown-cmd:${command.cmd}` }];
    }
  }

  handleHold(command) {
    const { lane, range, requestTick = this.tick, dedupKey = null } = command;
    const result = this.ledger.request({
      id: command.id ?? this.nextHoldId(),
      lane,
      range,
      requestTick,
      dedupKey,
    });
    if (result.status === 'duplicate') {
      return [{
        device: 'head',
        kind: 'hold-duplicate',
        tick: this.tick,
        lane,
        range,
        reused: result.hold.id,
        reason: result.reason,
      }];
    }
    if (result.status === 'rejected') {
      return [{ device: 'head', kind: 'hold-rejected', tick: this.tick, lane, range,
        requestTick, dedupKey, reason: result.reason,
        needed: result.needed, available: result.available }];
    }
    const hold = result.hold;
    this.ledger.confirm(hold.id, this.tick);
    this.ring.pin(lane, range, hold.id);
    return [{
      device: 'head',
      kind: 'hold',
      id: hold.id,
      lane,
      range,
      requestTick,
      tick: this.tick,
      dedupKey,
    }];
  }

  handleRead(command) {
    const { lane, range } = command;
    const hold = [...this.ledger.holds.values()].find(
      (candidate) =>
        candidate.state !== 'released' &&
        candidate.lane === lane &&
        candidate.range[0] <= range[0] &&
        candidate.range[1] >= range[1],
    );
    if (!hold) {
      return [{ device: 'head', kind: 'read-rejected', tick: this.tick, lane, range,
        reason: 'range-not-latched' }];
    }
    const points = [];
    const lost = [];
    for (let tick = range[0]; tick < range[1]; tick += 1) {
      const value = this.valueAt(lane, tick);
      if (value === null || !this.ring.residentTick(lane, tick)) {
        lost.push(tick);
      } else {
        points.push({ tick, slot: tickSlot(tick, this.head.slots), rawCount: value });
      }
    }
    this.ledger.attachRead(hold.id, { tick: this.tick, lane, range });
    return [{
      device: 'head',
      kind: 'read',
      lane,
      range,
      tick: this.tick,
      holdId: hold.id,
      points,
      lost,
    }];
  }

  handleRelease(command) {
    const hold = this.ledger.holds.get(command.id);
    if (!hold) return [{ device: 'head', kind: 'error', tick: this.tick, reason: 'unknown-hold' }];
    this.ring.unpin(hold.lane, hold.range, hold.id);
    this.ledger.release(command.id, this.tick);
    return [{ device: 'head', kind: 'release', id: command.id, lane: hold.lane, tick: this.tick }];
  }
}

// 把虚拟头接到一个 duplex socket（服务端模式：采集头监听，采集服务连入）。
export function attachHeadSocket(head, socket) {
  const assembler = createLineAssembler((line) => {
    let command;
    try {
      command = JSON.parse(line);
    } catch (error) {
      socket.write(encodeFrame({ device: 'head', kind: 'error', reason: `bad-json:${error.message}` }));
      return;
    }
    for (const reply of head.handleCommand(command)) {
      socket.write(encodeFrame(reply));
    }
  });
  socket.on('data', (chunk) => assembler.push(chunk));
  socket.on('end', () => assembler.flush());
  return {
    pushEvent(record) {
      socket.write(encodeFrame(record));
    },
  };
}

function createLineAssembler(onLine) {
  let carry = '';
  return {
    push(chunk) {
      carry += chunk.toString('utf8');
      let newline = carry.indexOf('\n');
      while (newline >= 0) {
        const line = carry.slice(0, newline);
        carry = carry.slice(newline + 1);
        if (line) onLine(line);
        newline = carry.indexOf('\n');
      }
    },
    flush() {
      if (carry) onLine(carry);
      carry = '';
    },
  };
}
