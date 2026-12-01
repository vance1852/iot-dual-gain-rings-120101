// 锁存台账：两路合计占用 holdSamples 个样本配额，可同时锁不连续区间。
// 设备允许先为尚未写入的部分预留位置；重复触发不得再次消耗锁存空间。
// 一次长异常只能占自己那份配额，配额耗尽时拒绝新请求但不阻断后续事件处理。

import { rangeLength } from './range.mjs';

export class HoldLedger {
  constructor(quota, lanes) {
    this.quota = quota;
    this.lanes = lanes;
    this.used = 0;
    this.holds = new Map(); // id -> hold 记录
    this.rejections = [];
  }

  remaining() {
    return this.quota - this.used;
  }

  // 请求在某路锁存半开区间。dedupKey 相同（典型为触发 id）视为重复，直接复用既有锁存。
  request({ id, lane, range, requestTick, dedupKey = null }) {
    const existing = this.findDedup(dedupKey, lane);
    if (existing) {
      return {
        status: 'duplicate',
        hold: existing,
        reason: 'duplicate-trigger-reuses-latch',
      };
    }
    if (!this.lanes.includes(lane)) {
      return { status: 'rejected', reason: 'unknown-lane' };
    }
    const cost = rangeLength(range);
    if (cost > this.remaining()) {
      const rejection = {
        id,
        lane,
        range,
        requestTick,
        dedupKey,
        reason: 'hold-quota-exhausted',
        needed: cost,
        available: this.remaining(),
      };
      this.rejections.push(rejection);
      return { status: 'rejected', ...rejection };
    }
    const hold = {
      id,
      lane,
      range,
      requestTick,
      dedupKey,
      state: 'reserved', // reserved -> confirmed -> released
      confirmTick: null,
      reads: [],
    };
    this.holds.set(id, hold);
    this.used += cost;
    return { status: 'reserved', hold };
  }

  confirm(id, tick) {
    const hold = this.holds.get(id);
    if (!hold) return { status: 'unknown-hold', id };
    if (hold.state === 'released') return { status: 'already-released', hold };
    hold.state = 'confirmed';
    hold.confirmTick = tick;
    return { status: 'confirmed', hold };
  }

  attachRead(id, read) {
    const hold = this.holds.get(id);
    if (!hold) return { status: 'unknown-hold', id };
    hold.reads.push(read);
    return { status: 'attached', hold };
  }

  release(id, tick) {
    const hold = this.holds.get(id);
    if (!hold) return { status: 'unknown-hold', id };
    if (hold.state !== 'released') {
      hold.state = 'released';
      hold.releaseTick = tick;
      this.used -= rangeLength(hold.range);
    }
    return { status: 'released', hold };
  }

  findDedup(dedupKey, lane) {
    if (dedupKey === null) return null;
    for (const hold of this.holds.values()) {
      // 去重只在同一支路内生效：hi/lo 各有独立存储，必须分别锁存。
      if (hold.dedupKey === dedupKey && hold.lane === lane && hold.state !== 'released') {
        return hold;
      }
    }
    return null;
  }

  // 当前覆盖某路某 tick 的所有锁存（未释放）。
  activeHoldsCovering(lane, tick) {
    return [...this.holds.values()].filter(
      (hold) =>
        hold.state !== 'released' &&
        hold.lane === lane &&
        tick >= hold.range[0] &&
        tick < hold.range[1],
    );
  }
}
