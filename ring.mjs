// 双支路共享 ADC 时钟的循环缓冲模型。
// 每个 tick 两路各写一个槽；未被任何锁存保护的槽在回卷时被新样本覆盖。
// 锁存是独立证据副本：按 holdId 钉住，多个锁存可引用同一槽，
// 任一锁存释放不影响其它锁存仍持有的副本。

import { displacedTick, tickSlot } from './range.mjs';

export class RingBuffer {
  constructor(slots, lanes) {
    this.slots = slots;
    this.lanes = lanes;
    // 每路每槽当前存放的样本 tick；null 表示尚未写过。
    this.occupant = Object.fromEntries(lanes.map((lane) => [lane, new Array(slots).fill(null)]));
    // 每路每槽的锁存集合（holdId）；集合非空时回卷不覆盖原件。
    this.pins = Object.fromEntries(lanes.map((lane) => [lane, new Array(slots).fill(null).map(() => new Set())]));
    // 覆盖日志：{ lane, tick(发生写入的计数), displaced(被挤出的 tick), slot }
    this.overwrites = [];
  }

  write(lane, tick) {
    const slot = tickSlot(tick, this.slots);
    const displaced = displacedTick(tick, this.slots);
    const current = this.occupant[lane][slot];
    const pinned = this.pins[lane][slot].size > 0;
    if (current !== null && !pinned) {
      // 无锁存保护：回卷覆盖原件并留痕。
      this.overwrites.push({ lane, tick, displaced: current, slot });
      this.occupant[lane][slot] = tick;
    } else if (current === null) {
      // 环槽首次写入。
      this.occupant[lane][slot] = tick;
    }
    // 被钉住时原件保持不变：新计数进不了该槽，锁存副本可继续回读。
    return { slot, displaced, pinned };
  }

  tick(tick) {
    return this.lanes.map((lane) => this.write(lane, tick));
  }

  pin(lane, range, holdId) {
    for (let tick = range[0]; tick < range[1]; tick += 1) {
      this.pins[lane][tickSlot(tick, this.slots)].add(holdId);
    }
  }

  unpin(lane, range, holdId) {
    for (let tick = range[0]; tick < range[1]; tick += 1) {
      this.pins[lane][tickSlot(tick, this.slots)].delete(holdId);
    }
  }

  pinnedBy(lane, tick) {
    return [...this.pins[lane][tickSlot(tick, this.slots)]];
  }

  // 某路某区间的样本是否仍在物理环中（未被覆盖）。
  residentTick(lane, tick) {
    return this.occupant[lane][tickSlot(tick, this.slots)] === tick;
  }

  missingInRange(lane, range) {
    const missing = [];
    for (let tick = range[0]; tick < range[1]; tick += 1) {
      if (!this.residentTick(lane, tick)) missing.push(tick);
    }
    return missing;
  }
}
