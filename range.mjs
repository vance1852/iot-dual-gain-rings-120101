// 半开整数区间 [start, end) 的运算，以及共享 ADC 时钟下的环槽映射。
// 现场约定：所有区间均为半开；槽位号 = 采样计数 mod 环长。

export function rangeLength([start, end]) {
  return end - start;
}

export function rangeContains([start, end], tick) {
  return tick >= start && tick < end;
}

export function rangesIntersect(a, b) {
  return a[0] < b[1] && b[0] < a[1];
}

export function intersection(a, b) {
  const start = Math.max(a[0], b[0]);
  const end = Math.min(a[1], b[1]);
  return start < end ? [start, end] : null;
}

// 从 a 中扣除 b，返回 0..2 个剩余半开区间。
export function subtractRange(a, b) {
  const cut = intersection(a, b);
  if (!cut) return [a];
  const pieces = [];
  if (a[0] < cut[0]) pieces.push([a[0], cut[0]]);
  if (cut[1] < a[1]) pieces.push([cut[1], a[1]]);
  return pieces;
}

// 合并相交或相邻的区间，保持升序。
export function mergeRanges(ranges) {
  const sorted = ranges
    .filter(([start, end]) => end > start)
    .sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const merged = [];
  for (const range of sorted) {
    const last = merged[merged.length - 1];
    if (last && range[0] <= last[1]) {
      last[1] = Math.max(last[1], range[1]);
    } else {
      merged.push([range[0], range[1]]);
    }
  }
  return merged;
}

export function subtractMany(target, cuts) {
  let pieces = [target];
  for (const cut of mergeRanges(cuts)) {
    pieces = pieces.flatMap((piece) => subtractRange(piece, cut));
  }
  return pieces;
}

export function tickSlot(tick, slots) {
  return ((tick % slots) + slots) % slots;
}

// 区间内每个计数对应的槽位序列（允许跨回卷）。
export function rangeSlots([start, end], slots) {
  const out = [];
  for (let tick = start; tick < end; tick += 1) out.push(tickSlot(tick, slots));
  return out;
}

// 在 tick 写入时被挤出环的旧计数所属 tick；环未写满时返回 null。
export function displacedTick(tick, slots) {
  return tick >= slots ? tick - slots : null;
}

export function describeRange([start, end]) {
  return `[${start},${end})`;
}
