// 共量程重叠区的倍率/偏移估计。
// 模型 hiEquivalent = gain * lo + offset，用最小二乘在整数上做精确计算，
// 避免浮点误差影响与 calibrationMaxResidual 的整数比较。
// 温度变化后旧温度的标定只作提示，不作为当次权威换算。

function leastSquares(points) {
  const n = points.length;
  let sumX = 0n;
  let sumY = 0n;
  let sumXX = 0n;
  let sumXY = 0n;
  for (const [x, y] of points) {
    const xb = BigInt(x);
    const yb = BigInt(y);
    sumX += xb;
    sumY += yb;
    sumXX += xb * xb;
    sumXY += xb * yb;
  }
  const nb = BigInt(n);
  const den = nb * sumXX - sumX * sumX; // 分母（正整数）
  if (den === 0n) return { degenerate: true, points: n };
  return {
    degenerate: false,
    n,
    den,
    gainNum: nb * sumXY - sumX * sumY,
    offsetNum: sumY * sumXX - sumX * sumXY,
  };
}

function fitFromStandard(standard) {
  return leastSquares(standard.lo.map((lo, i) => [lo, standard.hi[i]]));
}

// 残差（真实分数，保留小数），用于和整数残差上限比较：超过 cap 即超界，不做四舍五入。
function residualAt(fit, x, y) {
  const numerator = BigInt(y) * fit.den - (fit.gainNum * BigInt(x) + fit.offsetNum);
  const scaled = numerator < 0n ? -numerator : numerator;
  return Number(scaled) / Number(fit.den);
}

function maxResidual(fit, points) {
  let max = 0;
  let at = null;
  for (const [x, y] of points) {
    const residual = residualAt(fit, x, y);
    if (residual > max) {
      max = residual;
      at = [x, y];
    }
  }
  return { max, at };
}

// 把某温度的一组共量程标样拟合成一条线，并给出残差判定。
export function fitGroup(standard, cap) {
  const points = standard.lo.map((lo, i) => [lo, standard.hi[i]]);
  const fit = fitFromStandard(standard);
  if (fit.degenerate) {
    return {
      temperature: standard.temperature,
      ticks: standard.tick,
      valid: false,
      reason: 'degenerate',
      points: points.length,
    };
  }
  const { max, at } = maxResidual(fit, points);
  return {
    temperature: standard.temperature,
    ticks: standard.tick,
    valid: max <= cap,
    gain: Number(fit.gainNum) / Number(fit.den),
    offset: Number(fit.offsetNum) / Number(fit.den),
    maxResidual: max,
    residualCap: cap,
    worstPoint: at,
    points: points.length,
  };
}

// 用某条精确拟合把 lo 计数换算为 hi 等效计数（保留真实分数，不做取整）。
export function toHiEquivalent(standard, lo) {
  const fit = fitFromStandard(standard);
  if (fit.degenerate) return null;
  return Number((fit.gainNum * BigInt(lo) + fit.offsetNum) / fit.den);
}

// 在两个标定组之间，量化共同 lo 输入上的 hi 等效分歧（按各自拟合直线外推）。
export function mismatchRange(standardA, standardB, cap) {
  const fitA = fitFromStandard(standardA);
  const fitB = fitFromStandard(standardB);
  const predict = (fit, lo) =>
    Number((fit.gainNum * BigInt(lo) + fit.offsetNum) / fit.den);
  const commonLo = standardA.lo.filter((lo) => standardB.lo.includes(lo)).sort((a, b) => a - b);
  const rows = commonLo.map((lo) => {
    const hiA = predict(fitA, lo);
    const hiB = predict(fitB, lo);
    return { lo, hiEquivalentA: hiA, hiEquivalentB: hiB, gap: Math.abs(hiA - hiB) };
  });
  const gaps = rows.map((row) => row.gap);
  return {
    temperatures: [standardA.temperature, standardB.temperature],
    ticks: [standardA.tick, standardB.tick],
    compatible: gaps.every((gap) => gap <= cap),
    cap,
    maxGap: gaps.length ? Math.max(...gaps) : 0,
    rows,
  };
}

// 按温度聚合标样；同一温度出现多组时分别保留并互相核对相容性。
export function analyzeCalibration(standards, cap) {
  const groups = standards.map((standard) => fitGroup(standard, cap));
  const byTemperature = new Map();
  standards.forEach((standard, index) => {
    const temperature = standard.temperature;
    if (!byTemperature.has(temperature)) byTemperature.set(temperature, []);
    byTemperature.get(temperature).push({ index, standard, group: groups[index] });
  });
  const mismatches = [];
  for (const [temperature, entries] of byTemperature) {
    for (let i = 0; i < entries.length; i += 1) {
      for (let j = i + 1; j < entries.length; j += 1) {
        mismatches.push({
          temperature,
          ...mismatchRange(entries[i].standard, entries[j].standard, cap),
        });
      }
    }
  }
  const authoritativeTemperature = new Map();
  for (const [temperature, entries] of byTemperature) {
    const validGroups = entries.filter((entry) => entry.group.valid);
    const incompatible = mismatches.some(
      (mismatch) => mismatch.temperature === temperature && !mismatch.compatible,
    );
    if (validGroups.length === 0) {
      authoritativeTemperature.set(temperature, {
        authoritative: false,
        reason: 'no-group-within-residual-cap',
      });
    } else if (validGroups.length < entries.length) {
      // 同温存在自身残差超界的标样组：温度下的倍率关系已被证伪，只作提示。
      authoritativeTemperature.set(temperature, {
        authoritative: false,
        reason: 'same-temperature-group-exceeds-residual-cap',
      });
    } else if (incompatible) {
      // 两支路确实覆盖同一物理区间却互不相容：留住两路原计数，倍率只作提示。
      authoritativeTemperature.set(temperature, {
        authoritative: false,
        reason: 'same-temperature-groups-incompatible',
      });
    } else {
      authoritativeTemperature.set(temperature, {
        authoritative: true,
        standard: validGroups[0].standard,
        group: validGroups[0].group,
      });
    }
  }
  return { groups, mismatches, authoritativeTemperature, standards };
}

// 取触发时刻生效的标定：只允许最近一次温度记录之前/等于该 tick 的同温标定。
export function calibrationAtTick(calibration, temperatureEvents, tick) {
  let currentTemperature = null;
  for (const event of temperatureEvents) {
    if (event.tick <= tick) currentTemperature = event.value;
    else break;
  }
  if (currentTemperature === null) {
    return { status: 'no-temperature-yet', temperature: null };
  }
  const entry = calibration.authoritativeTemperature.get(currentTemperature);
  if (entry?.authoritative) {
    return {
      status: 'authoritative',
      temperature: currentTemperature,
      standard: entry.standard,
      group: entry.group,
    };
  }
  return {
    status: 'hint-only',
    temperature: currentTemperature,
    reason: entry?.reason ?? 'unknown',
    hintGroups: calibration.groups.filter((group) => group.valid),
  };
}
