const univariateNames = [
  'var_pop',
  'var_samp',
  'stddev_pop',
  'stddev_samp',
  'skewness',
  'kurtosis',
] as const;
const bivariateNames = [
  'covar_pop',
  'covar_samp',
  'corr',
  'regr_avgx',
  'regr_avgy',
  'regr_slope',
  'regr_intercept',
  'regr_r2',
  'regr_sxx',
  'regr_sxy',
  'regr_syy',
] as const;
type UnivariateAggregate = typeof univariateNames[number];
type BivariateAggregate = typeof bivariateNames[number];
export type StatisticsName = UnivariateAggregate | BivariateAggregate;

const univariate = new Set<string>(univariateNames);
const bivariate = new Set<string>(bivariateNames);

export function isUnivariateStatistic(name: string): name is UnivariateAggregate {
  return univariate.has(name);
}

function isBivariate(name: string): name is BivariateAggregate {
  return bivariate.has(name);
}

export function isStatisticsName(name: string): name is StatisticsName {
  return isUnivariateStatistic(name) || isBivariate(name);
}

export function statisticsArity(name: string): 1 | 2 | undefined {
  if (isUnivariateStatistic(name)) {
    return 1;
  }
  if (isBivariate(name)) {
    return 2;
  }
  return undefined;
}

export interface StatisticsKernel<State, Args extends number[]> {
  create(): State;
  add(state: State, ...values: Args): void;
  merge(left: State, right: State): State;
  finish(state: State): number | null;
}

// Accumulate offsets from the first observation. The mean of adjacent
// doubles may round to an endpoint even when their difference is exact.
interface Moments {
  count: number;
  origin: number;
  mean: number;
  m2: number;
  m3: number;
  m4: number;
}

export function univariateKernel(name: UnivariateAggregate): StatisticsKernel<Moments, [number]> {
  const highMoments = name === 'kurtosis' || name === 'skewness';
  return {
    create: () => ({ count: 0, origin: 0, mean: 0, m2: 0, m3: 0, m4: 0 }),
    add(state, value) {
      const count = ++state.count;
      if (count === 1) state.origin = value;
      const delta = (value - state.origin) - state.mean;
      const share = delta / count;
      const correction = (count - 1) * share * delta;
      if (highMoments) {
        state.m4 +=
          correction * share * share * (count * count - 3 * count + 3) +
          6 * share * share * state.m2 -
          4 * share * state.m3;
        state.m3 += correction * share * (count - 2) - 3 * share * state.m2;
      }
      state.m2 += correction;
      state.mean += share;
    },
    merge(left, right) {
      if (!left.count) {
        return right;
      }
      if (!right.count) {
        return left;
      }
      const a = left.count,
        b = right.count,
        count = a + b;
      const origin = left.origin;
      const delta = (right.origin - origin) + (right.mean - left.mean);
      const share = delta / count;
      const correction = a * b * share * delta;
      const m2 = left.m2 + right.m2 + correction;
      const mean = left.mean + share * b;
      if (!highMoments) {
        return { count, origin, mean, m2, m3: 0, m4: 0 };
      }
      // Parallel central moments use the distance between the two means.
      const m3 =
        left.m3 +
        right.m3 +
        correction * share * (a - b) +
        3 * share * (a * right.m2 - b * left.m2);
      const m4 =
        left.m4 +
        right.m4 +
        correction * share * share * (a * a - a * b + b * b) +
        6 * share * share * (a * a * right.m2 + b * b * left.m2) +
        4 * share * (a * right.m3 - b * left.m3);
      return { count, origin, mean, m2, m3, m4 };
    },
    finish({ count, m2, m3, m4 }) {
      if (!count) {
        return null;
      }
      switch (name) {
        case 'var_pop':
          return m2 / count;
        case 'stddev_pop':
          return Math.sqrt(m2 / count);
        case 'var_samp':
          return count === 1 ? null : m2 / (count - 1);
        case 'stddev_samp':
          return count === 1 ? null : Math.sqrt(m2 / (count - 1));
        case 'skewness':
          return m2 === 0
            ? null
            : (Math.sqrt(count) * m3) / Math.pow(m2, 1.5);
        case 'kurtosis':
          return m2 === 0 ? null : (count * m4) / (m2 * m2) - 3;
      }
    },
  };
}

interface PairMoments {
  count: number;
  originX: number;
  originY: number;
  scaleX: number;
  scaleY: number;
  meanX: number;
  meanY: number;
  xx: number;
  yy: number;
  xy: number;
}

// Correlation and R² are invariant to independent positive changes of units.
// Keep ordinary inputs in their original units and rescale extreme columns
// by powers of two before even a single squared difference can overflow.
function columnScale(value: number, scale: number): number {
  const magnitude = Math.abs(value);
  if (magnitude <= scale * 2 ** 400 || !Number.isFinite(magnitude)) return scale;
  if (magnitude >= 2 ** -400 && magnitude <= 2 ** 400) return 1;
  return 2 ** Math.min(1023, Math.floor(Math.log2(magnitude)));
}

function rescalePair(state: PairMoments, scaleX: number, scaleY: number): void {
  // Zero scale means the column has only seen zeros.
  const x = state.scaleX ? state.scaleX / scaleX : 1;
  const y = state.scaleY ? state.scaleY / scaleY : 1;
  state.originX *= x;
  state.originY *= y;
  state.meanX *= x;
  state.meanY *= y;
  state.xx *= x * x;
  state.yy *= y * y;
  state.xy *= x * y;
  state.scaleX = scaleX;
  state.scaleY = scaleY;
}

export function bivariateKernel(
  name: BivariateAggregate,
  onZeroVariance: () => number | null,
): StatisticsKernel<PairMoments, [number, number]> {
  const dimensionless = name === 'corr' || name === 'regr_r2';
  return {
    create: () => ({
      count: 0, originX: 0, originY: 0, scaleX: 0, scaleY: 0,
      meanX: 0, meanY: 0, xx: 0, yy: 0, xy: 0,
    }),
    add(state, y, x) {
      // Most columns stay in their original units. Avoid two divisions per row.
      if (dimensionless && (state.scaleX !== 1 || state.scaleY !== 1 ||
          Math.abs(x) > 2 ** 400 || Math.abs(y) > 2 ** 400)) {
        const scaleX = columnScale(x, state.scaleX);
        const scaleY = columnScale(y, state.scaleY);
        if (scaleX !== state.scaleX || scaleY !== state.scaleY) rescalePair(state, scaleX, scaleY);
        x /= scaleX || 1;
        y /= scaleY || 1;
      }
      const count = ++state.count;
      if (count === 1) {
        state.originX = Number.isFinite(x) ? x : 0;
        state.originY = Number.isFinite(y) ? y : 0;
      }
      x -= state.originX;
      y -= state.originY;
      const dx = x - state.meanX,
        dy = y - state.meanY;
      const share = 1 / count;
      state.meanX += dx * share;
      state.meanY += dy * share;
      state.xx += dx * (x - state.meanX);
      state.yy += dy * (y - state.meanY);
      state.xy += dx * (y - state.meanY);
    },
    merge(left, right) {
      if (!left.count) {
        return right;
      }
      if (!right.count) {
        return left;
      }
      if (left.scaleX !== right.scaleX || left.scaleY !== right.scaleY) {
        const scaleX = Math.max(left.scaleX, right.scaleX);
        const scaleY = Math.max(left.scaleY, right.scaleY);
        left = { ...left };
        right = { ...right };
        rescalePair(left, scaleX, scaleY);
        rescalePair(right, scaleX, scaleY);
      }
      const count = left.count + right.count;
      const dx = (right.originX - left.originX) + (right.meanX - left.meanX),
        dy = (right.originY - left.originY) + (right.meanY - left.meanY);
      const rightShare = right.count / count;
      const weight = left.count * rightShare;
      return {
        count,
        originX: left.originX,
        originY: left.originY,
        scaleX: left.scaleX,
        scaleY: left.scaleY,
        meanX: left.meanX + dx * rightShare,
        meanY: left.meanY + dy * rightShare,
        xx: left.xx + right.xx + weight * dx * dx,
        yy: left.yy + right.yy + weight * dy * dy,
        xy: left.xy + right.xy + weight * dx * dy,
      };
    },
    finish({ count, originX, originY, meanX, meanY, xx, xy, yy }) {
      if (!count) {
        return null;
      }
      switch (name) {
        case 'covar_pop':
          return xy / count;
        case 'covar_samp':
          return count === 1 ? null : xy / (count - 1);
        case 'corr': {
          if (count === 1) {
            return null;
          }
          if (xx === 0 || yy === 0) {
            return onZeroVariance();
          }
          // Scale separately when the product overflows or underflows.
          const product = xx * yy;
          return Number.isFinite(product) && product >= 2 ** -1022
            ? xy / Math.sqrt(product)
            : xy / Math.sqrt(xx) / Math.sqrt(yy);
        }
        case 'regr_avgx':
          return originX + meanX;
        case 'regr_avgy':
          return originY + meanY;
        case 'regr_sxx':
          return xx;
        case 'regr_sxy':
          return xy;
        case 'regr_syy':
          return yy;
        case 'regr_slope':
          return xx === 0 ? null : xy / xx;
        case 'regr_intercept': {
          if (xx === 0) return null;
          const slope = xy / xx;
          return (originY - slope * originX) + (meanY - slope * meanX);
        }
        case 'regr_r2':
          if (xx === 0) {
            return null;
          }
          if (yy === 0) {
            return 1;
          }
          return Math.pow(xy / Math.sqrt(xx) / Math.sqrt(yy), 2);
      }
    },
  };
}
