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

interface Moments {
  count: number;
  mean: number;
  m2: number;
  m3: number;
  m4: number;
}

export function univariateKernel(name: UnivariateAggregate): StatisticsKernel<Moments, [number]> {
  const highMoments = name === 'kurtosis' || name === 'skewness';
  return {
    create: () => ({ count: 0, mean: 0, m2: 0, m3: 0, m4: 0 }),
    add(state, value) {
      const count = ++state.count;
      const delta = value - state.mean;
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
      const delta = right.mean - left.mean;
      const share = delta / count;
      const correction = a * b * share * delta;
      const m2 = left.m2 + right.m2 + correction;
      const mean = left.mean + share * b;
      if (!highMoments) {
        return { count, mean, m2, m3: 0, m4: 0 };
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
      return { count, mean, m2, m3, m4 };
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
  meanX: number;
  meanY: number;
  xx: number;
  yy: number;
  xy: number;
}

export function bivariateKernel(
  name: BivariateAggregate,
  onZeroVariance: () => number | null,
): StatisticsKernel<PairMoments, [number, number]> {
  return {
    create: () => ({ count: 0, meanX: 0, meanY: 0, xx: 0, yy: 0, xy: 0 }),
    add(state, y, x) {
      const count = ++state.count;
      const dx = x - state.meanX,
        dy = y - state.meanY;
      state.meanX += dx / count;
      state.meanY += dy / count;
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
      const count = left.count + right.count;
      const dx = right.meanX - left.meanX,
        dy = right.meanY - left.meanY;
      const rightShare = right.count / count;
      const weight = left.count * rightShare;
      return {
        count,
        meanX: left.meanX + dx * rightShare,
        meanY: left.meanY + dy * rightShare,
        xx: left.xx + right.xx + weight * dx * dx,
        yy: left.yy + right.yy + weight * dy * dy,
        xy: left.xy + right.xy + weight * dx * dy,
      };
    },
    finish({ count, meanX, meanY, xx, xy, yy }) {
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
          return meanX;
        case 'regr_avgy':
          return meanY;
        case 'regr_sxx':
          return xx;
        case 'regr_sxy':
          return xy;
        case 'regr_syy':
          return yy;
        case 'regr_slope':
          return xx === 0 ? null : xy / xx;
        case 'regr_intercept':
          return xx === 0 ? null : meanY - (xy / xx) * meanX;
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
