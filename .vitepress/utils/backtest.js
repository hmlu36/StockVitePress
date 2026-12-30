/**
 * 前端互動式策略回測引擎（依本站 chart_history 日線，約 3 年）
 *
 * 執行規則（對齊 XQ / 後端回測口徑）：
 * - 訊號於收盤後判定，次日開盤價執行（避免用當日收盤成交的偷價偏誤）
 * - 全倉進出，不含加減碼；停損／停利以收盤價觸發、次日開盤執行
 * - 交易成本：手續費 0.1425% × 6 折（買賣雙邊）＋ 證交稅 0.3%（賣出）
 * - 資料為還原權息日線（auto_adjust），股息已還原於價格
 *
 * 策略：
 * 1. macd：DIF 上穿 MACD（金叉）買進、死叉賣出
 * 2. rsi：RSI(14) 站回 30 買進、觸及 70 後回落跌破 70 賣出
 * 3. ma20：收盤上穿「上揚中的 20MA」買進、跌破 20MA 賣出
 */

import { computeMacdSeries } from './macd';
import { computeRsi } from './rsi';

const FEE_RATE = 0.001425 * 0.6;
const TAX_RATE = 0.003;
const WARMUP = 35;

export const BT_STRATEGIES = [
  { key: 'macd', label: 'MACD 金叉/死叉', desc: 'DIF 上穿 MACD（金叉）次日開盤買進，死叉次日開盤賣出。' },
  { key: 'rsi', label: 'RSI(14) 超賣反彈', desc: 'RSI 由下往上站回 30 買進；RSI 進入超買（>70）後回落跌破 70 賣出。' },
  { key: 'ma20', label: '20MA 突破', desc: '收盤價上穿「上揚中的 20MA」買進，跌破 20MA 賣出。' }
];

function clampNum(v, min, max, fallback) {
  const n = Number(v);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

function signalAt(strategy, series, rsiArr, i) {
  const p = series[i];
  const prev = series[i - 1];
  if (strategy === 'macd') {
    if (p.cross === 'golden') return 'buy';
    if (p.cross === 'death') return 'sell';
    return null;
  }
  if (strategy === 'rsi') {
    const cur = rsiArr[i];
    const pre = rsiArr[i - 1];
    if (cur === null || pre === null) return null;
    if (pre < 30 && cur >= 30) return 'buy';
    if (pre > 70 && cur <= 70) return 'sell';
    return null;
  }
  // ma20
  if (p.ma20 === null || prev.ma20 === null) return null;
  if (prev.close <= prev.ma20 && p.close > p.ma20 && p.ma20 > prev.ma20) return 'buy';
  if (prev.close >= prev.ma20 && p.close < p.ma20) return 'sell';
  return null;
}

export function runBacktest(points, opts = {}) {
  const strategy = BT_STRATEGIES.some((s) => s.key === opts.strategy) ? opts.strategy : 'macd';
  const stopLossPct = clampNum(opts.stopLossPct, 0, 50, 8);
  const takeProfitPct = clampNum(opts.takeProfitPct, 0, 500, 35);

  const series = computeMacdSeries(points);
  const n = series.length;
  if (n < WARMUP + 10) return null;

  const rsiArr = strategy === 'rsi' ? computeRsi(series.map((p) => p.close)) : null;

  let cash = 1;
  let shares = 0;
  let entry = null;
  let pending = null;
  const trades = [];
  const equity = new Array(n);
  let holdingDays = 0;

  const closeTrade = (i, price, reason) => {
    cash = shares * price * (1 - FEE_RATE - TAX_RATE);
    trades.push({
      entryDate: entry.date,
      entryPrice: entry.price,
      entryIdx: entry.idx,
      exitDate: series[i].date,
      exitPrice: price,
      exitIdx: i,
      retPct: ((price * (1 - FEE_RATE - TAX_RATE)) / (entry.price * (1 + FEE_RATE)) - 1) * 100,
      days: i - entry.idx,
      reason,
      open: false
    });
    shares = 0;
    entry = null;
  };

  for (let i = 0; i < n; i++) {
    const p = series[i];
    const execPrice = Number.isFinite(p.open) && p.open > 0 ? p.open : p.close;

    if (pending && i > 0) {
      if (pending.action === 'buy' && !entry) {
        entry = { date: p.date, price: execPrice, idx: i };
        shares = cash / (execPrice * (1 + FEE_RATE));
        cash = 0;
      } else if (pending.action === 'sell' && entry) {
        closeTrade(i, execPrice, pending.reason);
      }
      pending = null;
    }

    equity[i] = entry ? shares * p.close : cash;
    if (entry) holdingDays++;

    if (i < WARMUP || i >= n - 1) continue;

    if (entry) {
      if (stopLossPct > 0 && p.close <= entry.price * (1 - stopLossPct / 100)) {
        pending = { action: 'sell', reason: '停損' };
      } else if (takeProfitPct > 0 && p.close >= entry.price * (1 + takeProfitPct / 100)) {
        pending = { action: 'sell', reason: '停利' };
      } else if (signalAt(strategy, series, rsiArr, i) === 'sell') {
        pending = { action: 'sell', reason: '訊號出場' };
      }
    } else if (signalAt(strategy, series, rsiArr, i) === 'buy') {
      pending = { action: 'buy' };
    }
  }

  if (entry) {
    const last = series[n - 1];
    trades.push({
      entryDate: entry.date,
      entryPrice: entry.price,
      entryIdx: entry.idx,
      exitDate: null,
      exitPrice: last.close,
      exitIdx: n - 1,
      retPct: ((last.close * (1 - FEE_RATE - TAX_RATE)) / (entry.price * (1 + FEE_RATE)) - 1) * 100,
      days: n - 1 - entry.idx,
      reason: '持股中（以收盤計）',
      open: true
    });
  }

  const finalValue = equity[n - 1];
  const totalReturn = (finalValue - 1) * 100;
  const years = (new Date(series[n - 1].date) - new Date(series[WARMUP].date)) / (365.25 * 86400000);
  const cagr = years > 0.2 && finalValue > 0 ? (Math.pow(finalValue, 1 / years) - 1) * 100 : null;

  const closed = trades.filter((t) => !t.open);
  const wins = closed.filter((t) => t.retPct > 0);
  const grossWin = wins.reduce((s, t) => s + t.retPct, 0);
  const grossLoss = closed.filter((t) => t.retPct <= 0).reduce((s, t) => s - t.retPct, 0);

  let peak = 1;
  let mdd = 0;
  for (const v of equity) {
    peak = Math.max(peak, v);
    mdd = Math.max(mdd, (peak - v) / peak);
  }

  const buyHoldBase = series[WARMUP].close;
  const buyHold = series.map((p) => p.close / buyHoldBase);
  const buyHoldReturn = (buyHold[n - 1] - 1) * 100;

  // 大盤基準（0050）依日期對齊：以策略可交易起日的基準收盤為基期 1
  let benchmark = null;
  if (Array.isArray(opts.benchmarkPoints) && opts.benchmarkPoints.length > WARMUP) {
    const bench = opts.benchmarkPoints
      .filter((p) => p && p.date && Number.isFinite(Number(p.close)))
      .map((p) => ({ date: String(p.date), close: Number(p.close) }))
      .sort((a, b) => (a.date < b.date ? -1 : 1));
    const closeAt = (date) => {
      let lo = 0;
      let hi = bench.length - 1;
      let found = null;
      while (lo <= hi) {
        const mid = (lo + hi) >> 1;
        if (bench[mid].date <= date) {
          found = bench[mid].close;
          lo = mid + 1;
        } else {
          hi = mid - 1;
        }
      }
      return found;
    };
    const benchBase = closeAt(series[WARMUP].date);
    if (benchBase && benchBase > 0) {
      benchmark = series.map((p) => {
        const c = closeAt(p.date);
        return c === null ? 1 : c / benchBase;
      });
    }
  }
  const benchmarkReturn = benchmark ? (benchmark[n - 1] - 1) * 100 : null;

  return {
    strategy,
    strategyLabel: BT_STRATEGIES.find((s) => s.key === strategy).label,
    stopLossPct,
    takeProfitPct,
    startDate: series[0].date,
    endDate: series[n - 1].date,
    equity: series.map((p, i) => ({ date: p.date, value: equity[i] })),
    buyHold,
    benchmark,
    trades,
    metrics: {
      totalReturn,
      cagr,
      tradeCount: closed.length,
      openCount: trades.length - closed.length,
      winRate: closed.length ? (wins.length / closed.length) * 100 : null,
      profitFactor: grossLoss > 0 ? grossWin / grossLoss : (grossWin > 0 ? Infinity : null),
      mdd: mdd * 100,
      buyHoldReturn,
      benchmarkReturn,
      exposure: (holdingDays / n) * 100
    }
  };
}

export function buildBacktestSvg(result) {
  if (!result) return null;
  const W = 920;
  const H = 264;
  const L = 56;
  const R = 14;
  const T = 14;
  const B = 228;
  const n = result.equity.length;

  let min = 1;
  let max = 1;
  result.equity.forEach((p) => { min = Math.min(min, p.value); max = Math.max(max, p.value); });
  result.buyHold.forEach((v) => { min = Math.min(min, v); max = Math.max(max, v); });
  if (result.benchmark) result.benchmark.forEach((v) => { min = Math.min(min, v); max = Math.max(max, v); });
  const pad = (max - min) * 0.08 || 0.1;
  min = Math.max(0, min - pad);
  max += pad;

  const x = (i) => L + ((W - L - R) * (n === 1 ? 0 : i / (n - 1)));
  const y = (v) => T + ((max - v) / (max - min)) * (B - T);
  const pathOf = (vals) => 'M' + vals.map((v, i) => `${x(i).toFixed(1)},${y(v).toFixed(1)}`).join('L');

  const yTicks = [0, 1, 2, 3, 4].map((k) => {
    const v = min + ((max - min) * k) / 4;
    return { y: y(v), label: `${((v - 1) * 100).toFixed(0)}%` };
  });
  const xIdx = [...new Set([0, Math.floor((n - 1) * 0.25), Math.floor((n - 1) * 0.5), Math.floor((n - 1) * 0.75), n - 1])];
  const xTicks = xIdx.map((i) => ({ x: x(i), label: result.equity[i].date.slice(0, 7) }));

  const markers = [];
  result.trades.forEach((t) => {
    markers.push({ x: x(t.entryIdx), y: y(result.equity[t.entryIdx].value), type: 'buy' });
    if (!t.open) markers.push({ x: x(t.exitIdx), y: y(result.equity[t.exitIdx].value), type: 'sell' });
  });

  return {
    W, H, L, R, T, B,
    equityPath: pathOf(result.equity.map((p) => p.value)),
    buyHoldPath: pathOf(result.buyHold),
    benchmarkPath: result.benchmark ? pathOf(result.benchmark) : null,
    baseY: y(1),
    yTicks,
    xTicks,
    markers
  };
}
