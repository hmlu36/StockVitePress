/**
 * RSI(14) 相對強弱指標分析模組
 *
 * 公式採 Wilder 平滑法（與 XQ / 看盤軟體一致）：
 *   第一個 RSI 用前 14 日平均漲幅 / 平均跌幅計算，之後
 *   avgGain = (前 avgGain × 13 + 今日漲幅) / 14，avgLoss 同理
 *   RSI = 100 − 100 / (1 + avgGain / avgLoss)
 *
 * 涵蓋四個觀察維度：
 * 1. 區間位置（超買 ≥70 / 強勢 50~70 / 弱勢 30~50 / 超賣 ≤30）
 * 2. 50 軸近期交叉（最近一次 RSI 上穿或下破 50）
 * 3. 價格與 RSI 背離（近 20 日創高／低但 RSI 未同步，偵測頂部或底部背離）
 * 4. 近 240 日 RSI 走勢序列，供 SVG 繪圖
 */

const OVERBOUGHT = 70;
const OVERSOLD = 30;
const MIDLINE = 50;
const DIVERGENCE_LOOKBACK = 20;
const DIVERGENCE_MARGIN = 3;

function isNum(v) {
  return typeof v === 'number' && Number.isFinite(v);
}

function rsiFromAverages(avgGain, avgLoss) {
  if (avgLoss === 0) return avgGain === 0 ? 50 : 100;
  return 100 - 100 / (1 + avgGain / avgLoss);
}

export function computeRsi(closes, period = 14) {
  const out = new Array(closes.length).fill(null);
  if (closes.length <= period) return out;

  let gain = 0;
  let loss = 0;
  for (let i = 1; i <= period; i++) {
    const d = closes[i] - closes[i - 1];
    if (d >= 0) gain += d;
    else loss -= d;
  }
  let avgGain = gain / period;
  let avgLoss = loss / period;
  out[period] = rsiFromAverages(avgGain, avgLoss);

  for (let i = period + 1; i < closes.length; i++) {
    const d = closes[i] - closes[i - 1];
    avgGain = (avgGain * (period - 1) + Math.max(d, 0)) / period;
    avgLoss = (avgLoss * (period - 1) + Math.max(-d, 0)) / period;
    out[i] = rsiFromAverages(avgGain, avgLoss);
  }
  return out;
}

function zoneOf(value) {
  if (value >= OVERBOUGHT) return 'overbought';
  if (value <= OVERSOLD) return 'oversold';
  if (value >= MIDLINE) return 'bull';
  return 'bear';
}

const ZONE_TEXT = {
  overbought: {
    label: '超買區（≥70）',
    tone: 'caution',
    headline: 'RSI 進入超買區',
    advice: '短線漲幅偏熱，追高風險升高；可留意 RSI 是否掉回 70 以下，或股價跌破前一日低點再考慮減碼。'
  },
  oversold: {
    label: '超賣區（≤30）',
    tone: 'watch',
    headline: 'RSI 進入超賣區',
    advice: '跌深有反彈機會，但弱勢股 RSI 可長時間停留在低檔；宜等 RSI 站回 30 以上，或出現底部背離再評估。'
  },
  bull: {
    label: '強勢區（50~70）',
    tone: 'bull',
    headline: 'RSI 位於強勢區',
    advice: '多方動能佔優，可續抱觀察；若 RSI 跌破 50 代表動能轉弱，需留意。'
  },
  bear: {
    label: '弱勢區（30~50）',
    tone: 'bear',
    headline: 'RSI 位於弱勢區',
    advice: '空方動能佔優，宜等 RSI 重新站回 50 以上，再視為轉強。'
  }
};

export function analyzeRsi(points, period = 14) {
  if (!Array.isArray(points) || points.length < period + 2) return null;

  const closes = points.map((p) => p.close);
  const rsi = computeRsi(closes, period);
  const last = points.length - 1;
  const value = rsi[last];
  if (!isNum(value)) return null;

  const zone = zoneOf(value);
  const prevValue = rsi[last - 1];
  const chg = isNum(prevValue) ? value - prevValue : null;

  let lastCross = null;
  for (let i = last; i > period; i--) {
    if (!isNum(rsi[i]) || !isNum(rsi[i - 1])) continue;
    if ((rsi[i - 1] - MIDLINE) * (rsi[i] - MIDLINE) < 0) {
      lastCross = { date: points[i].date, dir: rsi[i] > MIDLINE ? 'up' : 'down', daysAgo: last - i };
      break;
    }
  }

  let divergence = null;
  const start = Math.max(period, last - DIVERGENCE_LOOKBACK);
  if (start < last) {
    let maxClose = -Infinity;
    let maxRsi = -Infinity;
    let minClose = Infinity;
    let minRsi = Infinity;
    for (let i = start; i < last; i++) {
      if (!isNum(rsi[i])) continue;
      maxClose = Math.max(maxClose, closes[i]);
      maxRsi = Math.max(maxRsi, rsi[i]);
      minClose = Math.min(minClose, closes[i]);
      minRsi = Math.min(minRsi, rsi[i]);
    }
    const c = closes[last];
    if (c >= maxClose && value < maxRsi - DIVERGENCE_MARGIN) {
      divergence = { type: 'top', label: '頂部背離', desc: `股價創 ${DIVERGENCE_LOOKBACK} 日新高，但 RSI 未同步創高，動能轉弱需留意。`, tone: 'caution' };
    } else if (c <= minClose && value > minRsi + DIVERGENCE_MARGIN) {
      divergence = { type: 'bottom', label: '底部背離', desc: `股價創 ${DIVERGENCE_LOOKBACK} 日新低，但 RSI 未同步創低，下跌動能可能減弱。`, tone: 'watch' };
    }
  }

  const series = points.slice(-240).map((p, k, arr) => {
    const idx = points.length - arr.length + k;
    return { date: p.date, close: p.close, value: rsi[idx] };
  });

  return {
    date: points[last].date,
    period,
    value: Number(value.toFixed(2)),
    prevValue: isNum(prevValue) ? Number(prevValue.toFixed(2)) : null,
    change: chg === null ? null : Number(chg.toFixed(2)),
    zone,
    zoneLabel: ZONE_TEXT[zone].label,
    tone: ZONE_TEXT[zone].tone,
    headline: ZONE_TEXT[zone].headline,
    advice: ZONE_TEXT[zone].advice,
    lastCross,
    divergence,
    series
  };
}

export function buildRsiPanelSvg(analysis, range) {
  if (!analysis) return null;
  const W = 920;
  const H = 200;
  const L = 50;
  const R = 14;
  const T = 12;
  const B = 170;
  const all = analysis.series;
  const view = range && range < all.length ? all.slice(all.length - range) : all;
  const n = view.length;
  const x = (i) => L + ((W - L - R) * (n === 1 ? 0 : i / (n - 1)));
  const y = (v) => T + ((100 - v) / 100) * (B - T);

  let d = '';
  let pen = false;
  view.forEach((p, i) => {
    if (!isNum(p.value)) {
      pen = false;
      return;
    }
    d += `${pen ? 'L' : 'M'}${x(i).toFixed(1)},${y(p.value).toFixed(1)} `;
    pen = true;
  });

  const xTicks = [0, Math.floor((n - 1) * 0.25), Math.floor((n - 1) * 0.5), Math.floor((n - 1) * 0.75), n - 1]
    .filter((v, i, arr) => arr.indexOf(v) === i)
    .map((i) => ({ x: x(i), label: view[i].date.slice(0, 7) }));

  return {
    W,
    H,
    L,
    R,
    T,
    B,
    y70: y(OVERBOUGHT),
    y50: y(MIDLINE),
    y30: y(OVERSOLD),
    path: d.trim(),
    xTicks,
    lastX: x(n - 1),
    lastY: isNum(view[n - 1].value) ? y(view[n - 1].value) : null
  };
}
