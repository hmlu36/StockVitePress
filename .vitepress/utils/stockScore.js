/**
 * 三面向個股評分：基本面 / 技術面 / 籌碼面
 * 純前端依 Stock_GVI_Details.json 欄位（+ 選填 chip_history_summary.json 法人/融資融券摘要）計算。
 * 所有分數 0~100，權重可調；僅供參考，不構成投資建議。
 */

export const DIM_WEIGHTS = { fundamental: 0.4, technical: 0.3, chip: 0.3 };

export const DIM_META = {
  fundamental: { key: 'fundamental', label: '基本面', icon: '📊', desc: 'EPS、ROE、毛利率、營收、本益比、自由現金流' },
  technical: { key: 'technical', label: '技術面', icon: '📈', desc: '均線、K線、支撐壓力、KD、MACD、量價' },
  chip: { key: 'chip', label: '籌碼面', icon: '🧾', desc: '三大法人、融資融券、主力進出、大戶持股' }
};

const clamp = (v, lo = 0, hi = 100) => Math.max(lo, Math.min(hi, v));
const num = (v) => {
  if (v === null || v === undefined || v === '') return null;
  const n = Number(v);
  return isFinite(n) ? n : null;
};

/** 分段折線映射：pts = [[x, y], ...]，x 遞增 */
function pw(x, pts) {
  const v = num(x);
  if (v === null) return null;
  if (v <= pts[0][0]) return pts[0][1];
  for (let i = 1; i < pts.length; i++) {
    if (v <= pts[i][0]) {
      const [x0, y0] = pts[i - 1];
      const [x1, y1] = pts[i];
      if (x1 === x0) return y1;
      return clamp(y0 + ((y1 - y0) * (v - x0)) / (x1 - x0));
    }
  }
  return pts[pts.length - 1][1];
}

function avgItems(items) {
  let sum = 0;
  let wsum = 0;
  for (const it of items) {
    if (it.score === null || it.score === undefined || !isFinite(it.score)) continue;
    sum += it.score * it.weight;
    wsum += it.weight;
  }
  return wsum > 0 ? Math.round((sum / wsum) * 10) / 10 : null;
}

export function gradeOf(score) {
  if (score === null || score === undefined || !isFinite(score)) return { letter: '-', label: '無資料', tone: 'neutral' };
  if (score >= 85) return { letter: 'A+', label: '極佳', tone: 'strong' };
  if (score >= 75) return { letter: 'A', label: '優良', tone: 'good' };
  if (score >= 65) return { letter: 'B+', label: '偏多', tone: 'ok' };
  if (score >= 55) return { letter: 'B', label: '中性', tone: 'neutral' };
  if (score >= 45) return { letter: 'C', label: '偏弱', tone: 'weak' };
  return { letter: 'D', label: '弱勢', tone: 'bad' };
}

function totalVerdict(total) {
  if (total === null) return { priority: '-', text: '資料不足' };
  if (total >= 85) return { priority: '高', text: '三面向共振，買進優先度高（仍須做好停損）' };
  if (total >= 75) return { priority: '中高', text: '多面向偏多，可列入優先觀察名單' };
  if (total >= 65) return { priority: '中', text: '中性偏多，可追蹤等待更明確訊號' };
  if (total >= 55) return { priority: '中低', text: '多空交雜，中立觀望' };
  if (total >= 45) return { priority: '偏低', text: '面向偏弱，暫不列入買進首選' };
  return { priority: '低', text: '多面向弱勢，建議避開' };
}

const fmtNum = (v, d = 2) => {
  const n = num(v);
  if (n === null) return '-';
  return Number(n.toFixed(d)).toLocaleString('zh-TW', { maximumFractionDigits: d });
};
const fmtPct = (v, d = 1) => {
  const n = num(v);
  return n === null ? '-' : `${n.toFixed(d)}%`;
};
const signed = (v) => {
  const n = num(v);
  if (n === null) return '-';
  return (n > 0 ? '+' : '') + fmtNum(n, 0);
};

/* ---------------- 基本面 ---------------- */
function buildFundamental(stock) {
  const v = stock.valuation || {};
  const f = stock.financials || {};
  const m = stock.monthlyRevenue || {};
  const sc = stock.scores || {};
  const emily = stock.emilyCheck || {};

  const roe = num(f.roe);
  const gross = num(f.grossMargin);
  const revG = num(f.revenueGrowth);
  const epsG = num(f.earningsGrowth);
  const mYoY = num(m.yoyPct);

  const growthPts = [[-30, 0], [-10, 20], [0, 40], [10, 60], [20, 75], [30, 88], [50, 100]];
  const growthParts = [];
  if (revG !== null) growthParts.push({ s: pw(revG, growthPts), w: 0.4 });
  if (epsG !== null) growthParts.push({ s: pw(epsG, growthPts), w: 0.35 });
  if (mYoY !== null) growthParts.push({ s: pw(mYoY, growthPts), w: 0.25 });
  const growthScore = growthParts.length
    ? Math.round((growthParts.reduce((a, p) => a + p.s * p.w, 0) / growthParts.reduce((a, p) => a + p.w, 0)) * 10) / 10
    : null;

  const pe = num(v.pe);
  const peMin = num(v.peMin5y);
  let peScore = null;
  if (pe !== null) {
    const absScore = pe <= 0
      ? 8
      : pw(pe, [[0, 30], [4, 60], [8, 100], [12, 92], [15, 82], [20, 70], [25, 58], [30, 45], [40, 30], [60, 15], [150, 5]]);
    let relScore = null;
    if (peMin !== null && peMin > 0 && pe > 0) {
      relScore = pw(pe / peMin, [[0.8, 100], [1, 100], [1.2, 85], [1.5, 65], [2, 45], [3, 25], [5, 10], [10, 0]]);
    }
    peScore = relScore === null ? absScore : absScore * 0.7 + relScore * 0.3;
    peScore = Math.round(clamp(peScore) * 10) / 10;
  }

  const fcf = num(f.fcfPerShare);
  const ocf = num(f.ocfPerShare);
  const price = num(stock.price);
  let fcfScore = null;
  let fcfNote = '';
  if (fcf !== null) {
    if (fcf > 0) {
      const yieldPct = price && price > 0 ? (fcf / price) * 100 : null;
      fcfScore = yieldPct !== null
        ? pw(yieldPct, [[0, 55], [1, 68], [3, 80], [5, 90], [8, 100]])
        : 70;
    } else {
      fcfScore = ocf !== null && ocf > 0 ? 38 : 15;
    }
    fcfScore = Math.round(clamp(fcfScore) * 10) / 10;
    fcfNote = price && price > 0 ? `FCF 殖利率 ${((fcf / price) * 100).toFixed(1)}%` : '';
  }

  const health = num(sc.financialHealthScore);
  const emilyRatio = num(emily.ratio);
  const threeFactor = num(sc.threeFactorScore);
  const healthParts = [];
  if (health !== null) healthParts.push({ s: clamp(health), w: 0.45 });
  if (emilyRatio !== null) healthParts.push({ s: clamp(emilyRatio), w: 0.3 });
  if (threeFactor !== null) healthParts.push({ s: clamp(threeFactor), w: 0.25 });
  const healthScore = healthParts.length
    ? Math.round((healthParts.reduce((a, p) => a + p.s * p.w, 0) / healthParts.reduce((a, p) => a + p.w, 0)) * 10) / 10
    : null;

  const items = [
    {
      key: 'roe', label: 'ROE（股東權益報酬率）', weight: 20,
      value: roe === null ? '-' : fmtPct(roe, 1),
      score: pw(roe, [[-10, 0], [0, 10], [5, 35], [10, 55], [15, 75], [25, 95], [35, 100]])
    },
    {
      key: 'gross', label: '毛利率', weight: 10,
      value: gross === null ? '-' : fmtPct(gross, 1),
      score: pw(gross, [[-5, 0], [0, 15], [10, 35], [20, 55], [30, 72], [45, 88], [60, 96], [80, 100]])
    },
    {
      key: 'growth', label: '營收 / 獲利成長', weight: 20,
      value: `營收 ${fmtPct(revG, 1)} · 獲利 ${fmtPct(epsG, 1)} · 月營收YoY ${fmtPct(mYoY, 1)}`,
      score: growthScore,
      note: f.threeRates?.isThreeUp ? `三率三升（${f.threeRates.statusLabel || '成立'}）` : ''
    },
    {
      key: 'pe', label: '本益比評價（含 5 年相對位階）', weight: 15,
      value: pe === null ? '-' : `PE ${fmtNum(pe)}${peMin !== null ? `（5年最低 ${fmtNum(peMin)}）` : ''}`,
      score: peScore
    },
    {
      key: 'yield', label: '現金殖利率', weight: 10,
      value: fmtPct(v.dividendYield, 2),
      score: pw(v.dividendYield, [[0, 20], [1, 35], [2, 50], [3, 65], [4, 78], [5, 88], [6, 95], [8, 100]])
    },
    {
      key: 'fcf', label: '自由現金流（每股）', weight: 10,
      value: fcf === null ? '-' : `${fmtNum(fcf)} 元（OCF ${fmtNum(ocf)} 元）`,
      score: fcfScore,
      note: fcfNote
    },
    {
      key: 'health', label: '財務體質（健康 / 艾蜜莉 / 三因子）', weight: 15,
      value: `健康 ${fmtNum(health, 0)} · 艾蜜莉 ${emily.passed ?? '-'}/${emily.checked ?? '-'} · 三因子 ${fmtNum(threeFactor, 0)}`,
      score: healthScore
    }
  ];
  return { items, score: avgItems(items) };
}

/* ---------------- 技術面 ---------------- */
function buildTechnical(stock) {
  const ma = stock.ma?.price || {};
  const tech = stock.technical || {};
  const ts = stock.tripleSignal || {};
  const bb = stock.baseBreakout || {};
  const price = num(stock.price);

  // 1) 均線結構
  const ma5 = num(ma.ma5);
  const ma20 = num(ma.ma20);
  const ma60 = num(ma.ma60);
  let maScore = null;
  if (price !== null && (ma5 !== null || ma20 !== null || ma60 !== null)) {
    let s = 0;
    let max = 0;
    const add = (cond, pts) => { max += pts; if (cond) s += pts; };
    add(ma5 !== null && price > ma5, 15);
    add(ma20 !== null && price > ma20, 20);
    add(ma60 !== null && price > ma60, 20);
    add(ma5 !== null && ma20 !== null && ma5 > ma20, 15);
    add(ma20 !== null && ma60 !== null && ma20 > ma60, 15);
    max += 15;
    if (ma.trend === 'up') s += 15;
    else if (ma.trend === 'neutral') s += 7;
    maScore = Math.round(clamp((s / max) * 100) * 10) / 10;
  }

  // 2) MACD 動能
  const osc = num(ts.macdOsc);
  const prevOsc = num(ts.macdOscPrev);
  let macdScore = null;
  if (osc !== null) {
    let s = osc > 0 ? 65 : 30;
    if (prevOsc !== null) {
      if (osc > prevOsc) s += 20;
      else if (osc < prevOsc) s -= 12;
    }
    if (ts.condMacd) s = 100;
    macdScore = Math.round(clamp(s, 5, 100) * 10) / 10;
  }

  // 3) 量價配合
  const volRatio = num(tech.volRatio);
  let volScore = null;
  if (volRatio !== null) {
    let s = pw(volRatio, [[0.2, 20], [0.5, 38], [0.8, 58], [1, 68], [1.5, 85], [2.5, 95], [4, 80], [6, 65]]);
    const vs = String(tech.volSignal || '');
    if (/增加|放大|爆量/.test(vs)) s += 8;
    else if (/萎縮|低檔|量縮/.test(vs)) s -= 8;
    volScore = Math.round(clamp(s) * 10) / 10;
  }

  // 4) KD 位階
  const kdK = num(tech.kdK);
  const kdD = num(tech.kdD);
  let kdScore = null;
  if (kdK !== null && kdD !== null) {
    let s;
    if (kdK > kdD) {
      s = 62 + Math.min(18, (kdK - kdD) * 1.5);
      if (kdK >= 80) s = Math.min(s, 60);
      if (kdK <= 20) s = 78;
    } else {
      s = 35 - Math.min(12, (kdD - kdK) * 1.2);
      if (kdK <= 20) s = 45;
    }
    kdScore = Math.round(clamp(s) * 10) / 10;
  }

  // 5) 三線同出
  const passed = num(ts.passedCoreCount) ?? 0;
  const tripleScore = ts.isSignalToday ? 100 : Math.round((20 + (Math.min(3, passed) / 3) * 70) * 10) / 10;

  // 6) 20 日乖離
  const bias20 = num(tech.bias20);
  const biasScore = pw(bias20, [[-25, 15], [-15, 30], [-8, 52], [-3, 80], [-1, 92], [3, 92], [6, 80], [10, 62], [15, 42], [22, 25]]);

  // 7) 底部型態 / 突破
  let patternScore = null;
  if (bb && bb.status) {
    if (bb.status === 'breakout' || bb.isBreakout) patternScore = 95;
    else if (bb.status === 'trial_vol') patternScore = bb.isBoxTight ? 82 : 70;
    else patternScore = bb.isBoxTight ? 62 : 50;
  }

  const items = [
    {
      key: 'ma', label: '均線結構（5MA / 20MA / 60MA）', weight: 25,
      value: `現價 ${fmtNum(price)} · 5MA ${fmtNum(ma5)} · 20MA ${fmtNum(ma20)} · 60MA ${fmtNum(ma60)} · 趨勢 ${ma.trend === 'up' ? '上揚' : ma.trend === 'down' ? '下彎' : '糾結'}`,
      score: maScore
    },
    {
      key: 'macd', label: 'MACD 動能（OSC / 翻正）', weight: 20,
      value: osc === null ? '-' : `OSC ${fmtNum(osc)}（昨 ${fmtNum(prevOsc)}）${ts.condMacd ? ' · 翻正' : ''}`,
      score: macdScore
    },
    {
      key: 'volume', label: '量價配合（量能倍數）', weight: 15,
      value: volRatio === null ? '-' : `${fmtNum(volRatio)}x · ${tech.volSignal || '-'}`,
      score: volScore
    },
    {
      key: 'kd', label: 'KD 位階', weight: 10,
      value: kdK === null || kdD === null ? '-' : `K ${fmtNum(kdK, 1)} / D ${fmtNum(kdD, 1)}${kdK > kdD ? ' · 金叉' : ' · 死叉'}`,
      score: kdScore
    },
    {
      key: 'triple', label: '三線同出條件', weight: 10,
      value: `${passed}/3 核心條件${ts.isSignalToday ? ' · 今日成立' : ''}`,
      score: tripleScore
    },
    {
      key: 'bias', label: '20 日乖離 / 位階', weight: 10,
      value: bias20 === null ? '-' : `${fmtPct(bias20, 2)}`,
      score: biasScore
    },
    {
      key: 'pattern', label: '底部型態 / 試量突破', weight: 10,
      value: bb.statusLabel || bb.status || '-',
      score: patternScore
    }
  ];
  return { items, score: avgItems(items) };
}

/* ---------------- 籌碼面 ---------------- */
function foreignScore(pct) {
  return pw(pct, [[0, 20], [5, 35], [10, 50], [15, 62], [25, 76], [35, 86], [50, 95], [65, 100]]);
}

function buildChip(stock, chipSummary) {
  const c = stock.chips || {};
  const hist = c.history5w || {};

  // 1) 主力評分
  const smart = num(c.smartScore);
  let smartScore = null;
  if (smart !== null) {
    let s = 50 + (smart - 50) * 2.5;
    const advice = String(c.timingAdvice || '');
    if (/逢低|分批|佈局/.test(advice)) s += 10;
    else if (/停利|減碼/.test(advice)) s -= 15;
    smartScore = Math.round(clamp(s) * 10) / 10;
  }

  // 2) 大戶持股（千張大戶比例 + 週變化）
  const overArr = Array.isArray(hist.over1000) ? hist.over1000 : [];
  const underArr = Array.isArray(hist.under100) ? hist.under100 : [];
  const overLatest = overArr.length ? num(overArr[overArr.length - 1]) : num(c.over1000Pct);
  let deltaOver = num(hist.deltaOver1000);
  if (deltaOver === null && overArr.length >= 2) deltaOver = num(overArr[overArr.length - 1]) - num(overArr[0]);
  let deltaUnder = num(hist.deltaUnder100);
  if (deltaUnder === null && underArr.length >= 2) deltaUnder = num(underArr[underArr.length - 1]) - num(underArr[0]);
  let holdersScore = null;
  if (overLatest !== null) {
    let s = pw(overLatest, [[0, 20], [5, 35], [10, 50], [20, 68], [30, 82], [45, 93], [60, 100]]);
    if (deltaOver !== null) s += deltaOver >= 2 ? 12 : deltaOver >= 0.5 ? 6 : deltaOver <= -2 ? -12 : deltaOver <= -0.5 ? -6 : 0;
    if (deltaUnder !== null) s += deltaUnder <= -1 ? 8 : deltaUnder >= 1 ? -8 : 0;
    holdersScore = Math.round(clamp(s) * 10) / 10;
  }

  // 3) 三大法人買賣超（有 chip summary 用 5/20 日買超佔成交量比；否則以外資持股替代）
  const sum = chipSummary || null;
  let instScore = null;
  let instItem;
  if (sum) {
    const ratioPts = [[-6, 5], [-3, 20], [-1.5, 38], [-0.5, 50], [0, 60], [0.5, 72], [1.5, 85], [3, 95], [6, 100]];
    const s5 = pw(sum.inst5Ratio, ratioPts);
    const s20 = pw(sum.inst20Ratio, ratioPts);
    if (s5 !== null && s20 !== null) instScore = Math.round((s5 * 0.6 + s20 * 0.4) * 10) / 10;
    else instScore = s5 ?? s20;
    instItem = {
      key: 'inst', label: '三大法人買賣超（佔成交量比）', weight: 25,
      value: `5日 ${signed(sum.inst5)} 張（${fmtPct(sum.inst5Ratio, 2)}）· 20日 ${signed(sum.inst20)} 張（${fmtPct(sum.inst20Ratio, 2)}）`,
      score: instScore
    };
  } else {
    instScore = foreignScore(num(c.foreignPct));
    instItem = {
      key: 'inst', label: '法人動向（外資持股，無買賣超明細）', weight: 25,
      value: `外資持股 ${fmtPct(c.foreignPct, 2)}`,
      score: instScore
    };
  }

  // 4) 融資融券
  let marginItem = null;
  if (sum && num(sum.margin5Pct) !== null) {
    const marginScore = pw(-num(sum.margin5Pct), [[-8, 15], [-4, 35], [0, 60], [4, 80], [8, 95]]);
    const shortScore = pw(sum.shortRatio, [[0, 72], [0.5, 68], [1, 64], [2, 58], [4, 52], [6, 48], [10, 42]]);
    const s = marginScore * 0.65 + (shortScore ?? marginScore) * 0.35;
    marginItem = {
      key: 'margin', label: '融資融券', weight: 15,
      value: `融資5日 ${signed(sum.margin5)} 張（${fmtPct(sum.margin5Pct, 2)}）· 券資比 ${fmtPct(sum.shortRatio, 2)}`,
      score: Math.round(clamp(s) * 10) / 10
    };
  }

  // 5) 外資持股（中長期籌碼基底）
  const foreignPct = num(c.foreignPct);
  const items = [
    {
      key: 'smart', label: '主力評分 / 進出', weight: 25,
      value: smart === null ? '-' : `主力評分 ${fmtNum(smart, 0)} · ${c.timingAdvice || '-'}`,
      score: smartScore
    },
    {
      key: 'holders', label: '千張大戶持股（近 2 個月變化）', weight: 20,
      value: overLatest === null
        ? '-'
        : `千張大戶 ${fmtPct(overLatest, 2)}（週變化 ${deltaOver === null ? '-' : (deltaOver > 0 ? '+' : '') + fmtNum(deltaOver, 2)}%）· 散戶 ${deltaUnder === null ? '-' : (deltaUnder > 0 ? '+' : '') + fmtNum(deltaUnder, 2)}%`,
      score: holdersScore
    },
    instItem
  ];
  if (marginItem) items.push(marginItem);
  items.push({
    key: 'foreign', label: '外資持股比例', weight: 15,
    value: fmtPct(foreignPct, 2),
    score: foreignScore(foreignPct)
  });

  return { items, score: avgItems(items) };
}

/**
 * @param {object} stock Stock_GVI_Details.json 的單檔物件
 * @param {object} [opts] { chipSummary: chip_history_summary.json 的單檔摘要 }
 */
export function scoreStock(stock, opts = {}) {
  if (!stock) return null;
  const fundamental = buildFundamental(stock);
  const technical = buildTechnical(stock);
  const chip = buildChip(stock, opts.chipSummary || null);

  const dims = [
    { ...DIM_META.fundamental, weight: DIM_WEIGHTS.fundamental, score: fundamental.score, items: fundamental.items },
    { ...DIM_META.technical, weight: DIM_WEIGHTS.technical, score: technical.score, items: technical.items },
    { ...DIM_META.chip, weight: DIM_WEIGHTS.chip, score: chip.score, items: chip.items }
  ];

  let total = null;
  {
    let sum = 0;
    let wsum = 0;
    for (const d of dims) {
      if (d.score === null) continue;
      sum += d.score * d.weight;
      wsum += d.weight;
    }
    if (wsum > 0) total = Math.round((sum / wsum) * 10) / 10;
  }

  return {
    code: stock.code,
    total,
    grade: gradeOf(total),
    verdict: totalVerdict(total),
    dims,
    dimension: {
      fundamental: dims[0],
      technical: dims[1],
      chip: dims[2]
    }
  };
}
