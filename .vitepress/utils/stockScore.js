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

/**
 * 將字串中超過 2 位小數的浮點數自動四捨五入為最多 2 位小數（解決檢核表出現 11.24653076923077 的問題）
 */
export function cleanFloatText(str) {
  if (str === null || str === undefined) return '-';
  return String(str).replace(/-?\d+\.\d{3,}/g, (m) => {
    const n = Number(m);
    return Number.isFinite(n) ? Number(n.toFixed(2)).toString() : m;
  });
}

/**
 * 取得真實集保持股結構（當 chips.over1000Pct 與 under100Pct 為 0 時，自動 fallback 至 history5w 最新一週）
 */
export function resolveChipDistribution(chips) {
  const c = chips || {};
  const h = c.history5w || {};
  const overArr = Array.isArray(h.over1000) ? h.over1000 : [];
  const midArr = Array.isArray(h.mid100_1000) ? h.mid100_1000 : [];
  const underArr = Array.isArray(h.under100) ? h.under100 : [];
  const holdersArr = Array.isArray(h.holders1000) ? h.holders1000 : [];
  const datesArr = Array.isArray(h.dates) ? h.dates : [];

  let over1000Pct = num(c.over1000Pct);
  let mid100_1000Pct = num(c.mid100_1000Pct);
  let under100Pct = num(c.under100Pct);
  let holders1000 = num(c.holders1000);

  const missingTopLevel = (!over1000Pct && !under100Pct) && overArr.length > 0;
  if (missingTopLevel) {
    // 確保取最新日期那一筆
    let latestIdx = overArr.length - 1;
    if (datesArr.length === overArr.length && datesArr.length >= 2) {
      let maxDate = '';
      datesArr.forEach((dt, idx) => {
        if (String(dt) >= maxDate) {
          maxDate = String(dt);
          latestIdx = idx;
        }
      });
    }
    over1000Pct = num(overArr[latestIdx]);
    mid100_1000Pct = num(midArr[latestIdx]);
    under100Pct = num(underArr[latestIdx]);
    if (holders1000 === null && holdersArr.length > latestIdx) {
      holders1000 = num(holdersArr[latestIdx]);
    }
  } else if (holders1000 === null && holdersArr.length) {
    holders1000 = num(holdersArr[holdersArr.length - 1]);
  }

  return {
    over1000Pct,
    mid100_1000Pct,
    under100Pct,
    holders1000,
    hasValidRatio: over1000Pct !== null || under100Pct !== null
  };
}

/**
 * 建立「4 問實戰決策儀表板」：
 * ① 操作定調燈（好公司 vs 好買點 四象限裁決）
 * ② 風報比（Risk / Reward Ratio）與關鍵價位尺
 * ③ 紅旗異常清單（Red Flags Only）
 * ④ 土洋大戶籌碼同步率
 */
export function buildDecisionDashboard(stock, opts = {}) {
  if (!stock) return null;
  const scoreRes = opts.scoreResult || scoreStock(stock, { chipSummary: opts.chipSummary || null });
  const chipSum = opts.chipSummary || null;
  const macd = opts.macdAnalysis || null;
  const dyn = opts.dynamicCalc || null;

  const price = num(stock.price);
  const v = stock.valuation || {};
  const f = stock.financials || {};
  const sc = stock.scores || {};
  const ma = stock.ma?.price || {};
  const tech = stock.technical || {};
  const ts = stock.tripleSignal || {};
  const bb = stock.baseBreakout || {};
  const mr = stock.monthlyRevenue || {};
  const fv = stock.fiveValue || null;
  const em = stock.emilyCheck || null;
  const zu = stock.zuluCheck || null;
  const chipDist = resolveChipDistribution(stock.chips);

  /* ========== ① 操作定調燈（好公司 vs 好買點） ========== */
  const fundScore = num(scoreRes?.dimension?.fundamental?.score) ?? 50;
  const techScore = num(scoreRes?.dimension?.technical?.score) ?? 50;
  const isExcluded = Boolean(stock.industryFilter?.isExcluded);

  const fourPassGood = sc.fourLevelsStatus === '優良';
  const fiveValGood = (num(fv?.passedCount) ?? 0) >= 4;
  const fundStrong = !isExcluded && (fundScore >= 68 || (fundScore >= 60 && (fourPassGood || fiveValGood)));
  const fundWeak = isExcluded || fundScore < 52;

  const ma20 = num(ma.ma20) ?? num(ts.ma20);
  const ma60 = num(ma.ma60);
  const aboveMa20 = (price !== null && ma20 !== null && ma20 > 0) ? price >= ma20 : null;
  const aboveMa60 = (price !== null && ma60 !== null && ma60 > 0) ? price >= ma60 : null;
  const isTripleToday = Boolean(ts.isSignalToday);
  const isBreakout = bb.status === 'breakout' || Boolean(bb.isBreakout);
  const macdTurningUp = macd
    ? (macd.osc > 0 || macd.histState === 'green_shrinking')
    : ((num(ts.macdOsc) ?? -1) > 0);

  const techBull = isTripleToday || isBreakout ||
    (techScore >= 64 && aboveMa20 !== false) ||
    (aboveMa20 === true && aboveMa60 === true && ma.trend === 'up');

  const bias20 = num(tech.bias20);
  const premiumPct = num(dyn?.premiumPct) ?? num(stock.dynamicExit?.premiumPct);
  const isOverheated = sc.valuationStatus === '昂貴' ||
    (premiumPct !== null && premiumPct > 25) ||
    (bias20 !== null && bias20 > 14);

  /* ========== ② 風報比（Risk / Reward）與關鍵價位尺 ========== */
  const peBands = Array.isArray(v.peBands) ? v.peBands : [];
  const fairPrice = num(opts.effectiveFairPrice)
    ?? num(stock.dynamicExit?.fairPrice)
    ?? (peBands.length >= 4 ? Number(((peBands[2].price + peBands[3].price) / 2).toFixed(2)) : null);

  const resistCandidates = [
    macd?.srCheck?.keyResistancePrice ? { label: macd.srCheck.keyResistanceLabel || '短線壓力', price: num(macd.srCheck.keyResistancePrice) } : null,
    num(bb.boxHigh) ? { label: '箱型頂壓力', price: num(bb.boxHigh) } : null,
    num(stock.dynamicExit?.weeklyHigh52w) ? { label: '52週高點', price: num(stock.dynamicExit.weeklyHigh52w) } : null,
    ma60 && price && ma60 > price ? { label: '60MA 季線反壓', price: ma60 } : null
  ].filter((c) => c && c.price && price && c.price > price * 1.005);
  resistCandidates.sort((a, b) => a.price - b.price);
  const shortResist = resistCandidates[0] || null;

  // 挑選主要目標價：若現價低於合理估價，以合理估價為波段目標；若已高於合理價，改看前高壓力或下一級距 PE
  let primaryTarget = null;
  if (fairPrice && price && fairPrice > price * 1.02) {
    primaryTarget = { label: '合理估價', price: fairPrice };
  } else if (shortResist) {
    primaryTarget = shortResist;
  } else if (peBands.length) {
    const higherBand = peBands.find((b) => num(b.price) && price && num(b.price) > price * 1.03);
    if (higherBand) primaryTarget = { label: `PE ${higherBand.multiple}x 級距`, price: num(higherBand.price) };
  }
  if (!primaryTarget && fairPrice) {
    primaryTarget = { label: '合理估價', price: fairPrice };
  }

  // 挑選下檔防守支撐價（優先取距離現價至少 1.2% 的實質支撐，避免貼線時分母趨近 0）
  const rawSupports = [
    macd?.srCheck?.keySupportPrice ? { label: macd.srCheck.keySupportLabel || '近期支撐', price: num(macd.srCheck.keySupportPrice) } : null,
    ma20 ? { label: '20MA 月線', price: ma20 } : null,
    ma60 ? { label: '60MA 季線', price: ma60 } : null,
    num(dyn?.trailStopPrice) ? { label: '移動停利警戒', price: num(dyn.trailStopPrice) } : null,
    num(bb.boxLow) ? { label: '箱型底支撐', price: num(bb.boxLow) } : null,
    num(macd?.srCheck?.low20) ? { label: '近20日低點', price: num(macd.srCheck.low20) } : null,
    num(macd?.srCheck?.low60) ? { label: '近60日低點', price: num(macd.srCheck.low60) } : null
  ].filter((c) => c && c.price && price && c.price < price);

  // 去重並依價格高→低排序
  const uniqSupports = [];
  for (const s of rawSupports.sort((a, b) => b.price - a.price)) {
    if (!uniqSupports.some((u) => Math.abs(u.price - s.price) / s.price < 0.004)) {
      uniqSupports.push(s);
    }
  }
  let keySupport = uniqSupports.find((s) => ((price - s.price) / price) >= 0.012) || uniqSupports[0] || null;
  let brokeAllSupports = false;
  if (!keySupport && price) {
    brokeAllSupports = true;
    keySupport = { label: '紀律停損 (-6%)', price: Number((price * 0.94).toFixed(2)) };
  }

  const upsidePct = (primaryTarget?.price && price)
    ? Number((((primaryTarget.price - price) / price) * 100).toFixed(1))
    : null;
  const downsidePct = (keySupport?.price && price)
    ? Number((Math.max(0.5, ((price - keySupport.price) / price) * 100)).toFixed(1))
    : null;
  const rrRatio = (upsidePct !== null && downsidePct !== null && downsidePct > 0)
    ? (upsidePct > 0 ? Number((upsidePct / downsidePct).toFixed(2)) : 0)
    : null;

  let rrVerdict = { label: '資料不足', tone: 'neutral', desc: '尚無完整目標與支撐價位' };
  if (rrRatio !== null) {
    if (rrRatio >= 3.0) {
      rrVerdict = { label: `極佳 ${rrRatio}x`, tone: 'go', desc: '上檔潛在空間遠大於下檔停損風險（≥ 3 倍），賠率具吸引力' };
    } else if (rrRatio >= 2.0) {
      rrVerdict = { label: `划算 ${rrRatio}x`, tone: 'good', desc: '上檔空間約為下檔風險 2 倍以上，符合順勢進場賠率門檻' };
    } else if (rrRatio >= 1.2) {
      rrVerdict = { label: `普通 ${rrRatio}x`, tone: 'wait', desc: '風報比中性（1.2~2 倍），宜等拉回靠近支撐再切入以提高賠率' };
    } else {
      rrVerdict = { label: `偏低 ${rrRatio}x`, tone: 'avoid', desc: upsidePct <= 0 ? '現價已達或超過目標估價區，追高安全邊際不足' : '距下方停損較遠或上檔空間受限（< 1.2 倍），追價不划算' };
    }
  }

  // 建立視覺化關鍵價位橫尺節點
  const rulerRaw = [];
  if (keySupport?.price) rulerRaw.push({ key: 'support', role: '防守', label: keySupport.label, price: keySupport.price });
  if (price) rulerRaw.push({ key: 'current', role: '現價', label: '目前股價', price });
  if (shortResist?.price && (!primaryTarget || Math.abs(shortResist.price - primaryTarget.price) / primaryTarget.price > 0.03)) {
    rulerRaw.push({ key: 'resist', role: '短壓', label: shortResist.label, price: shortResist.price });
  }
  if (primaryTarget?.price && (!price || Math.abs(primaryTarget.price - price) / price > 0.005)) {
    rulerRaw.push({ key: 'target', role: '目標', label: primaryTarget.label, price: primaryTarget.price });
  }
  rulerRaw.sort((a, b) => a.price - b.price);
  const rMin = rulerRaw.length ? rulerRaw[0].price : 0;
  const rMax = rulerRaw.length ? rulerRaw[rulerRaw.length - 1].price : 1;
  const rSpan = Math.max(0.01, rMax - rMin);
  const rulerPoints = rulerRaw.map((pt) => ({
    ...pt,
    pct: rulerRaw.length <= 1 ? 50 : Math.round(6 + ((pt.price - rMin) / rSpan) * 88)
  }));

  // 完成 ① 操作定調燈文案（結合剛剛算好的支撐與月線價位）
  const supText = keySupport ? `${keySupport.label} (${fmtNum(keySupport.price)})` : '重要支撐';
  const ma20Text = ma20 ? `${fmtNum(ma20)} 元` : '月線';
  let stance = {
    tone: 'wait',
    badge: '觀望等待',
    quadrant: '多空整理',
    headline: '🟡 訊號中性整理，等待方向表態',
    action: `留意 ${ma20Text} 多空分界與量能變化。`,
    conflictNote: ''
  };

  if (fundStrong && techBull && !isOverheated) {
    const catalyst = isTripleToday ? ' × 三線同出成立' : (isBreakout ? ' × 箱型突破起漲' : '');
    stance = {
      tone: 'go',
      badge: '右側順勢佈局',
      quadrant: `體質優 (${Math.round(fundScore)}分) × 趨勢偏多 (${Math.round(techScore)}分)`,
      headline: `🟢 好公司 × 右側買點${catalyst}`,
      action: `基本面優良且股價站穩多方區，可參考風報比分批佈局；下檔防守設於 ${supText}。`,
      conflictNote: ''
    };
  } else if (fundStrong && techBull && isOverheated) {
    stance = {
      tone: 'caution',
      badge: '高檔不追・移動停利',
      quadrant: `體質優 (${Math.round(fundScore)}分) × 位階偏高`,
      headline: '🟠 好公司但短線位階偏高（持股續抱、空手勿追高）',
      action: `體質與動能皆強，惟現價溢價或乖離較大；持股可沿移動警戒價續抱，空手宜等回測 ${ma20Text} 不破再觀察。`,
      conflictNote: ''
    };
  } else if (fundStrong && !techBull) {
    const origBuy = /買進/.test(String(sc.decision || ''));
    stance = {
      tone: 'wait',
      badge: '好股等買點',
      quadrant: `體質優 (${Math.round(fundScore)}分) × 均線偏弱 (${Math.round(techScore)}分)`,
      headline: '🟡 好公司等買點（基本面低估，但技術面尚未翻多）',
      action: `切勿單看估值便宜就逆勢接刀！建議列入自選追蹤，等待帶量站回 20MA（${ma20Text}）${macdTurningUp ? '確認止跌' : '且 MACD 綠柱收斂翻紅'}再出手。`,
      conflictNote: origBuy ? `註：原估值模型雖標示「${sc.decision}」，因均線仍處空頭/整理，實戰改列左側觀察名單。` : ''
    };
  } else if (!fundStrong && techBull) {
    stance = {
      tone: 'caution',
      badge: '短線價差・嚴守停損',
      quadrant: `體質普通 (${Math.round(fundScore)}分) × 技術轉強 (${Math.round(techScore)}分)`,
      headline: isExcluded ? '🟠 景氣循環／題材短多（僅宜波段價差）' : '🟠 技術面轉強但基本面護城河一般',
      action: `短線動能偏多，適合依技術面紀律操作價差，不宜當作長線存股；若跌破 ${supText} 應果斷出場。`,
      conflictNote: ''
    };
  } else {
    stance = {
      tone: 'avoid',
      badge: '避開 / 風險控管',
      quadrant: `體質偏弱 (${Math.round(fundScore)}分) × 趨勢偏空 (${Math.round(techScore)}分)`,
      headline: '🔴 基本面與技術面皆處弱勢（建議避開或反彈減碼）',
      action: brokeAllSupports
        ? `股價已跌破近期重要支撐且基本面缺乏保護，切勿攤平，優先保留現金。`
        : `目前缺乏基本面保護與多方動能，資金效率偏低，建議轉看右側強勢好股。`,
      conflictNote: ''
    };
  }

  /* ========== ③ 紅旗異常清單（Red Flags Only） ========== */
  const redFlags = [];
  const pushFlag = (level, title, detail) => {
    if (redFlags.length < 6 && !redFlags.some((f) => f.title === title)) {
      redFlags.push({ level, title, detail: cleanFloatText(detail) });
    }
  };

  if (isExcluded) {
    pushFlag('high', '景氣循環／四大慘業警示', stock.industryFilter?.reason || '獲利易隨報價劇烈波動，不宜用低本益比存股邏輯買進');
  }
  if (sc.l1Profit === 'Fail') pushFlag('high', 'L1 獲利能力關卡未過', `ROE ${fmtPct(f.roe)} · 營益率 ${fmtPct(f.opMargin)}`);
  if (sc.l2Safety === 'Fail') pushFlag('high', 'L2 財務安全關卡未過', `負債比 ${fmtPct(f.debtRatio)} · 流動比 ${fmtPct(f.currentRatio)}`);
  if (num(f.fcfPerShare) !== null && num(f.fcfPerShare) < 0) {
    pushFlag('high', '自由現金流為負數', `每股自由現金流 ${fmtNum(f.fcfPerShare)} 元（營業現金流 ${fmtNum(f.ocfPerShare)} 元）`);
  }
  if (num(f.nonOpRatio) !== null && num(f.nonOpRatio) <= -20) {
    pushFlag('med', '業外虧損佔比偏高', `業外佔稅前比 ${fmtPct(f.nonOpRatio)}，留意匯損或一次性業外拖累`);
  } else if (num(f.coreRatio) !== null && num(f.coreRatio) < 75 && num(f.coreRatio) > 0) {
    pushFlag('med', '本業獲利佔比偏低', `本業比僅 ${fmtPct(f.coreRatio)}，獲利較仰賴業外收益`);
  }
  if (num(f.debtRatio) !== null && num(f.debtRatio) >= 55) {
    pushFlag('med', '負債比率偏高', `負債比率達 ${fmtPct(f.debtRatio)}（標準 < 50%）`);
  }
  if (num(mr.yoyPct) !== null && num(mr.yoyPct) <= -10) {
    pushFlag('med', '近期月營收明顯年減', `${mr.latestMonth || '最新月'}營收 YoY ${fmtPct(mr.yoyPct)}（累計 YoY ${fmtPct(mr.cumYoyPct)}）`);
  } else if (num(f.earningsGrowth) !== null && num(f.earningsGrowth) <= -15) {
    pushFlag('med', '獲利成長率衰退', `近期獲利年增率 ${fmtPct(f.earningsGrowth)}`);
  }
  const avgVolLots = num(ts.volLots) ?? num(stock.ma?.volumeLots?.ma20) ?? num(stock.ma?.volumeLots?.ma1);
  if (/偏低|不足/.test(String(tech.liquidity || '')) || (avgVolLots !== null && avgVolLots < 300)) {
    pushFlag('low', '成交量流動性偏低', `近期成交約 ${avgVolLots !== null ? Math.round(avgVolLots).toLocaleString('zh-TW') : '-'} 張（日均 < 300 張進出須留意滑價）`);
  }
  if (Array.isArray(em?.items)) {
    for (const it of em.items) {
      if (it.state !== 'fail') continue;
      // 跳過已由上方更精準涵蓋的業外/負債/現金流項目
      if ([5, 7, 8].includes(Number(it.no))) continue;
      pushFlag('low', `艾蜜莉體質注意：${it.title}`, `${it.value}（標準：${it.std}）`);
    }
  }

  const checkSuites = [
    {
      key: 'four',
      label: '四關卡',
      value: sc.fourLevelsStatus || '-',
      tone: sc.fourLevelsStatus === '優良' ? 'go' : (/待觀察|普通/.test(String(sc.fourLevelsStatus)) ? 'wait' : 'avoid')
    },
    fv ? {
      key: 'fv',
      label: '價值五條件',
      value: `${fv.passedCount}/${5}`,
      tone: fv.passedCount >= 4 ? 'go' : (fv.passedCount >= 3 ? 'wait' : 'avoid')
    } : null,
    em ? {
      key: 'emily',
      label: '艾蜜莉體質',
      value: `${em.passed}/${em.checked} ${em.grade}`,
      tone: em.grade === '優良' ? 'go' : (em.grade === '正常' ? 'good' : 'caution')
    } : null,
    zu ? {
      key: 'zulu',
      label: '祖魯成長',
      value: `${zu.passed}/${zu.checked} ${zu.grade}`,
      tone: zu.grade === '強勢成長' ? 'go' : (zu.grade === '觀察' ? 'wait' : 'neutral')
    } : null
  ].filter(Boolean);

  /* ========== ④ 土洋大戶籌碼同步率 ========== */
  const h5 = stock.chips?.history5w || {};
  const overArr = Array.isArray(h5.over1000) ? h5.over1000 : [];
  const deltaOver = num(h5.deltaOver1000) ?? (overArr.length >= 2 ? Number((num(overArr[overArr.length - 1]) - num(overArr[0])).toFixed(2)) : null);
  const delta1w = overArr.length >= 2 ? Number((num(overArr[overArr.length - 1]) - num(overArr[overArr.length - 2])).toFixed(2)) : null;
  const deltaRetail = num(h5.deltaUnder100);

  const whaleBuying = (deltaOver !== null && deltaOver >= 0.35) || (deltaOver !== null && deltaOver >= 0 && delta1w !== null && delta1w >= 0.25);
  const whaleSelling = (deltaOver !== null && deltaOver <= -0.35) || (deltaOver !== null && deltaOver <= 0 && delta1w !== null && delta1w <= -0.25);

  const inst5 = num(chipSum?.inst5);
  const inst20 = num(chipSum?.inst20);
  const inst5Ratio = num(chipSum?.inst5Ratio);
  const foreign5 = num(chipSum?.foreign5);
  const trust5 = num(chipSum?.trust5);
  const margin5 = num(chipSum?.margin5);
  const margin5Pct = num(chipSum?.margin5Pct);

  const hasInstData = inst5 !== null;
  const instBuying = hasInstData && inst5 > 0 && ((inst5Ratio ?? 0) >= 0.4 || (inst20 ?? 0) > 0);
  const instSelling = hasInstData && inst5 < 0 && ((inst5Ratio ?? 0) <= -0.4 || (inst20 ?? 0) < 0);

  let chipSync = {
    tone: 'neutral',
    badge: '籌碼中性',
    headline: '⚪ 法人與大戶進出平淡（籌碼中性整理）',
    subNote: ''
  };

  if (hasInstData) {
    const bothBuyTag = (foreign5 > 0 && trust5 > 0) ? '（外資＋投信土洋同買）' : (trust5 > 0 ? '（投信認養加碼）' : '');
    if (instBuying && whaleBuying) {
      chipSync = {
        tone: 'go',
        badge: '主力高度共振',
        headline: `🔥 三大法人與千張大戶同步吸籌${bothBuyTag}`,
        subNote: deltaRetail !== null && deltaRetail < 0 ? '散戶同步退場，籌碼快速向大戶集中。' : '短中線主力方向一致偏多。'
      };
    } else if (instBuying && !whaleSelling) {
      chipSync = {
        tone: 'good',
        badge: '法人買超主導',
        headline: `🟢 近 5 日法人偏多買超${bothBuyTag}・大戶籌碼穩定`,
        subNote: margin5Pct !== null && margin5Pct < 0 ? '搭配融資減肥，籌碼結構健康。' : '法人買盤支撐，大戶未見明顯鬆動。'
      };
    } else if (!instSelling && whaleBuying) {
      chipSync = {
        tone: 'good',
        badge: '大戶暗中吸籌',
        headline: '🐋 千張大戶持股增加・法人進出中性',
        subNote: deltaRetail !== null && deltaRetail < 0 ? '散戶比重下降，中長線大戶悄悄收集籌碼。' : '中長線大戶比重上升。'
      };
    } else if (instBuying && whaleSelling) {
      chipSync = {
        tone: 'caution',
        badge: '籌碼土洋分歧',
        headline: '⚠️ 短線法人買超，但千張大戶逢高減碼',
        subNote: '留意是否為短線隔日沖或拉高出貨，不宜過度追價。'
      };
    } else if (instSelling && whaleBuying) {
      chipSync = {
        tone: 'wait',
        badge: '法人丟大戶撿',
        headline: '🟡 法人短線調節，但千張大戶逢低承接',
        subNote: '常見於底部換手階段，等法人賣壓減輕後易有轉折。'
      };
    } else if (instSelling && whaleSelling) {
      const retailTrap = (deltaRetail !== null && deltaRetail > 0.3) || (margin5Pct !== null && margin5Pct > 3);
      chipSync = {
        tone: 'avoid',
        badge: '主力同步調節',
        headline: '❄️ 三大法人與千張大戶同步站在賣方',
        subNote: retailTrap ? '⚠️ 散戶／融資逆勢增加接刀，籌碼趨於凌亂，宜保守看待。' : '主力籌碼持續流出，上檔套牢賣壓較重。'
      };
    }
  } else {
    if (whaleBuying && deltaRetail !== null && deltaRetail <= -0.3) {
      chipSync = {
        tone: 'go',
        badge: '大戶吸籌集中',
        headline: '🐋 千張大戶吸籌・散戶退場（籌碼趨於集中）',
        subNote: '集保大戶比例上升、百張以下散戶減少，籌碼流向主力。'
      };
    } else if (whaleBuying) {
      chipSync = {
        tone: 'good',
        badge: '大戶微幅增持',
        headline: '🟢 千張大戶持股比例增加',
        subNote: `外資持股約 ${fmtPct(stock.chips?.foreignPct, 1)}，大戶籌碼偏多。`
      };
    } else if (whaleSelling && deltaRetail !== null && deltaRetail >= 0.3) {
      chipSync = {
        tone: 'avoid',
        badge: '大戶丟散戶撿',
        headline: '❄️ 千張大戶減碼・散戶接手（籌碼趨於分散）',
        subNote: '大戶比重下滑且散戶增加，上攻動能易受壓抑。'
      };
    } else if (deltaRetail !== null && deltaRetail <= -0.8) {
      chipSync = {
        tone: 'good',
        badge: '散戶退場沉澱',
        headline: '🟢 百張以下散戶退場・千張大戶持股穩定',
        subNote: '浮額逐漸沉澱，等待成交量放大點火。'
      };
    }
  }

  const chipPills = [
    {
      label: '千張大戶',
      value: chipDist.over1000Pct !== null ? fmtPct(chipDist.over1000Pct, 1) : '-',
      sub: deltaOver !== null ? `近2月 ${deltaOver > 0 ? '+' : ''}${deltaOver.toFixed(2)}%` : '無週變化',
      delta: deltaOver
    },
    hasInstData
      ? {
          label: '三大法人 5 日',
          value: `${signed(inst5)} 張`,
          sub: `外 ${signed(foreign5)} · 投 ${signed(trust5)}`,
          delta: inst5
        }
      : {
          label: '外資持股',
          value: fmtPct(stock.chips?.foreignPct, 1),
          sub: `主力評分 ${fmtNum(stock.chips?.smartScore, 0)}`,
          delta: null
        },
    {
      label: '百張以下散戶',
      value: chipDist.under100Pct !== null ? fmtPct(chipDist.under100Pct, 1) : '-',
      sub: deltaRetail !== null ? `近2月 ${deltaRetail > 0 ? '+' : ''}${deltaRetail.toFixed(2)}%${deltaRetail < 0 ? ' (集中)' : ''}` : '-',
      delta: deltaRetail !== null ? -deltaRetail : null // 散戶減少對籌碼為正向
    },
    margin5 !== null
      ? {
          label: '融資 5 日增減',
          value: `${signed(margin5)} 張`,
          sub: `幅度 ${margin5Pct > 0 ? '+' : ''}${fmtPct(margin5Pct, 1)} · 券資 ${fmtPct(chipSum?.shortRatio, 1)}`,
          delta: -margin5 // 融資減少為籌碼沉澱正向
        }
      : {
          label: '千張大戶人數',
          value: chipDist.holders1000 !== null ? `${fmtNum(chipDist.holders1000, 0)} 人` : '-',
          sub: h5.deltaHolders1000 !== undefined && h5.deltaHolders1000 !== null ? `近2月 ${h5.deltaHolders1000 > 0 ? '+' : ''}${h5.deltaHolders1000} 人` : '-',
          delta: num(h5.deltaHolders1000)
        }
  ];

  return {
    stance,
    riskReward: {
      rrRatio,
      upsidePct,
      downsidePct,
      verdict: rrVerdict,
      support: keySupport,
      shortResist,
      target: primaryTarget,
      fairPrice,
      brokeAllSupports,
      rulerPoints,
      peg: num(zu?.peg),
      pos1yPct: num(bb.position1yPct)
    },
    redFlagScan: {
      count: redFlags.length,
      flags: redFlags,
      suites: checkSuites
    },
    chipSync: {
      ...chipSync,
      pills: chipPills
    },
    chipDist
  };
}
