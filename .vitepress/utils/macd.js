/**
 * 台股 MACD(12, 26, 9) 多空動能與轉折分析模組
 *
 * 公式與後端 Stock_GVI_Unified.py（XQ 全球贏家／台灣看盤軟體標準）一致：
 *   WC = (High + Low + Close * 2) / 4
 *   EMA12 = EMA(WC, 12), EMA26 = EMA(WC, 26)
 *   DIF = EMA12 - EMA26（快線）
 *   MACD = EMA(DIF, 9)（慢線 / DEM）
 *   OSC = DIF - MACD（紅綠柱，>0 紅柱、<0 綠柱）
 *
 * 涵蓋四大觀察維度與六大操作口訣：
 * 1. MACD 黃金交叉 / 死亡交叉（區分零軸上方與零軸下方）
 * 2. 紅綠柱變化（紅柱放大／縮短、綠柱放大／縮短與連續天數）
 * 3. 零軸位置（零軸上方偏多／零軸下方偏空／過渡期）
 * 4. 配合 K 線趨勢（20MA/60MA）、成交量變化、支撐與壓力位置交叉確認
 */

function isNum(v) {
  return typeof v === 'number' && Number.isFinite(v);
}

function round2(v) {
  return isNum(v) ? Number(v.toFixed(2)) : null;
}

function computeEma(values, span) {
  const alpha = 2 / (span + 1);
  const out = new Array(values.length);
  for (let i = 0; i < values.length; i++) {
    out[i] = i === 0 ? values[0] : alpha * values[i] + (1 - alpha) * out[i - 1];
  }
  return out;
}

function computeSma(values, win) {
  const out = new Array(values.length).fill(null);
  let sum = 0;
  for (let i = 0; i < values.length; i++) {
    const v = isNum(values[i]) ? values[i] : 0;
    sum += v;
    if (i >= win) {
      const old = isNum(values[i - win]) ? values[i - win] : 0;
      sum -= old;
    }
    if (i >= win - 1) {
      out[i] = sum / win;
    }
  }
  return out;
}

function classifyHistogramBar(osc, prevOsc) {
  if (!isNum(osc) || !isNum(prevOsc)) return 'neutral';
  if (osc > 0) {
    return osc >= prevOsc ? 'red_expanding' : 'red_shrinking';
  }
  if (osc < 0) {
    return osc <= prevOsc ? 'green_expanding' : 'green_shrinking';
  }
  return 'neutral';
}

function classifyCrossZone(dif, macd) {
  if (dif > 0 && macd > 0) return 'above_zero';
  if (dif < 0 && macd < 0) return 'below_zero';
  return 'near_zero';
}

function zoneText(zone) {
  if (zone === 'above_zero') return '零軸上方';
  if (zone === 'below_zero') return '零軸下方';
  return '零軸附近';
}

/**
 * 計算每日完整 MACD 與均線／均量序列
 */
export function computeMacdSeries(rawPoints, fast = 12, slow = 26, signal = 9) {
  if (!Array.isArray(rawPoints) || rawPoints.length < slow + signal) {
    return [];
  }

  const pts = rawPoints
    .map((p) => {
      const close = Number(p.close);
      if (!p.date || !Number.isFinite(close)) return null;
      const open = Number.isFinite(Number(p.open)) && p.open !== null && p.open !== '' ? Number(p.open) : close;
      const high = Number.isFinite(Number(p.high)) && p.high !== null && p.high !== '' ? Number(p.high) : close;
      const low = Number.isFinite(Number(p.low)) && p.low !== null && p.low !== '' ? Number(p.low) : close;
      const volume = Number.isFinite(Number(p.volume)) && p.volume !== null && p.volume !== '' ? Number(p.volume) : 0;
      return { date: String(p.date).trim(), open, high, low, close, volume };
    })
    .filter(Boolean);

  if (pts.length < slow + signal) return [];

  const wc = pts.map((p) => (p.high + p.low + p.close * 2) / 4);
  const closes = pts.map((p) => p.close);
  const vols = pts.map((p) => p.volume);

  const emaFast = computeEma(wc, fast);
  const emaSlow = computeEma(wc, slow);
  const difArr = wc.map((_, i) => emaFast[i] - emaSlow[i]);
  const macdArr = computeEma(difArr, signal);
  const oscArr = difArr.map((d, i) => d - macdArr[i]);

  const ma5 = computeSma(closes, 5);
  const ma20 = computeSma(closes, 20);
  const ma60 = computeSma(closes, 60);
  const volMa5 = computeSma(vols, 5);
  const volMa20 = computeSma(vols, 20);

  return pts.map((p, i) => {
    const prevOsc = i > 0 ? oscArr[i - 1] : oscArr[i];
    const osc = oscArr[i];
    const dif = difArr[i];
    const macd = macdArr[i];
    let cross = null;
    let crossZone = null;

    if (i >= slow) {
      if (prevOsc <= 0 && osc > 0) {
        cross = 'golden';
        crossZone = classifyCrossZone(dif, macd);
      } else if (prevOsc >= 0 && osc < 0) {
        cross = 'death';
        crossZone = classifyCrossZone(dif, macd);
      }
    }

    return {
      ...p,
      dif,
      macd,
      osc,
      histState: i > 0 ? classifyHistogramBar(osc, prevOsc) : 'neutral',
      cross,
      crossZone,
      ma5: ma5[i],
      ma20: ma20[i],
      ma60: ma60[i],
      volMa5: volMa5[i],
      volMa20: volMa20[i]
    };
  });
}

/**
 * 執行完整 MACD 多空動能與四維度搭配分析
 */
export function analyzeMacd(rawPoints, fast = 12, slow = 26, signal = 9) {
  const series = computeMacdSeries(rawPoints, fast, slow, signal);
  if (series.length < slow + signal) return null;

  const n = series.length;
  const cur = series[n - 1];
  const prev = series[n - 2];

  // 1. 尋找最近一次黃金交叉與死亡交叉
  let lastGoldenCross = null;
  let lastDeathCross = null;
  for (let i = n - 1; i >= slow; i--) {
    const row = series[i];
    if (!lastGoldenCross && row.cross === 'golden') {
      lastGoldenCross = {
        date: row.date,
        index: i,
        daysAgo: n - 1 - i,
        zone: row.crossZone,
        zoneLabel: zoneText(row.crossZone),
        dif: round2(row.dif),
        macd: round2(row.macd)
      };
    }
    if (!lastDeathCross && row.cross === 'death') {
      lastDeathCross = {
        date: row.date,
        index: i,
        daysAgo: n - 1 - i,
        zone: row.crossZone,
        zoneLabel: zoneText(row.crossZone),
        dif: round2(row.dif),
        macd: round2(row.macd)
      };
    }
    if (lastGoldenCross && lastDeathCross) break;
  }

  const recentGolden = lastGoldenCross && lastGoldenCross.daysAgo <= 5 && cur.osc > 0;
  const recentDeath = lastDeathCross && lastDeathCross.daysAgo <= 5 && cur.osc < 0;

  let crossTone = cur.osc > 0 ? 'bull' : (cur.osc < 0 ? 'bear' : 'neutral');
  let crossBadge = '觀望整理';
  let crossDesc = '';

  if (cur.cross === 'golden' || recentGolden) {
    const g = lastGoldenCross;
    const when = g.daysAgo === 0 ? '今日' : `${g.daysAgo} 日前 (${g.date})`;
    if (g.zone === 'below_zero') {
      crossTone = 'watch';
      crossBadge = `🟡 低檔黃金交叉（${when}）`;
      crossDesc = 'DIF 在零軸下方由下往上穿越 MACD，屬空頭反彈或初步轉強訊號，須搭配量價與支撐確認。';
    } else if (g.zone === 'above_zero') {
      crossTone = 'bull';
      crossBadge = `🔥 零軸上方黃金交叉（${when}）`;
      crossDesc = '多頭架構下 DIF 再度上穿 MACD，留意多頭續航攻勢。';
    } else {
      crossTone = 'bull';
      crossBadge = `📈 零軸附近黃金交叉（${when}）`;
      crossDesc = '短期動能轉強並逼近零軸，觀察能否帶量站穩零軸上方。';
    }
  } else if (cur.cross === 'death' || recentDeath) {
    const d = lastDeathCross;
    const when = d.daysAgo === 0 ? '今日' : `${d.daysAgo} 日前 (${d.date})`;
    if (d.zone === 'above_zero') {
      crossTone = 'caution';
      crossBadge = `⚠️ 零軸上方死亡交叉（${when}）`;
      crossDesc = '多頭趨勢中 DIF 跌破 MACD，代表多方動能轉弱，留意減碼保護獲利。';
    } else if (d.zone === 'below_zero') {
      crossTone = 'bear';
      crossBadge = `🔻 零軸下方死亡交叉（${when}）`;
      crossDesc = '空頭架構下再度死叉，空方動能延續，嚴守風險紀律。';
    } else {
      crossTone = 'bear';
      crossBadge = `⚠️ 零軸附近死亡交叉（${when}）`;
      crossDesc = '多空分界處出現死叉，留意減碼訊號並觀察重要支撐。';
    }
  } else if (cur.osc > 0) {
    crossTone = 'bull';
    crossBadge = '🔴 多頭排列（DIF > MACD）';
    crossDesc = lastGoldenCross
      ? `維持金叉後多方格局（上次金叉：${lastGoldenCross.date}，距今 ${lastGoldenCross.daysAgo} 日，${lastGoldenCross.zoneLabel}）。`
      : 'DIF 位於 MACD 之上，多方動能佔優。';
  } else {
    crossTone = 'bear';
    crossBadge = '🟢 空頭排列（DIF < MACD）';
    crossDesc = lastDeathCross
      ? `維持死叉後偏空格局（上次死叉：${lastDeathCross.date}，距今 ${lastDeathCross.daysAgo} 日，${lastDeathCross.zoneLabel}）。`
      : 'DIF 位於 MACD 之下，空方動能佔優。';
  }

  // 2. 紅綠柱變化（OSC = DIF - MACD）與連續天數
  const histState = cur.histState;
  let histStreak = 1;
  for (let i = n - 2; i >= 1; i--) {
    if (series[i].histState === histState) histStreak++;
    else break;
  }

  const histMetaMap = {
    red_expanding: {
      label: `🔴 紅柱逐漸放大（連 ${histStreak} 日）`,
      shortLabel: '紅柱放大',
      tone: 'bull',
      desc: '多方動能增強，觀察多方攻勢是否延續。'
    },
    red_shrinking: {
      label: `🔴 紅柱逐漸縮短（連 ${histStreak} 日）`,
      shortLabel: '紅柱縮短',
      tone: 'caution',
      desc: '多方動能開始減弱，提高警戒，留意高檔獲利保護。'
    },
    green_expanding: {
      label: `🟢 綠柱逐漸放大（連 ${histStreak} 日）`,
      shortLabel: '綠柱放大',
      tone: 'bear',
      desc: '空方動能增強，暫不宜逆勢搶反彈。'
    },
    green_shrinking: {
      label: `🟢 綠柱逐漸縮短（連 ${histStreak} 日）`,
      shortLabel: '綠柱縮短',
      tone: 'watch',
      desc: '空方力道可能正在減弱，觀察是否醞釀低檔止跌或金叉。'
    },
    neutral: {
      label: '⚪ 柱體貼近零軸',
      shortLabel: '貼近零軸',
      tone: 'neutral',
      desc: '多空動能暫時平衡，等待方向表態。'
    }
  };
  const histMeta = histMetaMap[histState] || histMetaMap.neutral;

  const recentOsc = series.slice(Math.max(0, n - 5)).map((r) => ({
    date: r.date.slice(5),
    osc: round2(r.osc),
    histState: r.histState
  }));

  // 3. 零軸位置（多空趨勢基準）
  let zeroState = 'below_zero';
  let zeroLabel = '';
  let zeroTone = 'neutral';
  let zeroDesc = '';
  if (cur.dif > 0 && cur.macd > 0) {
    zeroState = 'above_zero';
    zeroLabel = '📈 零軸上方（整體趨勢偏多）';
    zeroTone = 'bull';
    zeroDesc = `DIF (${round2(cur.dif)}) 與 MACD (${round2(cur.macd)}) 皆位於零軸之上，中期多頭占優。`;
  } else if (cur.dif < 0 && cur.macd < 0) {
    zeroState = 'below_zero';
    zeroLabel = '📉 零軸下方（整體趨勢偏空）';
    zeroTone = 'bear';
    zeroDesc = `DIF (${round2(cur.dif)}) 與 MACD (${round2(cur.macd)}) 皆位於零軸之下，偏空整理或低檔築底。`;
  } else if (cur.dif >= 0 && cur.macd <= 0) {
    zeroState = 'crossing_up';
    zeroLabel = '🔄 零軸突破過渡（DIF 率先站上零軸）';
    zeroTone = 'watch';
    zeroDesc = `快線 DIF (${round2(cur.dif)}) 已翻正，慢線 MACD (${round2(cur.macd)}) 仍在零軸下，觀察翻多確認。`;
  } else {
    zeroState = 'crossing_down';
    zeroLabel = '🔄 零軸回測過渡（DIF 跌落零軸下方）';
    zeroTone = 'caution';
    zeroDesc = `快線 DIF (${round2(cur.dif)}) 已轉負，慢線 MACD (${round2(cur.macd)}) 仍在零軸上，留意趨勢轉弱。`;
  }

  // 4. 四維度配合確認（K 線趨勢、成交量、支撐與壓力、MACD 動能）
  // 4.1 K 線與趨勢方向
  const prevMa20 = n >= 6 && isNum(series[n - 6].ma20) ? series[n - 6].ma20 : null;
  const ma20Rising = isNum(cur.ma20) && isNum(prevMa20) ? cur.ma20 > prevMa20 : null;
  const aboveMa20 = isNum(cur.ma20) ? cur.close >= cur.ma20 : null;
  const aboveMa60 = isNum(cur.ma60) ? cur.close >= cur.ma60 : null;
  const isRedK = cur.close >= cur.open;

  let trendTone = 'neutral';
  let trendStatus = '均線整理中';
  let trendDetail = '';
  if (aboveMa20 && aboveMa60 && (ma20Rising === null || ma20Rising)) {
    trendTone = 'bull';
    trendStatus = '偏多確認（站上月季線）';
    trendDetail = `收 ${round2(cur.close)}（${isRedK ? '紅K' : '黑K'}），站上 20MA (${round2(cur.ma20)}) 與 60MA (${round2(cur.ma60)})。`;
  } else if (aboveMa20) {
    trendTone = 'watch';
    trendStatus = '短線轉強（站上月線）';
    trendDetail = `收 ${round2(cur.close)} 站上 20MA (${round2(cur.ma20)})${isNum(cur.ma60) ? `，60MA 位於 ${round2(cur.ma60)}` : ''}。`;
  } else if (aboveMa60) {
    trendTone = 'caution';
    trendStatus = '跌破月線（守季線觀察）';
    trendDetail = `收 ${round2(cur.close)} 低於 20MA (${round2(cur.ma20)})，但仍守在 60MA (${round2(cur.ma60)}) 之上。`;
  } else {
    trendTone = 'bear';
    trendStatus = '趨勢偏空（位於月季線下）';
    trendDetail = `收 ${round2(cur.close)} 低於 20MA (${round2(cur.ma20)})${isNum(cur.ma60) ? ` 與 60MA (${round2(cur.ma60)})` : ''}。`;
  }

  // 4.2 成交量變化
  const volLots = Math.round(cur.volume / 1000);
  const volMa5Lots = isNum(cur.volMa5) ? Math.round(cur.volMa5 / 1000) : null;
  const volMa20Lots = isNum(cur.volMa20) ? Math.round(cur.volMa20 / 1000) : null;
  const volRatio20 = isNum(cur.volMa20) && cur.volMa20 > 0 ? cur.volume / cur.volMa20 : null;
  const volRatio5 = isNum(cur.volMa5) && cur.volMa5 > 0 ? cur.volume / cur.volMa5 : null;

  let volTone = 'neutral';
  let volStatus = '量能資料不足';
  let volDetail = '';
  if (isNum(volRatio20)) {
    if (volRatio20 >= 1.2) {
      volTone = 'bull';
      volStatus = `放量確認（${volRatio20.toFixed(2)}x 月均量）`;
      volDetail = `今日 ${volLots.toLocaleString()} 張，高於 20 日均量 (${volMa20Lots?.toLocaleString()} 張)，動能具成交量支持。`;
    } else if (volRatio20 >= 0.7) {
      volTone = 'watch';
      volStatus = `量能溫和（${volRatio20.toFixed(2)}x 月均量）`;
      volDetail = `今日 ${volLots.toLocaleString()} 張（5日均 ${volMa5Lots?.toLocaleString()} / 20日均 ${volMa20Lots?.toLocaleString()} 張）。`;
    } else {
      volTone = 'caution';
      volStatus = `量能偏縮（${volRatio20.toFixed(2)}x 月均量）`;
      volDetail = `今日 ${volLots.toLocaleString()} 張低於月均量 (${volMa20Lots?.toLocaleString()} 張)，若出現金叉須防假突破。`;
    }
  }

  // 4.3 支撐與壓力位置（用前 20 / 60 日高低點避免把當日突破或跌破混入前波區間）
  const prev20Slice = series.slice(Math.max(0, n - 21), n - 1);
  const prev60Slice = series.slice(Math.max(0, n - 61), n - 1);
  const low20 = prev20Slice.length ? Math.min(...prev20Slice.map((r) => r.low)) : cur.low;
  const high20 = prev20Slice.length ? Math.max(...prev20Slice.map((r) => r.high)) : cur.high;
  const low60 = prev60Slice.length ? Math.min(...prev60Slice.map((r) => r.low)) : cur.low;
  const high60 = prev60Slice.length ? Math.max(...prev60Slice.map((r) => r.high)) : cur.high;

  const brokeLow20 = cur.close < low20;
  const brokeBothMa = aboveMa20 === false && aboveMa60 === false;
  const brokeImportantSupport = brokeLow20 || brokeBothMa;

  // 挑選最近的重要支撐與壓力參考價
  const supportCandidates = [
    { label: '20MA 月線', price: cur.ma20 },
    { label: '60MA 季線', price: cur.ma60 },
    { label: '近20日低點', price: low20 }
  ].filter((c) => isNum(c.price) && c.price > 0);

  const belowSupports = supportCandidates.filter((c) => c.price <= cur.close).sort((a, b) => b.price - a.price);
  const keySupport = belowSupports[0] || { label: '近60日低點', price: low60 };
  const distSupportPct = keySupport.price > 0 ? ((cur.close - keySupport.price) / keySupport.price) * 100 : null;

  const resistanceCandidates = [
    { label: '近20日高點', price: high20 },
    { label: '近60日高點', price: high60 },
    { label: '20MA 月線', price: cur.ma20 },
    { label: '60MA 季線', price: cur.ma60 }
  ].filter((c) => isNum(c.price) && c.price > cur.close);
  resistanceCandidates.sort((a, b) => a.price - b.price);
  const keyResistance = resistanceCandidates[0] || { label: '近20日高點', price: high20 };
  const distResistancePct = cur.close > 0 ? ((keyResistance.price - cur.close) / cur.close) * 100 : null;

  let srTone = 'neutral';
  let srStatus = '區間震盪觀察';
  let srDetail = '';
  if (brokeImportantSupport) {
    srTone = 'bear';
    srStatus = brokeLow20 ? '跌破前 20 日支撐低點' : '跌破月線與季線支撐';
    srDetail = `收 ${round2(cur.close)} 已破重要支撐（前20日低 ${round2(low20)} / 月線 ${round2(cur.ma20)} / 季線 ${round2(cur.ma60)}），務必嚴守停損紀律。`;
  } else if (isNum(distSupportPct) && distSupportPct <= 3.0) {
    srTone = 'watch';
    srStatus = `回測支撐附近（${keySupport.label}）`;
    srDetail = `距支撐 ${keySupport.label} (${round2(keySupport.price)}) 僅 +${distSupportPct.toFixed(1)}%，短壓看 ${keyResistance.label} (${round2(keyResistance.price)})。`;
  } else if (cur.close >= high20) {
    srTone = 'bull';
    srStatus = '突破前 20 日高點壓力';
    srDetail = `已站上前20日高點 (${round2(high20)})，下方支撐看 ${keySupport.label} (${round2(keySupport.price)})。`;
  } else {
    srTone = 'bull';
    srStatus = '守穩支撐區間內';
    srDetail = `支撐 ${keySupport.label} (${round2(keySupport.price)}) · 壓力 ${keyResistance.label} (${round2(keyResistance.price)}，空間 ${isNum(distResistancePct) ? `${distResistancePct >= 0 ? '+' : ''}${distResistancePct.toFixed(1)}%` : '-'})。`;
  }

  // 5. 六大 MACD 操作口訣自動對照與高亮
  const mantras = [
    {
      id: 'low_golden',
      text: '低檔黃金交叉，觀察買進機會',
      active: Boolean(recentGolden && lastGoldenCross.zone === 'below_zero'),
      tone: 'watch'
    },
    {
      id: 'above_golden',
      text: '零軸上方再交叉，留意多頭續航',
      active: Boolean(recentGolden && lastGoldenCross.zone === 'above_zero'),
      tone: 'bull'
    },
    {
      id: 'red_expand',
      text: '紅柱持續放大，觀察多方攻勢',
      active: histState === 'red_expanding',
      tone: 'bull'
    },
    {
      id: 'red_shrink',
      text: '紅柱開始縮短，提高警戒',
      active: histState === 'red_shrinking',
      tone: 'caution'
    },
    {
      id: 'death_cross',
      text: '死亡交叉出現，留意減碼訊號',
      active: Boolean(recentDeath),
      tone: 'bear'
    },
    {
      id: 'break_support',
      text: '跌破重要支撐，嚴守停損紀律',
      active: brokeImportantSupport,
      tone: 'bear'
    }
  ];

  // 6. 綜合動能解讀橫幅（把落後指標提醒 + 量價支撐確認整合起來）
  let summaryTone = 'neutral';
  let summaryHeadline = '';
  let summaryAdvice = '';

  if (brokeImportantSupport && (recentDeath || cur.osc < 0)) {
    summaryTone = 'bear';
    summaryHeadline = '🚨 空方主導且跌破重要支撐 — 嚴守停損與減碼紀律';
    summaryAdvice = `MACD 位於${zeroState === 'below_zero' ? '零軸下方' : '轉弱區'}且${histMeta.shortLabel}，加上股價跌破重要支撐（${srStatus}），切勿逆勢攤平，優先控管風險。`;
  } else if (recentDeath) {
    summaryTone = lastDeathCross.zone === 'above_zero' ? 'caution' : 'bear';
    summaryHeadline = `⚠️ ${lastDeathCross.zoneLabel}出現死亡交叉 — 留意減碼訊號`;
    summaryAdvice = `DIF 由上往下跌破 MACD（${lastDeathCross.date}），多方動能轉弱。請檢查是否跌破 ${keySupport.label} (${round2(keySupport.price)}) 決定分批獲利了結或停損。`;
  } else if (recentGolden) {
    const confirmedByTrendAndVol = (aboveMa20 === true) && (volTone === 'bull');
    if (lastGoldenCross.zone === 'above_zero') {
      summaryTone = 'bull';
      summaryHeadline = confirmedByTrendAndVol
        ? '🔥 零軸上方黃金交叉 × 量價齊揚 — 留意多頭續航'
        : '📈 零軸上方黃金交叉 — 留意多頭續航（補量更佳）';
      summaryAdvice = confirmedByTrendAndVol
        ? `多頭架構再金叉且放量站穩月線（${volStatus}），趨勢延續力道佳；防守支撐看 ${keySupport.label} (${round2(keySupport.price)})。`
        : `雖於零軸上方黃金交叉，但 MACD 屬落後指標，目前${volStatus}，建議搭配突破 ${keyResistance.label} (${round2(keyResistance.price)}) 或補量確認再分批布局。`;
    } else {
      summaryTone = confirmedByTrendAndVol ? 'bull' : 'watch';
      summaryHeadline = confirmedByTrendAndVol
        ? '🟡 低檔黃金交叉 × 量價轉強 — 觀察買進機會'
        : '🟡 低檔黃金交叉（零軸下方）— 屬初步轉強，勿單憑交叉追價';
      summaryAdvice = confirmedByTrendAndVol
        ? `零軸下方出現黃金交叉且已有量能與月線支撐配合，可觀察波段轉折機會，並以 ${keySupport.label} (${round2(keySupport.price)}) 作為停損參考。`
        : `目前仍在零軸下方且${trendStatus}、${volStatus}。MACD 屬落後型指標，金叉不代表必漲，建議等待站穩月線 (${round2(cur.ma20)}) 與成交量放大後再進場。`;
    }
  } else if (histState === 'red_expanding') {
    summaryTone = zeroState === 'above_zero' ? 'bull' : 'watch';
    summaryHeadline = zeroState === 'above_zero'
      ? `🔴 零軸上方紅柱持續放大（連 ${histStreak} 日）— 觀察多方攻勢`
      : `🔴 零軸下方紅柱放大（連 ${histStreak} 日）— 反彈動能增強中`;
    summaryAdvice = zeroState === 'above_zero'
      ? `多頭趨勢且紅柱放大，動能正向擴張；留意上方壓力 ${keyResistance.label} (${round2(keyResistance.price)})，防守看 ${keySupport.label} (${round2(keySupport.price)})。`
      : `反彈動能正在增強，但整體仍在零軸下方，留意挑戰月線 (${round2(cur.ma20)}) 與零軸時的量能變化。`;
  } else if (histState === 'red_shrinking') {
    summaryTone = 'caution';
    summaryHeadline = `🟠 紅柱開始縮短（連 ${histStreak} 日）— 多方動能減弱，提高警戒`;
    summaryAdvice = `雖然 DIF 仍在 MACD 之上，但紅柱已連續縮短，代表追價動能降溫；若後續轉為死亡交叉或跌破 ${keySupport.label} (${round2(keySupport.price)})，建議適時保護獲利。`;
  } else if (histState === 'green_shrinking') {
    summaryTone = 'watch';
    summaryHeadline = `🟢 綠柱逐漸縮短（連 ${histStreak} 日）— 空方力道減弱，觀察轉折`;
    summaryAdvice = `空方賣壓正在收斂，但尚未形成黃金交叉；切勿急著摸底，等待 MACD 金叉搭配量能回溫與站回月線 (${round2(cur.ma20)}) 確認。`;
  } else {
    summaryTone = 'bear';
    summaryHeadline = `🟢 綠柱持續放大（連 ${histStreak} 日）— 空方動能增強`;
    summaryAdvice = `空方力道正在擴大（${trendStatus}），建議保持觀望並留意下方支撐 ${keySupport.label} (${round2(keySupport.price)}) 是否失守。`;
  }

  return {
    date: cur.date,
    params: { fast, slow, signal },
    dif: round2(cur.dif),
    macd: round2(cur.macd),
    osc: round2(cur.osc),
    prevOsc: round2(prev.osc),
    crossTone,
    crossBadge,
    crossDesc,
    lastGoldenCross,
    lastDeathCross,
    histState,
    histStreak,
    histLabel: histMeta.label,
    histShortLabel: histMeta.shortLabel,
    histTone: histMeta.tone,
    histDesc: histMeta.desc,
    recentOsc,
    zeroState,
    zeroLabel,
    zeroTone,
    zeroDesc,
    trendCheck: { tone: trendTone, status: trendStatus, detail: trendDetail, ma20: round2(cur.ma20), ma60: round2(cur.ma60), ma20Rising },
    volumeCheck: { tone: volTone, status: volStatus, detail: volDetail, volLots, volMa5Lots, volMa20Lots, volRatio20: round2(volRatio20), volRatio5: round2(volRatio5) },
    srCheck: {
      tone: srTone,
      status: srStatus,
      detail: srDetail,
      low20: round2(low20),
      high20: round2(high20),
      low60: round2(low60),
      high60: round2(high60),
      keySupportLabel: keySupport.label,
      keySupportPrice: round2(keySupport.price),
      keyResistanceLabel: keyResistance.label,
      keyResistancePrice: round2(keyResistance.price),
      brokeImportantSupport
    },
    mantras,
    summary: {
      tone: summaryTone,
      headline: summaryHeadline,
      advice: summaryAdvice
    },
    series
  };
}

/**
 * 為個股健檢頁建立雙層同步 SVG（上：股價 + 20MA/60MA + 支撐壓力；下：MACD 紅綠柱 + DIF/MACD + 金死叉標記）
 */
export function buildMacdPanelSvg(analysis, rangeDays = 120) {
  if (!analysis || !analysis.series || analysis.series.length < 10) return null;
  const all = analysis.series;
  const len = rangeDays > 0 ? Math.min(rangeDays, all.length) : all.length;
  const view = all.slice(all.length - len);
  if (view.length < 2) return null;

  const W = 920;
  const L = 58;
  const R = 16;
  const plotW = W - L - R;
  const step = plotW / view.length;
  const barW = Math.max(1.5, Math.min(7, step * 0.68));
  const xAt = (i) => L + step * (i + 0.5);

  // 上面板：股價走勢 + 20MA / 60MA + 支撐壓力
  const pTop = 14;
  const pBot = 152;
  let pMin = Math.min(...view.map((r) => r.low));
  let pMax = Math.max(...view.map((r) => r.high));
  if (!Number.isFinite(pMin) || !Number.isFinite(pMax) || pMax <= pMin) {
    pMax = (pMin || 0) + 1;
  }
  const pPad = (pMax - pMin) * 0.08;
  pMin = Math.max(0, pMin - pPad);
  pMax += pPad;
  const yPrice = (v) => pTop + ((pMax - v) / (pMax - pMin)) * (pBot - pTop);

  const buildPath = (getter, yFn) => {
    let d = '';
    view.forEach((r, i) => {
      const v = getter(r);
      if (!isNum(v)) return;
      d += `${d ? 'L' : 'M'}${xAt(i).toFixed(1)},${yFn(v).toFixed(1)}`;
    });
    return d;
  };

  const closePath = buildPath((r) => r.close, yPrice);
  const ma20Path = buildPath((r) => r.ma20, yPrice);
  const ma60Path = buildPath((r) => r.ma60, yPrice);

  const pDec = pMax >= 100 ? 0 : (pMax >= 10 ? 1 : 2);
  const priceYTicks = [0, 0.5, 1].map((t) => {
    const v = pMin + (pMax - pMin) * t;
    return { y: Number(yPrice(v).toFixed(1)), label: v.toFixed(pDec) };
  });

  const supportPrice = analysis.srCheck?.low20;
  const resistPrice = analysis.srCheck?.high20;
  const supportY = isNum(supportPrice) && supportPrice >= pMin && supportPrice <= pMax
    ? Number(yPrice(supportPrice).toFixed(1))
    : null;
  const resistY = isNum(resistPrice) && resistPrice >= pMin && resistPrice <= pMax
    ? Number(yPrice(resistPrice).toFixed(1))
    : null;

  // 下面板：MACD (DIF、MACD、OSC 紅綠柱、零軸)
  const mTop = 178;
  const mBot = 316;
  let mAbsMax = 0;
  view.forEach((r) => {
    mAbsMax = Math.max(mAbsMax, Math.abs(r.dif), Math.abs(r.macd), Math.abs(r.osc));
  });
  if (!Number.isFinite(mAbsMax) || mAbsMax <= 0) mAbsMax = 1;
  mAbsMax *= 1.15;

  const yMacd = (v) => mTop + ((mAbsMax - v) / (2 * mAbsMax)) * (mBot - mTop);
  const zeroY = Number(yMacd(0).toFixed(1));
  const mDec = mAbsMax >= 10 ? 1 : 2;
  const macdYTicks = [mAbsMax * 0.85, 0, -mAbsMax * 0.85].map((v) => ({
    y: Number(yMacd(v).toFixed(1)),
    label: v === 0 ? '0' : v.toFixed(mDec)
  }));

  const difPath = buildPath((r) => r.dif, yMacd);
  const macdPath = buildPath((r) => r.macd, yMacd);

  const bars = view.map((r, i) => {
    const cx = xAt(i);
    const valY = yMacd(r.osc);
    const y = Math.min(zeroY, valY);
    const h = Math.max(1.2, Math.abs(valY - zeroY));
    const isRed = r.osc >= 0;
    const expanding = r.histState === 'red_expanding' || r.histState === 'green_expanding';
    const fill = isRed
      ? (expanding ? '#dc2626' : '#f87171')
      : (expanding ? '#059669' : '#6ee7b7');
    const stateZh = r.histState === 'red_expanding' ? '紅柱放大'
      : r.histState === 'red_shrinking' ? '紅柱縮短'
      : r.histState === 'green_expanding' ? '綠柱放大'
      : r.histState === 'green_shrinking' ? '綠柱縮短' : '零軸';
    return {
      i,
      x: Number((cx - barW / 2).toFixed(1)),
      y: Number(y.toFixed(1)),
      w: Number(barW.toFixed(1)),
      h: Number(h.toFixed(1)),
      fill,
      title: `${r.date} | 收 ${round2(r.close)} | DIF ${round2(r.dif)} | MACD ${round2(r.macd)} | OSC ${round2(r.osc)} (${stateZh})`
    };
  });

  const crosses = [];
  view.forEach((r, i) => {
    if (!r.cross) return;
    const cx = Number(xAt(i).toFixed(1));
    const cy = Number(yMacd(r.macd).toFixed(1));
    const py = Number(yPrice(r.close).toFixed(1));
    crosses.push({
      i,
      type: r.cross,
      zone: r.crossZone,
      cx,
      cy,
      py,
      title: `${r.date} ${r.cross === 'golden' ? '▲ 黃金交叉' : '▼ 死亡交叉'}（${zoneText(r.crossZone)}）| DIF ${round2(r.dif)} / MACD ${round2(r.macd)}`
    });
  });

  const xIdx = [...new Set([
    0,
    Math.floor(view.length * 0.25),
    Math.floor(view.length * 0.5),
    Math.floor(view.length * 0.75),
    view.length - 1
  ])];
  const xTicks = xIdx.map((idx) => ({
    x: Number(Math.min(W - R - 20, Math.max(L + 20, xAt(idx))).toFixed(1)),
    label: view[idx].date.slice(0, 7)
  }));

  return {
    W,
    L,
    R,
    pTop,
    pBot,
    mTop,
    mBot,
    zeroY,
    closePath,
    ma20Path,
    ma60Path,
    supportY,
    supportPrice,
    resistY,
    resistPrice,
    priceYTicks,
    difPath,
    macdPath,
    macdYTicks,
    bars,
    crosses,
    xTicks
  };
}

/**
 * 為 CsvTable.vue 的 K 線彈窗建立與 K 線 X 軸完全對齊的 MACD 副圖幾何資料
 */
export function buildAlignedMacdSubpanel(rawPoints, startIndex, L, W, R, mTop, mBot) {
  const series = computeMacdSeries(rawPoints);
  if (!series.length || startIndex >= series.length) return null;
  const view = series.slice(startIndex);
  if (!view.length) return null;

  const plotW = W - L - R;
  const step = plotW / view.length;
  const barW = Math.max(1, step * 0.65);
  const xAt = (i) => L + step * (i + 0.5);

  let mAbsMax = 0;
  view.forEach((r) => {
    mAbsMax = Math.max(mAbsMax, Math.abs(r.dif), Math.abs(r.macd), Math.abs(r.osc));
  });
  if (!Number.isFinite(mAbsMax) || mAbsMax <= 0) mAbsMax = 1;
  mAbsMax *= 1.15;

  const yMacd = (v) => mTop + ((mAbsMax - v) / (2 * mAbsMax)) * (mBot - mTop);
  const zeroY = Number(yMacd(0).toFixed(1));

  const buildPath = (getter) => {
    let d = '';
    view.forEach((r, i) => {
      const v = getter(r);
      if (!isNum(v)) return;
      d += `${d ? 'L' : 'M'}${xAt(i).toFixed(1)},${yMacd(v).toFixed(1)}`;
    });
    return d;
  };

  const bars = view.map((r, i) => {
    const cx = xAt(i);
    const valY = yMacd(r.osc);
    const y = Math.min(zeroY, valY);
    const h = Math.max(1, Math.abs(valY - zeroY));
    const isRed = r.osc >= 0;
    const expanding = r.histState === 'red_expanding' || r.histState === 'green_expanding';
    const fill = isRed
      ? (expanding ? '#dc2626' : '#f87171')
      : (expanding ? '#059669' : '#6ee7b7');
    return {
      i,
      x: Number((cx - barW / 2).toFixed(1)),
      y: Number(y.toFixed(1)),
      w: Number(barW.toFixed(1)),
      h: Number(h.toFixed(1)),
      fill,
      title: `${r.date} DIF ${round2(r.dif)} | MACD ${round2(r.macd)} | OSC ${round2(r.osc)}`
    };
  });

  const crosses = [];
  view.forEach((r, i) => {
    if (!r.cross) return;
    crosses.push({
      i,
      type: r.cross,
      cx: Number(xAt(i).toFixed(1)),
      cy: Number(yMacd(r.macd).toFixed(1)),
      title: `${r.date} ${r.cross === 'golden' ? '▲ 黃金交叉' : '▼ 死亡交叉'}（${zoneText(r.crossZone)}）`
    });
  });

  return {
    zeroY,
    difPath: buildPath((r) => r.dif),
    macdPath: buildPath((r) => r.macd),
    bars,
    crosses
  };
}
