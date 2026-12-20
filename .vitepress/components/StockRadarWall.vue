<template>
  <div class="radar-wall-root">
    <!-- 頂部控制與排序列 -->
    <div class="top-bar">
      <div class="top-title-group">
        <h2 class="top-title">🎯 多因子選股探測卡片牆 <span class="top-count">（{{ filteredStocks.length }} / {{ baseStocks.length }} 檔）</span></h2>
        <span class="top-sub" v-if="updatedAt">資料更新：{{ updatedAt }} · 綜合四關卡、三率三升、TDCC大戶、月營收、三線同出</span>
      </div>

      <div class="top-controls">
        <div class="btn-group">
          <button
            v-for="opt in sortOptions"
            :key="opt.key"
            type="button"
            class="ctrl-btn"
            :class="{ active: sortKey === opt.key }"
            @click="sortKey = opt.key"
          >
            {{ opt.label }}
          </button>
        </div>

        <div class="btn-group view-toggle">
          <button type="button" class="ctrl-btn" :class="{ active: viewMode === 'card' }" @click="viewMode = 'card'">▦ 卡片</button>
          <button type="button" class="ctrl-btn" :class="{ active: viewMode === 'table' }" @click="viewMode = 'table'">☰ 排行榜</button>
        </div>
      </div>
    </div>

    <!-- 訊號統計膠囊列 -->
    <div class="stats-strip">
      <span class="stat-pill tier-4">🔴 強烈訊號 (≥4)：<b>{{ tierCounts.strong }}</b> 檔</span>
      <span class="stat-pill tier-3">🟡 明確訊號 (≥3)：<b>{{ tierCounts.clear }}</b> 檔</span>
      <span class="stat-pill tier-2">🔵 部分訊號 (≥2)：<b>{{ tierCounts.partial }}</b> 檔</span>
      <span class="stat-pill stat-3up">🚀 三率三升：<b>{{ tierCounts.threeUp }}</b> 檔</span>
      <span class="stat-pill stat-triple">⚡ 三線同出/2-3：<b>{{ tierCounts.triple }}</b> 檔</span>
      <label class="stat-toggle">
        <input v-model="excludeCyclical" type="checkbox" />
        <span>🛡️ 排除慘業/循環 ({{ excludedCount }})</span>
      </label>
    </div>

    <!-- 深色篩選工具列（評分 + 產業標籤） -->
    <div class="filter-panel">
      <div class="filter-row">
        <span class="filter-label">🔍 評分：</span>
        <button
          v-for="f in scoreFilters"
          :key="f.val"
          type="button"
          class="f-pill"
          :class="{ active: minScore === f.val }"
          @click="minScore = f.val"
        >
          {{ f.label }}
        </button>

        <span class="filter-label ml-gap">快選：</span>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'all' }" @click="quickFilter = 'all'">全部</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'fourPass' }" @click="quickFilter = 'fourPass'">四關卡優良</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'threeUp' }" @click="quickFilter = 'threeUp'">🚀 三率三升</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'triple' }" @click="quickFilter = 'triple'">⚡ 三線同出</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'bigAdd' }" @click="quickFilter = 'bigAdd'">🐋 大戶增持</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'basePattern' }" @click="quickFilter = 'basePattern'">📦 築底試盤/起漲</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'fiveVal4' }" @click="quickFilter = 'fiveVal4'">💎 價值五條件(4+)</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'fiveVal5' }" @click="quickFilter = 'fiveVal5'">🏆 五條件全過(5/5)</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'pe10' }" @click="quickFilter = 'pe10'">🏷️ PE≤10</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'emilyGood' }" @click="quickFilter = 'emilyGood'">🏛️ 艾蜜莉優良</button>
        <button type="button" class="f-pill" :class="{ active: quickFilter === 'zuluStrong' }" @click="quickFilter = 'zuluStrong'">🦅 祖魯強勢成長</button>

        <input
          v-model.trim="searchQuery"
          type="text"
          class="f-search"
          placeholder="搜尋代號/名稱..."
        />
      </div>

      <div class="filter-row industry-row" v-if="industryTags.length">
        <span class="filter-label">產業：</span>
        <button
          type="button"
          class="ind-pill"
          :class="{ active: selectedIndustry === '' }"
          @click="selectedIndustry = ''"
        >
          全部產業
        </button>
        <button
          v-for="ind in industryTags"
          :key="ind.name"
          type="button"
          class="ind-pill"
          :class="{ active: selectedIndustry === ind.name }"
          @click="selectedIndustry = selectedIndustry === ind.name ? '' : ind.name"
        >
          {{ ind.name }} <span class="ind-cnt">{{ ind.count }}</span>
        </button>
      </div>
    </div>

    <!-- 圖例說明 -->
    <div class="legend-strip">
      <span><i class="lg-dot dot-strong"></i>4分+ 強烈</span>
      <span><i class="lg-dot dot-clear"></i>3分+ 明確</span>
      <span><i class="lg-dot dot-partial"></i>2分+ 部分</span>
      <span class="lg-hint">💡 評分構成：四關卡(1.2) + 三率三升(1.0) + 近2月大戶吸籌(1.0) + 月營收YoY(0.8) + 三線同出/均線(1.0)</span>
    </div>

    <!-- 載入狀態 -->
    <div v-if="loading" class="wall-loading">
      <div class="spinner"></div>
      <span>載入選股探測卡片牆與迷你 K 線中...</span>
    </div>
    <div v-else-if="loadError" class="wall-empty">載入失敗：{{ loadError }}</div>
    <div v-else-if="!filteredStocks.length" class="wall-empty">目前篩選條件下沒有符合的個股，請放寬評分或切換分類。</div>

    <!-- 卡片牆視圖 -->
    <div v-else-if="viewMode === 'card'" class="cards-grid">
      <article
        v-for="(item, idx) in filteredStocks"
        :key="item.code"
        class="stock-card"
        :class="tierClass(item.radarScore)"
      >
        <!-- 卡片標頭：名稱 / 代號 / 現價 / 漲跌 / 排名徽章 -->
        <div class="card-top">
          <div class="card-name-row">
            <span class="card-name">{{ item.name }}</span>
            <span class="card-rank" :class="rankClass(idx)">{{ idx + 1 }}</span>
          </div>
          <div class="card-price-row">
            <span class="card-code">{{ item.code }}</span>
            <span class="card-price">${{ fmtNum(item.price) }}</span>
            <span class="card-chg" :class="changeClass(item.changePct)">
              {{ item.changePct > 0 ? '▲' : (item.changePct < 0 ? '▼' : '') }}{{ fmtAbsPct(item.changePct) }}
            </span>
          </div>
        </div>

        <!-- 評分圓環 + 重點膠囊 -->
        <div class="card-score-row">
          <div class="score-ring" :class="tierClass(item.radarScore)">
            <span class="sr-num">{{ item.radarScore.toFixed(1) }}</span>
            <span class="sr-den">/5</span>
          </div>
          <div class="card-chips">
            <span v-if="item.scores?.fourLevelsStatus === '優良'" class="c-chip chip-good">四關卡優良</span>
            <span v-else class="c-chip chip-neutral">GVI {{ fmtNum(item.valuation?.gvi) }}</span>

            <span v-if="item.tripleSignal?.distMa20Pct !== null && item.tripleSignal?.distMa20Pct !== undefined" class="c-chip" :class="item.tripleSignal.distMa20Pct >= 0 ? 'chip-ma-up' : 'chip-ma-dn'">
              MA20 {{ fmtSignedPct(item.tripleSignal.distMa20Pct, 1) }}
            </span>

            <span v-if="item.deltaOver1000 !== null" class="c-chip" :class="item.deltaOver1000 > 0 ? 'chip-whale' : 'chip-neutral'">
              🐋千張 {{ fmtSignedPct(item.deltaOver1000, 1) }}
            </span>
          </div>
        </div>

        <div class="card-ind-line">
          <span>{{ item.shortIndustry }}</span>
          <span v-if="item.financials?.threeRates?.isThreeUp" class="mini-tag tag-3up">🚀三率三升</span>
          <span v-if="item.tripleSignal?.isSignalToday" class="mini-tag tag-triple">⚡三線</span>
          <span v-else-if="item.tripleSignal?.passedCoreCount === 2" class="mini-tag tag-near">2/3觀察</span>
          <span v-if="item.baseBreakout?.status === 'breakout'" class="mini-tag tag-bb-go">🚀起漲</span>
          <span v-else-if="item.baseBreakout?.status === 'trial_vol'" class="mini-tag tag-bb-trial">試盤{{ item.baseBreakout.trialVolCount }}次</span>
          <span v-if="item.fiveValue?.passedCount === 5" class="mini-tag tag-fv5">💎5/5</span>
          <span v-else-if="item.fiveValue?.passedCount === 4" class="mini-tag tag-fv4">價值4/5</span>
          <span v-if="item.emilyCheck?.grade === '優良'" class="mini-tag tag-emily">體質{{ item.emilyCheck.passed }}/{{ item.emilyCheck.checked }}</span>
          <span v-if="item.zuluCheck?.grade === '強勢成長'" class="mini-tag tag-zulu">祖魯{{ item.zuluCheck.passed }}/{{ item.zuluCheck.checked }}</span>
        </div>

        <!-- 迷你 K 線 + 成交量 SVG -->
        <div class="mini-chart-box">
          <svg v-if="miniCharts[item.code]" class="mini-svg" viewBox="0 0 220 76" preserveAspectRatio="none">
            <line x1="2" x2="218" y1="54" y2="54" class="mc-sep" />
            <g v-for="c in miniCharts[item.code]" :key="c.i">
              <line :x1="c.x" :x2="c.x" :y1="c.wt" :y2="c.wb" :stroke="c.up ? '#dc2626' : '#059669'" stroke-width="1" />
              <rect :x="c.rx" :y="c.ry" :width="c.w" :height="c.h" :fill="c.up ? '#dc2626' : '#059669'" />
              <rect :x="c.rx" :y="c.vy" :width="c.w" :height="c.vh" :fill="c.up ? '#ef4444' : '#10b981'" opacity="0.65" />
            </g>
          </svg>
          <div v-else class="mc-empty">載入走勢中…</div>
        </div>

        <!-- 綜合狀態橫幅 -->
        <div class="card-signal-banner" :class="tierClass(item.radarScore)">
          <span>{{ tierLabel(item.radarScore) }}</span>
          <span class="csb-sub">{{ item.scores?.decision || '-' }}</span>
        </div>

        <!-- 底部籌碼/營運 3 格摘要 -->
        <div class="card-kpi-3">
          <div class="ck-box">
            <span class="ck-lbl">千張大戶</span>
            <b class="ck-val">{{ fmtPct1(item.chips?.over1000Pct) }}</b>
          </div>
          <div class="ck-box">
            <span class="ck-lbl">月營收YoY</span>
            <b class="ck-val" :class="changeClass(item.monthlyRevenue?.yoyPct)">{{ fmtSignedPct(item.monthlyRevenue?.yoyPct, 1) }}</b>
          </div>
          <div class="ck-box">
            <span class="ck-lbl">GVI指標</span>
            <b class="ck-val">{{ fmtNum(item.valuation?.gvi) }}</b>
          </div>
        </div>

        <!-- 近 5 週 TDCC 集保迷你表 -->
        <div class="card-tdcc-table" v-if="item.recentWeeks.length">
          <div class="ct-head">
            <span>集保日期</span>
            <span>&lt;100張</span>
            <span>&gt;1000張</span>
            <span>人數</span>
          </div>
          <div v-for="w in item.recentWeeks" :key="item.code + w.date" class="ct-row">
            <span class="ct-dt">{{ w.dateShort }}</span>
            <span>{{ w.under100.toFixed(1) }}%</span>
            <span class="ct-big">{{ w.over1000.toFixed(1) }}%</span>
            <span>{{ w.holders1000 }}</span>
          </div>
        </div>

        <!-- 進入完整分析按鈕 -->
        <a class="card-enter-btn" :href="detailHref(item.code)">
          🔍 進入 {{ item.name }} 完整健檢 →
        </a>
      </article>
    </div>

    <!-- 排行榜表格視圖 -->
    <div v-else class="rank-table-wrap">
      <table class="rank-table">
        <thead>
          <tr>
            <th>#</th>
            <th>代號</th>
            <th>名稱</th>
            <th>現價</th>
            <th>漲跌</th>
            <th>探測分</th>
            <th>訊號等級</th>
            <th>GVI</th>
            <th>四關卡</th>
            <th>三率趨勢</th>
            <th>三線同出</th>
            <th>千張大戶</th>
            <th>近2月千張Δ</th>
            <th>月營收YoY</th>
            <th>產業</th>
            <th>操作</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="(item, idx) in filteredStocks" :key="'rt-' + item.code">
            <td class="num-c">{{ idx + 1 }}</td>
            <td class="code-c">{{ item.code }}</td>
            <td class="name-c">{{ item.name }}</td>
            <td class="num-c">{{ fmtNum(item.price) }}</td>
            <td class="num-c" :class="changeClass(item.changePct)">{{ fmtSignedPct(item.changePct, 2) }}</td>
            <td class="num-c"><b>{{ item.radarScore.toFixed(1) }}</b> / 5</td>
            <td><span class="tbl-badge" :class="tierClass(item.radarScore)">{{ tierLabel(item.radarScore) }}</span></td>
            <td class="num-c">{{ fmtNum(item.valuation?.gvi) }}</td>
            <td>{{ item.scores?.fourLevelsStatus || '-' }}</td>
            <td>{{ item.financials?.threeRates?.isThreeUp ? '🚀三率三升' : (item.financials?.threeRates?.statusLabel || '-') }}</td>
            <td>{{ item.tripleSignal?.isSignalToday ? '🔥成立' : (item.tripleSignal?.passedCoreCount === 2 ? '2/3' : '-') }}</td>
            <td class="num-c">{{ fmtPct1(item.chips?.over1000Pct) }}</td>
            <td class="num-c" :class="changeClass(item.deltaOver1000)">{{ fmtSignedPct(item.deltaOver1000, 2) }}</td>
            <td class="num-c" :class="changeClass(item.monthlyRevenue?.yoyPct)">{{ fmtSignedPct(item.monthlyRevenue?.yoyPct, 1) }}</td>
            <td class="ind-c">{{ item.shortIndustry }}</td>
            <td><a class="tbl-link" :href="detailHref(item.code)">健檢 →</a></td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script>
import Papa from 'papaparse';

function computeRadarScore(s) {
  let score = 0;
  const sc = s.scores || {};
  const tr = s.financials?.threeRates || {};
  const h = s.chips?.history5w || {};
  const mr = s.monthlyRevenue || {};
  const ts = s.tripleSignal || {};
  const de = s.dynamicExit || {};

  // 1. 四關卡基本面 (max 1.2)
  if (sc.fourLevelsStatus === '優良') {
    score += 1.2;
  } else {
    if (sc.l1Profit === 'Pass') score += 0.4;
    if (sc.l2Safety === 'Pass') score += 0.4;
    if (sc.l3Growth === 'Pass') score += 0.4;
  }

  // 2. 三率三升 (max 1.0)
  if (tr.isThreeUpQoQ && tr.isThreeUpYoY) score += 1.0;
  else if (tr.isThreeUp) score += 0.8;
  else if (String(tr.statusLabel || '').includes('二升')) score += 0.35;

  // 3. 近 2 個月 TDCC 千張大戶吸籌 (max 1.0)
  let delta1000 = h.deltaOver1000;
  if (delta1000 === undefined || delta1000 === null) {
    if (Array.isArray(h.over1000) && h.over1000.length >= 2) {
      delta1000 = Number(h.over1000[h.over1000.length - 1]) - Number(h.over1000[0]);
    }
  }
  if (delta1000 !== null && delta1000 !== undefined && !isNaN(Number(delta1000))) {
    const d = Number(delta1000);
    if (d >= 1.0) score += 1.0;
    else if (d >= 0.3) score += 0.7;
    else if (d > 0) score += 0.35;
  }

  // 4. 月營收動能 (max 0.8)
  const yoy = mr.yoyPct;
  if (mr.isRecordHigh12m || (yoy !== null && yoy !== undefined && Number(yoy) >= 20)) score += 0.8;
  else if (yoy !== null && yoy !== undefined && Number(yoy) > 0) score += 0.5;

  // 5. 技術與估值位置 (max 1.0)
  if (ts.isSignalToday) score += 1.0;
  else if ((ts.passedCoreCount || 0) >= 2) score += 0.65;
  else if (de.zone === 'undervalued') score += 0.6;
  else if (ts.distMa20Pct !== null && ts.distMa20Pct !== undefined && Number(ts.distMa20Pct) >= 0) score += 0.35;

  return Math.min(5.0, Number(score.toFixed(1)));
}

function shortenIndustry(sector, industry) {
  const map = {
    'Semiconductors': '半導體',
    'Semiconductor Equipment & Materials': '半導體設備',
    'Electronic Components': '電子零組件',
    'Computer Hardware': '電腦硬體',
    'Banks - Regional': '銀行',
    'Insurance - Life': '壽險',
    'Financial Conglomerates': '金控',
    'Credit Services': '租賃/信貸',
    'Electrical Equipment & Parts': '電力設備',
    'Electronics & Computer Distribution': '電子通路',
    'Steel': '鋼鐵',
    'Packaged Foods': '食品',
    'Building Materials': '建材/水泥',
    'Telecom Services': '電信',
    'Communication Equipment': '網通',
    'Oil & Gas Refining & Marketing': '石化/能源',
    'Grocery Stores': '超商通路',
    'Engineering & Construction': '營建',
    'Waste Management': '環保',
    'Consumer Electronics': '消費電子',
  };
  if (industry && map[industry]) return map[industry];
  if (industry && industry !== '-') return industry.slice(0, 14);
  if (sector && sector !== '-') return sector;
  return '其他';
}

export default {
  name: 'StockRadarWall',
  data() {
    return {
      loading: true,
      loadError: '',
      updatedAt: '',
      stocks: [],
      miniCharts: {},
      viewMode: 'card',
      sortKey: 'score',
      sortOptions: [
        { key: 'score', label: '依分數' },
        { key: 'gvi', label: 'GVI優先' },
        { key: 'bigAdd', label: '千張增' },
        { key: 'bigPct', label: '籌碼集中' },
        { key: 'revYoy', label: '營收YoY' },
        { key: 'code', label: '依代號' },
      ],
      scoreFilters: [
        { val: 0, label: '全部' },
        { val: 1, label: '1+' },
        { val: 2, label: '2+' },
        { val: 3, label: '3+' },
        { val: 4, label: '4+' },
      ],
      minScore: 0,
      quickFilter: 'all',
      selectedIndustry: '',
      searchQuery: '',
      excludeCyclical: true,
    };
  },
  computed: {
    baseStocks() {
      if (!this.excludeCyclical) return this.stocks;
      return this.stocks.filter(s => !s.industryFilter?.isExcluded);
    },
    excludedCount() {
      return this.stocks.filter(s => s.industryFilter?.isExcluded).length;
    },
    tierCounts() {
      const list = this.baseStocks;
      return {
        strong: list.filter(s => s.radarScore >= 4).length,
        clear: list.filter(s => s.radarScore >= 3).length,
        partial: list.filter(s => s.radarScore >= 2).length,
        threeUp: list.filter(s => s.financials?.threeRates?.isThreeUp).length,
        triple: list.filter(s => s.tripleSignal?.isSignalToday || (s.tripleSignal?.passedCoreCount || 0) >= 2).length,
      };
    },
    industryTags() {
      const cnt = {};
      this.baseStocks.forEach(s => {
        const k = s.shortIndustry || '其他';
        cnt[k] = (cnt[k] || 0) + 1;
      });
      return Object.entries(cnt)
        .map(([name, count]) => ({ name, count }))
        .sort((a, b) => b.count - a.count)
        .slice(0, 18);
    },
    filteredStocks() {
      let list = this.baseStocks;
      if (this.minScore > 0) {
        list = list.filter(s => s.radarScore >= this.minScore);
      }
      if (this.quickFilter === 'fourPass') {
        list = list.filter(s => s.scores?.fourLevelsStatus === '優良');
      } else if (this.quickFilter === 'threeUp') {
        list = list.filter(s => s.financials?.threeRates?.isThreeUp);
      } else if (this.quickFilter === 'triple') {
        list = list.filter(s => s.tripleSignal?.isSignalToday || (s.tripleSignal?.passedCoreCount || 0) >= 2);
      } else if (this.quickFilter === 'bigAdd') {
        list = list.filter(s => (s.deltaOver1000 || 0) > 0);
      } else if (this.quickFilter === 'basePattern') {
        list = list.filter(s => ['breakout', 'trial_vol'].includes(s.baseBreakout?.status));
      } else if (this.quickFilter === 'fiveVal4') {
        list = list.filter(s => (s.fiveValue?.passedCount || 0) >= 4);
      } else if (this.quickFilter === 'fiveVal5') {
        list = list.filter(s => s.fiveValue?.passedCount === 5);
      } else if (this.quickFilter === 'pe10') {
        list = list.filter(s => s.fiveValue?.cond5Pe10 || (s.valuation?.pe > 0 && s.valuation?.pe <= 10));
      } else if (this.quickFilter === 'emilyGood') {
        list = list.filter(s => s.emilyCheck?.grade === '優良');
      } else if (this.quickFilter === 'zuluStrong') {
        list = list.filter(s => s.zuluCheck?.grade === '強勢成長');
      }
      if (this.selectedIndustry) {
        list = list.filter(s => s.shortIndustry === this.selectedIndustry);
      }
      if (this.searchQuery) {
        const q = this.searchQuery.toLowerCase();
        list = list.filter(s =>
          String(s.code).toLowerCase().includes(q) ||
          String(s.name).toLowerCase().includes(q)
        );
      }

      const sorted = [...list];
      if (this.sortKey === 'score') {
        sorted.sort((a, b) => (b.radarScore - a.radarScore) || ((b.valuation?.gvi || -1) - (a.valuation?.gvi || -1)));
      } else if (this.sortKey === 'gvi') {
        sorted.sort((a, b) => (b.valuation?.gvi ?? -999) - (a.valuation?.gvi ?? -999));
      } else if (this.sortKey === 'bigAdd') {
        sorted.sort((a, b) => (b.deltaOver1000 ?? -999) - (a.deltaOver1000 ?? -999));
      } else if (this.sortKey === 'bigPct') {
        sorted.sort((a, b) => (b.chips?.over1000Pct ?? -999) - (a.chips?.over1000Pct ?? -999));
      } else if (this.sortKey === 'revYoy') {
        sorted.sort((a, b) => (b.monthlyRevenue?.yoyPct ?? -999) - (a.monthlyRevenue?.yoyPct ?? -999));
      } else if (this.sortKey === 'code') {
        sorted.sort((a, b) => String(a.code).localeCompare(String(b.code)));
      }
      return sorted;
    },
  },
  async mounted() {
    await this.loadData();
    if (!this.loadError && this.stocks.length) {
      this.loadMiniChartsBatched(this.stocks.map(s => s.code));
    }
  },
  methods: {
    async loadData() {
      try {
        const url = `${import.meta.env.BASE_URL}Stock_GVI_Details.json`;
        const res = await fetch(url);
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const json = await res.json();
        this.updatedAt = json.updatedAt || '';
        this.stocks = (json.stocks || []).map(s => {
          const h = s.chips?.history5w || {};
          const dates = Array.isArray(h.dates) ? h.dates : [];
          let delta1000 = h.deltaOver1000 ?? null;
          if (delta1000 === null && Array.isArray(h.over1000) && h.over1000.length >= 2) {
            delta1000 = Number((Number(h.over1000[h.over1000.length - 1]) - Number(h.over1000[0])).toFixed(2));
          }
          const rows = dates.map((dt, i) => ({
            date: String(dt),
            dateShort: String(dt).length === 8 ? `${String(dt).slice(4, 6)}/${String(dt).slice(6, 8)}` : String(dt),
            under100: Number(h.under100?.[i] ?? 0),
            over1000: Number(h.over1000?.[i] ?? 0),
            holders1000: Number(h.holders1000?.[i] ?? 0),
          })).sort((a, b) => b.date.localeCompare(a.date)).slice(0, 5);

          return {
            ...s,
            radarScore: computeRadarScore(s),
            shortIndustry: shortenIndustry(s.sector, s.industry),
            deltaOver1000: delta1000,
            recentWeeks: rows,
          };
        });
      } catch (e) {
        this.loadError = e?.message || '資料載入錯誤';
      } finally {
        this.loading = false;
      }
    },
    async loadMiniChartsBatched(codes) {
      const batchSize = 10;
      for (let i = 0; i < codes.length; i += batchSize) {
        const batch = codes.slice(i, i + batchSize);
        await Promise.all(batch.map(c => this.loadSingleMiniChart(c)));
      }
    },
    async loadSingleMiniChart(code) {
      try {
        const url = `${import.meta.env.BASE_URL}chart_history/${code}.csv`;
        const res = await fetch(url);
        if (!res.ok) return;
        const text = await res.text();
        const rows = Papa.parse(text, { header: true, skipEmptyLines: true }).data || [];
        const tail = rows.slice(-14).map(r => ({
          open: parseFloat(r.open),
          high: parseFloat(r.high),
          low: parseFloat(r.low),
          close: parseFloat(r.close),
          volume: parseFloat(r.volume) || 0,
        })).filter(r => isFinite(r.close));
        if (tail.length < 3) return;

        let minP = Math.min(...tail.map(r => isFinite(r.low) ? r.low : r.close));
        let maxP = Math.max(...tail.map(r => isFinite(r.high) ? r.high : r.close));
        if (maxP <= minP) maxP = minP + 1;
        const maxV = Math.max(1, ...tail.map(r => r.volume));

        const W = 216, L = 2, pTop = 4, pBot = 50, vTop = 57, vBot = 74;
        const step = W / tail.length;
        const bw = Math.max(4, step * 0.6);
        const yP = (v) => pTop + ((maxP - v) / (maxP - minP)) * (pBot - pTop);

        const candles = tail.map((r, idx) => {
          const o = isFinite(r.open) ? r.open : r.close;
          const up = r.close >= o;
          const x = L + step * (idx + 0.5);
          const yt = yP(Math.max(o, r.close));
          const yb = yP(Math.min(o, r.close));
          const vh = ((r.volume / maxV) * (vBot - vTop));
          return {
            i: idx,
            x: Number(x.toFixed(1)),
            rx: Number((x - bw / 2).toFixed(1)),
            w: Number(bw.toFixed(1)),
            ry: Number(yt.toFixed(1)),
            h: Number(Math.max(1.5, yb - yt).toFixed(1)),
            wt: Number(yP(isFinite(r.high) ? r.high : r.close).toFixed(1)),
            wb: Number(yP(isFinite(r.low) ? r.low : r.close).toFixed(1)),
            vy: Number((vBot - vh).toFixed(1)),
            vh: Number(Math.max(1, vh).toFixed(1)),
            up,
          };
        });
        this.miniCharts = { ...this.miniCharts, [code]: candles };
      } catch (e) {
        // 靜默略過單檔錯誤
      }
    },
    detailHref(code) {
      return `${import.meta.env.BASE_URL}Stock_GVI_Detail?code=${code}`;
    },
    tierClass(score) {
      if (score >= 4) return 't-strong';
      if (score >= 3) return 't-clear';
      if (score >= 2) return 't-partial';
      return 't-low';
    },
    tierLabel(score) {
      if (score >= 4) return '🔴 強烈多因子訊號';
      if (score >= 3) return '🟡 明確訊號';
      if (score >= 2) return '🔵 部分訊號';
      return '⚪ 觀察';
    },
    rankClass(idx) {
      if (idx === 0) return 'rk-1';
      if (idx === 1) return 'rk-2';
      if (idx === 2) return 'rk-3';
      return 'rk-n';
    },
    changeClass(v) {
      const n = Number(v);
      if (isNaN(n) || n === 0) return '';
      return n > 0 ? 'up-txt' : 'dn-txt';
    },
    fmtNum(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      return Number(v).toLocaleString('en-US', { maximumFractionDigits: 2 });
    },
    fmtPct1(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      return `${Number(v).toFixed(1)}%`;
    },
    fmtAbsPct(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      return `${Math.abs(Number(v)).toFixed(1)}%`;
    },
    fmtSignedPct(v, d = 1) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      const n = Number(v);
      return `${n > 0 ? '+' : ''}${n.toFixed(d)}%`;
    },
  },
};
</script>

<style scoped>
.radar-wall-root {
  display: flex;
  flex-direction: column;
  gap: 12px;
  font-family: var(--vp-font-family-base, sans-serif);
}

/* Top bar */
.top-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  padding: 12px 16px;
  border-radius: 12px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.top-title {
  margin: 0 !important;
  border: none !important;
  padding: 0 !important;
  font-size: 20px !important;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.top-count {
  font-size: 14px;
  font-weight: 600;
  color: var(--vp-c-text-2, #64748b);
}

.top-sub {
  font-size: 12px;
  color: var(--vp-c-text-3, #64748b);
}

.top-controls {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.btn-group {
  display: inline-flex;
  gap: 4px;
  background: var(--vp-c-bg, #fff);
  padding: 3px;
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
}

.ctrl-btn {
  padding: 5px 10px;
  border: none;
  border-radius: 7px;
  background: transparent;
  color: var(--vp-c-text-2, #475569);
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
  transition: all 0.15s;
}

.ctrl-btn:hover {
  background: var(--vp-c-bg-soft, #f1f5f9);
}

.ctrl-btn.active {
  background: #0f766e;
  color: #ffffff;
}

/* Stats strip */
.stats-strip {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}

.stat-pill {
  font-size: 12px;
  font-weight: 600;
  padding: 5px 12px;
  border-radius: 999px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  background: var(--vp-c-bg, #fff);
  color: var(--vp-c-text-1, #0f172a);
}

.stat-pill.tier-4 { background: rgba(239, 68, 68, 0.1); border-color: rgba(239, 68, 68, 0.35); color: #b91c1c; }
.stat-pill.tier-3 { background: rgba(245, 158, 11, 0.12); border-color: rgba(245, 158, 11, 0.4); color: #b45309; }
.stat-pill.tier-2 { background: rgba(59, 130, 246, 0.1); border-color: rgba(59, 130, 246, 0.35); color: #1d4ed8; }
.stat-pill.stat-3up { background: rgba(249, 115, 22, 0.1); border-color: rgba(249, 115, 22, 0.35); color: #c2410c; }
.stat-pill.stat-triple { background: rgba(16, 185, 129, 0.1); border-color: rgba(16, 185, 129, 0.35); color: #047857; }

.stat-toggle {
  margin-left: auto;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12px;
  font-weight: 600;
  padding: 5px 11px;
  border-radius: 999px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg-soft, #f8fafc);
  cursor: pointer;
}

/* Dark Filter Panel (matching screenshot style) */
.filter-panel {
  background: #1e293b;
  color: #e2e8f0;
  border-radius: 12px;
  padding: 12px 14px;
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.filter-row {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}

.filter-label {
  font-size: 12px;
  font-weight: 700;
  color: #94a3b8;
  margin-right: 2px;
}

.ml-gap {
  margin-left: 10px;
}

.f-pill {
  padding: 3px 10px;
  border-radius: 999px;
  border: 1px solid #475569;
  background: #334155;
  color: #e2e8f0;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
}

.f-pill.active {
  background: #4f46e5;
  border-color: #6366f1;
  color: #ffffff;
}

.f-search {
  margin-left: auto;
  padding: 4px 10px;
  border-radius: 8px;
  border: 1px solid #475569;
  background: #0f172a;
  color: #f8fafc;
  font-size: 12px;
  width: 170px;
}

.ind-pill {
  padding: 3px 9px;
  border-radius: 6px;
  border: 1px solid #0f766e;
  background: rgba(15, 118, 110, 0.25);
  color: #99f6e4;
  font-size: 11px;
  font-weight: 600;
  cursor: pointer;
}

.ind-pill.active {
  background: #14b8a6;
  color: #042f2e;
}

.ind-cnt {
  opacity: 0.75;
  font-size: 10px;
}

/* Legend */
.legend-strip {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  font-size: 12px;
  color: var(--vp-c-text-2, #64748b);
}

.lg-dot {
  display: inline-block;
  width: 9px;
  height: 9px;
  border-radius: 50%;
  margin-right: 4px;
}

.dot-strong { background: #ef4444; }
.dot-clear { background: #f59e0b; }
.dot-partial { background: #3b82f6; }

.lg-hint {
  margin-left: auto;
  font-size: 11px;
  opacity: 0.85;
}

/* Cards Grid (5 columns on wide screens) */
.cards-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(248px, 1fr));
  gap: 12px;
}

.stock-card {
  background: var(--vp-c-bg, #ffffff);
  border: 2px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 14px;
  padding: 12px;
  display: flex;
  flex-direction: column;
  gap: 8px;
  transition: transform 0.15s, box-shadow 0.15s;
}

.stock-card:hover {
  transform: translateY(-2px);
  box-shadow: 0 8px 20px rgba(0, 0, 0, 0.08);
}

.stock-card.t-strong { border-color: #f43f5e; background: linear-gradient(180deg, rgba(244, 63, 94, 0.05) 0%, var(--vp-c-bg, #fff) 35%); }
.stock-card.t-clear  { border-color: #eab308; background: linear-gradient(180deg, rgba(234, 179, 8, 0.06) 0%, var(--vp-c-bg, #fff) 35%); }
.stock-card.t-partial { border-color: #60a5fa; background: linear-gradient(180deg, rgba(59, 130, 246, 0.05) 0%, var(--vp-c-bg, #fff) 35%); }

.card-top {
  display: flex;
  flex-direction: column;
  gap: 3px;
}

.card-name-row {
  display: flex;
  justify-content: space-between;
  align-items: center;
}

.card-name {
  font-size: 16px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.card-rank {
  width: 24px;
  height: 24px;
  border-radius: 50%;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  font-size: 11px;
  font-weight: 800;
  color: #fff;
}

.rk-1 { background: #f59e0b; }
.rk-2 { background: #64748b; }
.rk-3 { background: #b45309; }
.rk-n { background: #475569; }

.card-price-row {
  display: flex;
  align-items: baseline;
  gap: 6px;
}

.card-code {
  font-size: 12px;
  color: var(--vp-c-text-3, #64748b);
  font-weight: 600;
}

.card-price {
  font-size: 16px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
  margin-left: auto;
}

.card-chg {
  font-size: 12px;
  font-weight: 700;
}

.card-score-row {
  display: flex;
  align-items: center;
  gap: 8px;
}

.score-ring {
  width: 44px;
  height: 44px;
  border-radius: 50%;
  border: 3px solid #94a3b8;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  line-height: 1;
  flex-shrink: 0;
}

.score-ring.t-strong { border-color: #ef4444; color: #dc2626; }
.score-ring.t-clear  { border-color: #eab308; color: #b45309; }
.score-ring.t-partial { border-color: #3b82f6; color: #2563eb; }

.sr-num { font-size: 14px; font-weight: 800; }
.sr-den { font-size: 9px; opacity: 0.7; }

.card-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
}

.c-chip {
  font-size: 10px;
  font-weight: 700;
  padding: 2px 6px;
  border-radius: 6px;
  white-space: nowrap;
}

.chip-good { background: rgba(16, 185, 129, 0.14); color: #047857; }
.chip-ma-up { background: rgba(239, 68, 68, 0.12); color: #b91c1c; }
.chip-ma-dn { background: rgba(16, 185, 129, 0.12); color: #047857; }
.chip-whale { background: rgba(59, 130, 246, 0.14); color: #1d4ed8; }
.chip-neutral { background: var(--vp-c-bg-soft, #f1f5f9); color: var(--vp-c-text-2, #475569); }

.card-ind-line {
  display: flex;
  align-items: center;
  gap: 5px;
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.mini-tag {
  font-size: 10px;
  font-weight: 700;
  padding: 1px 5px;
  border-radius: 4px;
}

.tag-3up { background: rgba(249, 115, 22, 0.15); color: #c2410c; }
.tag-triple { background: rgba(16, 185, 129, 0.18); color: #047857; }
.tag-near { background: rgba(234, 179, 8, 0.18); color: #a16207; }
.tag-bb-go { background: rgba(239, 68, 68, 0.18); color: #b91c1c; }
.tag-bb-trial { background: rgba(37, 99, 235, 0.14); color: #1d4ed8; }
.tag-fv5 { background: rgba(139, 92, 246, 0.18); color: #6d28d9; }
.tag-fv4 { background: rgba(139, 92, 246, 0.11); color: #7c3aed; }
.tag-emily { background: rgba(14, 165, 233, 0.14); color: #0369a1; }
.tag-zulu { background: rgba(217, 119, 6, 0.15); color: #b45309; }

/* Mini K-line SVG */
.mini-chart-box {
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 8px;
  padding: 4px;
  height: 82px;
  display: flex;
  align-items: center;
  justify-content: center;
}

.mini-svg {
  width: 100%;
  height: 100%;
  display: block;
}

.mc-sep { stroke: var(--vp-c-divider, #cbd5e1); stroke-width: 1; }
.mc-empty { font-size: 11px; color: var(--vp-c-text-3, #94a3b8); }

/* Signal banner */
.card-signal-banner {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 4px 8px;
  border-radius: 7px;
  font-size: 11px;
  font-weight: 700;
}

.card-signal-banner.t-strong { background: rgba(239, 68, 68, 0.12); color: #b91c1c; }
.card-signal-banner.t-clear  { background: rgba(245, 158, 11, 0.14); color: #b45309; }
.card-signal-banner.t-partial { background: rgba(59, 130, 246, 0.12); color: #1d4ed8; }
.card-signal-banner.t-low { background: var(--vp-c-bg-soft, #f1f5f9); color: var(--vp-c-text-2, #64748b); }

.csb-sub { font-size: 10px; opacity: 0.85; }

/* 3 KPI Boxes */
.card-kpi-3 {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 4px;
}

.ck-box {
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 6px;
  padding: 5px 4px;
  text-align: center;
  display: flex;
  flex-direction: column;
  gap: 1px;
}

.ck-lbl { font-size: 9px; color: var(--vp-c-text-3, #64748b); }
.ck-val { font-size: 11px; font-weight: 800; color: var(--vp-c-text-1, #0f172a); }

/* Mini TDCC table inside card */
.card-tdcc-table {
  font-size: 10px;
  border-top: 1px solid var(--vp-c-divider, #e2e8f0);
  padding-top: 6px;
}

.ct-head,
.ct-row {
  display: grid;
  grid-template-columns: 1.1fr 1fr 1fr 0.9fr;
  text-align: right;
  padding: 2px 2px;
}

.ct-head {
  font-weight: 700;
  color: var(--vp-c-text-3, #64748b);
  border-bottom: 1px solid var(--vp-c-divider, #f1f5f9);
}

.ct-head span:first-child,
.ct-row span:first-child {
  text-align: left;
}

.ct-dt { color: var(--vp-c-text-2, #475569); }
.ct-big { font-weight: 700; color: #dc2626; }

/* Button */
.card-enter-btn {
  margin-top: auto;
  display: block;
  text-align: center;
  padding: 7px 10px;
  border-radius: 8px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg-soft, #f8fafc);
  color: #1d4ed8 !important;
  font-size: 12px;
  font-weight: 700;
  text-decoration: none !important;
  transition: all 0.15s;
}

.card-enter-btn:hover {
  background: #2563eb;
  border-color: #2563eb;
  color: #ffffff !important;
}

/* Rank table */
.rank-table-wrap {
  overflow-x: auto;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 12px;
  background: var(--vp-c-bg, #fff);
}

.rank-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12px;
  margin: 0 !important;
  display: table !important;
}

.rank-table th,
.rank-table td {
  padding: 8px 10px;
  border-bottom: 1px solid var(--vp-c-divider, #f1f5f9);
  white-space: nowrap;
}

.rank-table th {
  background: var(--vp-c-bg-soft, #f8fafc);
  font-weight: 700;
  text-align: center;
}

.num-c { text-align: right; font-variant-numeric: tabular-nums; }
.code-c { font-weight: 700; color: #2563eb; }
.name-c { font-weight: 700; }
.ind-c { font-size: 11px; color: var(--vp-c-text-3, #64748b); }

.tbl-badge {
  font-size: 11px;
  font-weight: 700;
  padding: 2px 7px;
  border-radius: 999px;
}

.tbl-badge.t-strong { background: rgba(239, 68, 68, 0.14); color: #b91c1c; }
.tbl-badge.t-clear  { background: rgba(245, 158, 11, 0.15); color: #b45309; }
.tbl-badge.t-partial { background: rgba(59, 130, 246, 0.14); color: #1d4ed8; }
.tbl-badge.t-low { background: var(--vp-c-bg-soft, #f1f5f9); color: #64748b; }

.tbl-link {
  color: #2563eb !important;
  font-weight: 700;
  text-decoration: none !important;
}

.wall-loading,
.wall-empty {
  padding: 48px;
  text-align: center;
  background: var(--vp-c-bg-soft, #f8fafc);
  border-radius: 12px;
  color: var(--vp-c-text-2, #64748b);
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 10px;
}

.spinner {
  width: 22px;
  height: 22px;
  border: 3px solid rgba(59, 130, 246, 0.2);
  border-top-color: #3b82f6;
  border-radius: 50%;
  animation: spin 0.8s linear infinite;
}

@keyframes spin {
  to { transform: rotate(360deg); }
}

.up-txt { color: #dc2626 !important; }
.dn-txt { color: #059669 !important; }
</style>
