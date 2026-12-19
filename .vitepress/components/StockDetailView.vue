<template>
  <div class="stock-detail-root">
    <!-- 搜尋與個股切換列 -->
    <div v-if="!hideSelector" class="selector-bar">
      <div class="search-box">
        <span class="search-icon">🔍</span>
        <input
          v-model.trim="searchQuery"
          type="text"
          class="search-input"
          placeholder="輸入股票代號或名稱搜尋（例如：2330、台積電、2382）..."
          @focus="dropdownOpen = true"
          @keydown.enter="selectFirstMatch"
        />
        <button v-if="searchQuery" class="clear-btn" @click="searchQuery = ''; dropdownOpen = false">✕</button>
        <div v-if="dropdownOpen && filteredStocks.length" class="search-dropdown">
          <div
            v-for="item in filteredStocks.slice(0, 12)"
            :key="item.code"
            class="dropdown-item"
            :class="{ active: currentStock && currentStock.code === item.code }"
            @mousedown.prevent="selectStock(item.code)"
          >
            <span class="dd-code">{{ item.code }}</span>
            <span class="dd-name">{{ item.name }}</span>
            <span class="dd-price">{{ fmtNum(item.price) }}</span>
            <span class="dd-score" :class="scoreBadgeClass(item.chips?.smartScore)">主力 {{ item.chips?.smartScore ?? '-' }}</span>
          </div>
        </div>
      </div>

      <div class="nav-controls" v-if="stocks.length">
        <button class="nav-btn" @click="stepStock(-1)" title="上一檔">◀ 上一檔</button>
        <span class="nav-counter">{{ currentIndex + 1 }} / {{ stocks.length }}</span>
        <button class="nav-btn" @click="stepStock(1)" title="下一檔">下一檔 ▶</button>
      </div>
    </div>

    <!-- 載入與空狀態 -->
    <div v-if="loading" class="detail-loading">
      <div class="spinner"></div>
      <span>載入個股詳細資料中...</span>
    </div>
    <div v-else-if="!currentStock" class="detail-empty">
      找不到對應的個股資料，請從清單選擇或輸入其他代號。
    </div>

    <!-- 個股詳細健檢內容 -->
    <div v-else class="detail-content">
      <!-- 1. 標頭總覽卡 -->
      <div class="hero-card">
        <div class="hero-left">
          <div class="title-row">
            <span class="stock-code">{{ currentStock.code }}</span>
            <h2 class="stock-name">{{ currentStock.name }}</h2>
            <span class="market-tag">{{ currentStock.market || '上市' }}</span>
            <span v-if="currentStock.sector && currentStock.sector !== '-'" class="sector-tag">
              {{ currentStock.sector }}<template v-if="currentStock.industry && currentStock.industry !== '-'"> · {{ currentStock.industry }}</template>
            </span>
          </div>
          <div class="company-meta">
            <span v-if="currentStock.companyName && currentStock.companyName !== currentStock.name">{{ currentStock.companyName }}</span>
            <span v-if="currentStock.capital">實收資本額：{{ fmtCapital(currentStock.capital) }}</span>
            <span v-if="currentStock.foundedDate">成立：{{ fmtDate(currentStock.foundedDate) }}</span>
            <span v-if="currentStock.listedDate">上市：{{ fmtDate(currentStock.listedDate) }}</span>
            <span v-if="currentStock.closeDate">資料日期：{{ currentStock.closeDate }}</span>
          </div>
          <div class="badge-row">
            <span class="badge decision-badge" :class="decisionClass(currentStock.scores?.decision)">
              {{ currentStock.scores?.decision || '觀望' }}
            </span>
            <span class="badge" :class="scoreBadgeClass(currentStock.chips?.smartScore)">
              主力評分 {{ currentStock.chips?.smartScore ?? '-' }}
            </span>
            <span class="badge neutral-badge">體質：{{ currentStock.financials?.qualityGrade || '-' }}</span>
            <span class="badge neutral-badge">三好一公道：{{ currentStock.scores?.threeGoodGrade || '-' }}</span>
            <span v-if="currentStock.ma?.price?.trend === 'up'" class="badge up-badge">👍 均線多頭</span>
            <span v-else-if="currentStock.ma?.price?.trend === 'down'" class="badge down-badge">👎 均線偏弱</span>
          </div>
        </div>

        <div class="hero-right">
          <div class="price-big">{{ fmtNum(currentStock.price) }}</div>
          <div class="change-pct" :class="changeClass(currentStock.changePct)">
            {{ fmtSignedPct(currentStock.changePct) }}
          </div>
          <div class="mini-val-row">
            <span>GVI <b>{{ fmtNum(currentStock.valuation?.gvi) }}</b></span>
            <span>殖利率 <b>{{ fmtPct(currentStock.valuation?.dividendYield) }}</b></span>
          </div>
        </div>
      </div>

      <!-- 2. 本益比 6 級距河流估價尺 -->
      <div class="info-card">
        <div class="card-header">
          <span class="card-title">📏 本益比 6 級距估價尺與核心估值</span>
          <span class="card-sub">參考級距 1 (便宜) ～ 級距 6 (昂貴)，快速判斷目前股價位階</span>
        </div>

        <div class="val-metrics-grid">
          <div class="metric-pill">
            <span class="m-label">本益比 (PE)</span>
            <span class="m-val">{{ fmtNum(currentStock.valuation?.pe) }}</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">近 5 年最低 PE</span>
            <span class="m-val">{{ fmtNum(currentStock.valuation?.peMin5y) }}</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">估算 EPS</span>
            <span class="m-val">{{ fmtNum(currentStock.valuation?.eps) }}</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">股價淨值比 (PB)</span>
            <span class="m-val">{{ fmtNum(currentStock.valuation?.pb) }}</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">現金殖利率</span>
            <span class="m-val">{{ fmtPct(currentStock.valuation?.dividendYield) }}</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">估值狀態</span>
            <span class="m-val" :class="valStatusClass(currentStock.scores?.valuationStatus)">
              {{ currentStock.scores?.valuationStatus || '-' }}
            </span>
          </div>
        </div>

        <div v-if="peBands.length === 6" class="pe-ruler-wrap">
          <div class="pe-ruler-bar">
            <div class="pe-seg seg-1">便宜</div>
            <div class="pe-seg seg-2">偏低</div>
            <div class="pe-seg seg-3">合理</div>
            <div class="pe-seg seg-4">偏高</div>
            <div class="pe-seg seg-5">昂貴</div>
            <div
              v-if="priceMarkerPct !== null"
              class="price-marker"
              :style="{ left: priceMarkerPct + '%' }"
              :title="`現價 ${currentStock.price}`"
            >
              <div class="marker-tag">現價 {{ fmtNum(currentStock.price) }}</div>
              <div class="marker-dot"></div>
            </div>
          </div>

          <div class="pe-bands-table-wrap">
            <table class="mini-table">
              <thead>
                <tr>
                  <th>級距</th>
                  <th v-for="b in peBands" :key="'h' + b.level">級距 {{ b.level }}</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td class="row-label">PE 倍數</td>
                  <td v-for="b in peBands" :key="'m' + b.level">{{ b.multiple }}x</td>
                </tr>
                <tr>
                  <td class="row-label">對應價格</td>
                  <td v-for="b in peBands" :key="'p' + b.level" class="num-bold">{{ b.price }}</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
        <div v-else class="no-data-hint">
          本益比區間：{{ currentStock.valuation?.peRangeStr || '暫無完整 EPS 級距資料' }}
        </div>
      </div>

      <!-- 3. 價量均線 + TDCC 籌碼 雙欄卡片 -->
      <div class="grid-2">
        <!-- 價量多週期均線與技術時機 -->
        <div class="info-card">
          <div class="card-header">
            <span class="card-title">📈 價量多週期均線與技術時機</span>
            <span class="card-sub">1MA / 5MA / 20MA / 60MA</span>
          </div>

          <table class="mini-table ma-table">
            <thead>
              <tr>
                <th>項目</th>
                <th>1MA (現值)</th>
                <th>5MA</th>
                <th>20MA (月)</th>
                <th>60MA (季)</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td class="row-label">收盤價</td>
                <td class="num-bold">{{ fmtNum(currentStock.ma?.price?.ma1) }}</td>
                <td>{{ fmtNum(currentStock.ma?.price?.ma5) }}</td>
                <td>{{ fmtNum(currentStock.ma?.price?.ma20) }}</td>
                <td>{{ fmtNum(currentStock.ma?.price?.ma60) }}</td>
              </tr>
              <tr>
                <td class="row-label">成交張數</td>
                <td class="num-bold">{{ fmtInt(currentStock.ma?.volumeLots?.ma1) }}</td>
                <td>{{ fmtInt(currentStock.ma?.volumeLots?.ma5) }}</td>
                <td>{{ fmtInt(currentStock.ma?.volumeLots?.ma20) }}</td>
                <td>{{ fmtInt(currentStock.ma?.volumeLots?.ma60) }}</td>
              </tr>
            </tbody>
          </table>

          <div class="kv-grid">
            <div class="kv-item"><span>技術時機點</span><b>{{ currentStock.technical?.timingSignal || '-' }}</b></div>
            <div class="kv-item"><span>量能訊號</span><b>{{ currentStock.technical?.volSignal || '-' }}</b></div>
            <div class="kv-item"><span>量能倍數</span><b>{{ fmtNum(currentStock.technical?.volRatio) }}x</b></div>
            <div class="kv-item"><span>20日乖離率</span><b>{{ fmtPct(currentStock.technical?.bias20) }}</b></div>
            <div class="kv-item"><span>均線糾結度</span><b>{{ fmtPct(currentStock.technical?.maBand) }}</b></div>
            <div class="kv-item"><span>KD (K / D)</span><b>{{ fmtNum(currentStock.technical?.kdK) }} / {{ fmtNum(currentStock.technical?.kdD) }}</b></div>
            <div class="kv-item"><span>換手率 / 流動性</span><b>{{ fmtPct(currentStock.technical?.turnover) }} · {{ currentStock.technical?.liquidity || '-' }}</b></div>
            <div class="kv-item full"><span>五大交易守則</span><b class="warn-text">{{ currentStock.technical?.fiveRules || '-' }}</b></div>
          </div>
        </div>

        <!-- TDCC 集保大戶籌碼 -->
        <div class="info-card">
          <div class="card-header">
            <span class="card-title">💎 TDCC 集保大戶籌碼結構</span>
            <span class="card-sub">{{ currentStock.chips?.concentrationTier || '-' }}</span>
          </div>

          <div class="chip-stack-wrap" v-if="hasChipRatio">
            <div class="chip-stack-bar">
              <div
                class="stack-seg seg-big"
                :style="{ width: (currentStock.chips.over1000Pct || 0) + '%' }"
                :title="`千張大戶 ${currentStock.chips.over1000Pct}%`"
              >
                <span v-if="(currentStock.chips.over1000Pct || 0) >= 14">{{ currentStock.chips.over1000Pct }}%</span>
              </div>
              <div
                class="stack-seg seg-mid"
                :style="{ width: (currentStock.chips.mid100_1000Pct || 0) + '%' }"
                :title="`100-1000張 ${currentStock.chips.mid100_1000Pct}%`"
              >
                <span v-if="(currentStock.chips.mid100_1000Pct || 0) >= 12">{{ currentStock.chips.mid100_1000Pct }}%</span>
              </div>
              <div
                class="stack-seg seg-retail"
                :style="{ width: (currentStock.chips.under100Pct || 0) + '%' }"
                :title="`100張以下散戶 ${currentStock.chips.under100Pct}%`"
              >
                <span v-if="(currentStock.chips.under100Pct || 0) >= 14">{{ currentStock.chips.under100Pct }}%</span>
              </div>
            </div>
            <div class="stack-legend">
              <span><i class="dot dot-big"></i>1000張以上 {{ fmtPct(currentStock.chips.over1000Pct) }}</span>
              <span><i class="dot dot-mid"></i>100-1000張 {{ fmtPct(currentStock.chips.mid100_1000Pct) }}</span>
              <span><i class="dot dot-retail"></i>100張以下散戶 {{ fmtPct(currentStock.chips.under100Pct) }}</span>
            </div>
          </div>

          <div class="kv-grid">
            <div class="kv-item"><span>主力時機建議</span><b>{{ currentStock.chips?.timingAdvice || '-' }}</b></div>
            <div class="kv-item"><span>400張以上大戶</span><b>{{ fmtPct(currentStock.chips?.over400Pct) }}</b></div>
            <div class="kv-item"><span>千張大戶人數</span><b>{{ fmtInt(currentStock.chips?.holders1000) }} 人</b></div>
            <div class="kv-item"><span>外資持股比例</span><b>{{ fmtPct(currentStock.chips?.foreignPct) }}</b></div>
            <div class="kv-item full"><span>主力籌碼特徵</span><b>{{ currentStock.chips?.features || '-' }}</b></div>
          </div>

          <!-- 若有近 5 週 TDCC 歷史紀錄則顯示趨勢表 -->
          <div v-if="currentStock.chips?.history5w?.dates?.length" class="tdcc-5w-wrap">
            <div class="sub-section-label">近 5 週集保大戶趨勢</div>
            <table class="mini-table">
              <thead>
                <tr>
                  <th>日期</th>
                  <th>&lt;100張%</th>
                  <th>100-1000張%</th>
                  <th>&gt;1000張%</th>
                  <th>千張人數</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(dt, idx) in currentStock.chips.history5w.dates" :key="dt">
                  <td>{{ dt }}</td>
                  <td>{{ currentStock.chips.history5w.under100[idx] }}%</td>
                  <td>{{ currentStock.chips.history5w.mid100_1000[idx] }}%</td>
                  <td class="num-bold">{{ currentStock.chips.history5w.over1000[idx] }}%</td>
                  <td>{{ currentStock.chips.history5w.holders1000[idx] }}</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <!-- 4. 財報體質與四道關卡 -->
      <div class="info-card">
        <div class="card-header">
          <span class="card-title">📊 獲利能力、現金流與財務健康體質</span>
          <span class="card-sub">財務健康評分：<b>{{ fmtNum(currentStock.scores?.financialHealthScore) }}</b> / 100 · CS 評等：<b>{{ currentStock.scores?.csGrade || '-' }}</b></span>
        </div>

        <div class="gates-row">
          <span class="gate-pill" :class="passClass(currentStock.scores?.l1Profit)">L1 獲利能力：{{ currentStock.scores?.l1Profit || '-' }}</span>
          <span class="gate-pill" :class="passClass(currentStock.scores?.l2Safety)">L2 財務安全：{{ currentStock.scores?.l2Safety || '-' }}</span>
          <span class="gate-pill" :class="passClass(currentStock.scores?.l3Growth)">L3 成長動能：{{ currentStock.scores?.l3Growth || '-' }}</span>
          <span class="gate-pill neutral-gate">四關卡總評：{{ currentStock.scores?.fourLevelsStatus || '-' }}</span>
        </div>

        <div class="fin-grid">
          <div class="fin-cell"><span>毛利率</span><b>{{ fmtPct(currentStock.financials?.grossMargin) }}</b></div>
          <div class="fin-cell"><span>營業利益率</span><b>{{ fmtPct(currentStock.financials?.opMargin) }}</b></div>
          <div class="fin-cell"><span>ROE</span><b>{{ fmtPct(currentStock.financials?.roe) }}</b></div>
          <div class="fin-cell"><span>稅前淨利率</span><b>{{ fmtPct(currentStock.financials?.pretaxMargin) }}</b></div>
          <div class="fin-cell"><span>稅後淨利率</span><b>{{ fmtPct(currentStock.financials?.netMargin) }}</b></div>
          <div class="fin-cell"><span>本業收益比例</span><b>{{ fmtPct(currentStock.financials?.coreRatio) }}</b></div>
          <div class="fin-cell"><span>總資產週轉率</span><b>{{ fmtNum(currentStock.financials?.assetTurnover) }}</b></div>
          <div class="fin-cell"><span>每股營業現金流</span><b>{{ fmtNum(currentStock.financials?.ocfPerShare) }}</b></div>
          <div class="fin-cell"><span>每股自由現金流</span><b>{{ fmtNum(currentStock.financials?.fcfPerShare) }}</b></div>
          <div class="fin-cell"><span>負債比率</span><b>{{ fmtPct(currentStock.financials?.debtRatio) }}</b></div>
          <div class="fin-cell"><span>流動比率</span><b>{{ fmtPct(currentStock.financials?.currentRatio) }}</b></div>
          <div class="fin-cell"><span>現金流量比</span><b>{{ fmtPct(currentStock.financials?.cashFlowRatio) }}</b></div>
        </div>
      </div>

      <!-- 5. 近 5 年股利政策 + 3 年策略回測 -->
      <div class="grid-2">
        <div class="info-card">
          <div class="card-header">
            <span class="card-title">💰 股利政策 (現金 / 股票)</span>
            <span class="card-sub">近 5 年配息紀錄</span>
          </div>

          <div v-if="currentStock.dividends && currentStock.dividends.length" class="div-list">
            <div v-for="d in currentStock.dividends" :key="d.year" class="div-row">
              <span class="div-year">{{ d.year }}</span>
              <div class="div-bar-track">
                <div class="div-bar-fill" :style="{ width: divBarWidth(d.cash) + '%' }"></div>
              </div>
              <span class="div-val">現金 <b>{{ fmtNum(d.cash) }}</b><template v-if="d.stock"> / 股票 {{ fmtNum(d.stock) }}</template></span>
            </div>
          </div>
          <div v-else class="no-data-hint">
            目前尚未取得近 5 年股利明細（執行 <code>Stock_GVI_Unified.py</code> 更新後將自動補齊）。
          </div>
        </div>

        <div class="info-card">
          <div class="card-header">
            <span class="card-title">🎯 3 年波段策略回測績效</span>
            <span class="card-sub">20MA 突破與風控策略驗證</span>
          </div>

          <div class="kv-grid">
            <div class="kv-item">
              <span>年化報酬率 (CAGR)</span>
              <b :class="changeClass(currentStock.backtest?.cagr)">{{ fmtSignedPct(currentStock.backtest?.cagr) }}</b>
            </div>
            <div class="kv-item">
              <span>累積報酬率</span>
              <b :class="changeClass(currentStock.backtest?.cumReturn)">{{ fmtSignedPct(currentStock.backtest?.cumReturn) }}</b>
            </div>
            <div class="kv-item"><span>勝率</span><b>{{ fmtPct(currentStock.backtest?.winRate) }}</b></div>
            <div class="kv-item"><span>盈虧比</span><b>{{ fmtNum(currentStock.backtest?.profitFactor) }}</b></div>
            <div class="kv-item"><span>最大回撤 (MDD)</span><b class="down-text">{{ fmtPct(currentStock.backtest?.mdd) }}</b></div>
            <div class="kv-item"><span>總交易次數</span><b>{{ currentStock.backtest?.trades ?? '-' }} 次</b></div>
            <div class="kv-item"><span>買進持有報酬</span><b>{{ fmtSignedPct(currentStock.backtest?.buyHoldReturn) }}</b></div>
            <div class="kv-item">
              <span>目前策略狀態</span>
              <b>{{ currentStock.backtest?.status || '-' }}<template v-if="currentStock.backtest?.entryDate && currentStock.backtest.entryDate !== '-'"> ({{ currentStock.backtest.entryDate }})</template></b>
            </div>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<script>
export default {
  name: 'StockDetailView',
  props: {
    initialCode: { type: String, default: '' },
    hideSelector: { type: Boolean, default: false },
    externalStocks: { type: Array, default: null }
  },
  emits: ['select-stock'],
  data() {
    return {
      loading: true,
      stocks: [],
      selectedCode: '',
      searchQuery: '',
      dropdownOpen: false
    };
  },
  computed: {
    filteredStocks() {
      const q = (this.searchQuery || '').toLowerCase();
      if (!q) return this.stocks;
      return this.stocks.filter(s =>
        String(s.code).toLowerCase().includes(q) ||
        String(s.name).toLowerCase().includes(q) ||
        String(s.companyName || '').toLowerCase().includes(q)
      );
    },
    currentIndex() {
      if (!this.stocks.length) return -1;
      const idx = this.stocks.findIndex(s => s.code === this.selectedCode);
      return idx >= 0 ? idx : 0;
    },
    currentStock() {
      if (!this.stocks.length) return null;
      return this.stocks[this.currentIndex] || this.stocks[0];
    },
    peBands() {
      return this.currentStock?.valuation?.peBands || [];
    },
    priceMarkerPct() {
      if (this.peBands.length < 2 || !this.currentStock?.price) return null;
      const minP = this.peBands[0].price;
      const maxP = this.peBands[this.peBands.length - 1].price;
      if (!maxP || maxP <= minP) return null;
      const pct = ((this.currentStock.price - minP) / (maxP - minP)) * 100;
      return Math.max(2, Math.min(98, pct));
    },
    hasChipRatio() {
      const c = this.currentStock?.chips;
      return c && (c.over1000Pct !== null || c.under100Pct !== null);
    },
    maxDivCash() {
      const list = this.currentStock?.dividends || [];
      return Math.max(1, ...list.map(d => Number(d.cash) || 0));
    }
  },
  watch: {
    initialCode(newVal) {
      if (newVal) {
        this.selectedCode = String(newVal).split('.')[0].trim();
      }
    },
    externalStocks(newList) {
      if (Array.isArray(newList) && newList.length) {
        this.stocks = newList;
        this.loading = false;
        this.ensureSelected();
      }
    }
  },
  async mounted() {
    if (Array.isArray(this.externalStocks) && this.externalStocks.length) {
      this.stocks = this.externalStocks;
      this.loading = false;
      this.ensureSelected();
      return;
    }
    await this.loadDetailsJson();
    if (typeof window !== 'undefined') {
      const params = new URLSearchParams(window.location.search);
      const qCode = params.get('code');
      if (qCode) this.selectedCode = qCode.split('.')[0].trim();
    }
    this.ensureSelected();
  },
  methods: {
    async loadDetailsJson() {
      try {
        const url = `${import.meta.env.BASE_URL}Stock_GVI_Details.json`;
        const res = await fetch(url);
        if (!res.ok) throw new Error('Failed to load Stock_GVI_Details.json');
        const json = await res.json();
        this.stocks = json.stocks || [];
      } catch (e) {
        console.error('StockDetailView load error:', e);
        this.stocks = [];
      } finally {
        this.loading = false;
      }
    },
    ensureSelected() {
      if (this.initialCode) {
        this.selectedCode = String(this.initialCode).split('.')[0].trim();
      } else if (!this.selectedCode && this.stocks.length) {
        this.selectedCode = this.stocks[0].code;
      }
    },
    selectStock(code) {
      this.selectedCode = String(code).split('.')[0].trim();
      this.dropdownOpen = false;
      this.searchQuery = '';
      this.$emit('select-stock', this.selectedCode);
    },
    selectFirstMatch() {
      if (this.filteredStocks.length) {
        this.selectStock(this.filteredStocks[0].code);
      }
    },
    stepStock(delta) {
      if (!this.stocks.length) return;
      const next = (this.currentIndex + delta + this.stocks.length) % this.stocks.length;
      this.selectStock(this.stocks[next].code);
    },
    fmtNum(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      return Number(v).toLocaleString('en-US', { maximumFractionDigits: 2 });
    },
    fmtInt(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      return Math.round(Number(v)).toLocaleString('en-US');
    },
    fmtPct(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      return `${Number(v).toFixed(2)}%`;
    },
    fmtSignedPct(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      const n = Number(v);
      return `${n > 0 ? '+' : ''}${n.toFixed(2)}%`;
    },
    fmtCapital(v) {
      const n = Number(v);
      if (!n || isNaN(n)) return '-';
      if (n >= 1e8) return `${(n / 1e8).toFixed(2)} 億`;
      return n.toLocaleString('en-US');
    },
    fmtDate(d) {
      const s = String(d || '').trim();
      if (s.length === 8 && /^\d{8}$/.test(s)) {
        return `${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6, 8)}`;
      }
      return s;
    },
    divBarWidth(cash) {
      const n = Number(cash) || 0;
      return Math.max(6, Math.min(100, (n / this.maxDivCash) * 100));
    },
    changeClass(v) {
      const n = Number(v);
      if (isNaN(n) || n === 0) return '';
      return n > 0 ? 'up-text' : 'down-text';
    },
    scoreBadgeClass(score) {
      const n = Number(score);
      if (n >= 75) return 'hot-badge';
      if (n >= 60) return 'good-badge';
      return 'neutral-badge';
    },
    decisionClass(dec) {
      const s = String(dec || '');
      if (s.includes('買進') || s.includes('拉回買')) return 'hot-badge';
      if (s.includes('賣出') || s.includes('警戒')) return 'down-badge';
      return 'good-badge';
    },
    valStatusClass(st) {
      if (st === '便宜') return 'up-text';
      if (st === '昂貴') return 'down-text';
      return '';
    },
    passClass(v) {
      if (v === 'Pass') return 'pass-gate';
      if (v === 'Fail') return 'fail-gate';
      return 'neutral-gate';
    }
  }
};
</script>

<style scoped>
.stock-detail-root {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.selector-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 12px;
  flex-wrap: wrap;
}

.search-box {
  position: relative;
  flex: 1;
  min-width: 260px;
  display: flex;
  align-items: center;
  background: var(--vp-c-bg, #fff);
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  border-radius: 10px;
  padding: 0 12px;
}

.search-icon {
  margin-right: 8px;
  font-size: 14px;
}

.search-input {
  width: 100%;
  border: none;
  outline: none;
  background: transparent;
  padding: 10px 4px;
  font-size: 14px;
  color: var(--vp-c-text-1, #0f172a);
}

.clear-btn {
  border: none;
  background: transparent;
  cursor: pointer;
  color: var(--vp-c-text-3, #94a3b8);
  padding: 4px;
}

.search-dropdown {
  position: absolute;
  top: calc(100% + 6px);
  left: 0;
  right: 0;
  z-index: 50;
  max-height: 320px;
  overflow-y: auto;
  background: var(--vp-c-bg, #fff);
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  border-radius: 10px;
  box-shadow: 0 10px 28px rgba(0, 0, 0, 0.14);
}

.dropdown-item {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 9px 14px;
  cursor: pointer;
  font-size: 13px;
  border-bottom: 1px solid var(--vp-c-divider, #f1f5f9);
}

.dropdown-item:hover,
.dropdown-item.active {
  background: var(--vp-c-bg-soft, #f1f5f9);
}

.dd-code {
  font-weight: 700;
  color: #2563eb;
  min-width: 48px;
}

.dd-name {
  flex: 1;
  font-weight: 600;
  color: var(--vp-c-text-1, #0f172a);
}

.dd-price {
  font-family: monospace;
  color: var(--vp-c-text-2, #475569);
}

.dd-score {
  font-size: 11px;
  padding: 2px 8px;
  border-radius: 10px;
}

.nav-controls {
  display: flex;
  align-items: center;
  gap: 8px;
}

.nav-btn {
  padding: 7px 12px;
  border-radius: 8px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg, #fff);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
}

.nav-btn:hover {
  border-color: #3b82f6;
  color: #3b82f6;
}

.nav-counter {
  font-size: 12px;
  color: var(--vp-c-text-3, #64748b);
  min-width: 56px;
  text-align: center;
}

.detail-loading,
.detail-empty {
  padding: 40px;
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

.detail-content {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

/* Hero Card */
.hero-card {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 16px;
  padding: 20px;
  border-radius: 14px;
  background: linear-gradient(135deg, var(--vp-c-bg-soft, #f8fafc), var(--vp-c-bg, #ffffff));
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-left: 5px solid #2563eb;
}

.title-row {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
}

.stock-code {
  font-size: 18px;
  font-weight: 800;
  color: #2563eb;
  background: rgba(37, 99, 235, 0.1);
  padding: 2px 10px;
  border-radius: 8px;
}

.stock-name {
  margin: 0 !important;
  border: none !important;
  padding: 0 !important;
  font-size: 24px !important;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.market-tag,
.sector-tag {
  font-size: 12px;
  padding: 2px 8px;
  border-radius: 6px;
  background: var(--vp-c-bg-mute, #e2e8f0);
  color: var(--vp-c-text-2, #475569);
}

.company-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  margin-top: 8px;
  font-size: 12px;
  color: var(--vp-c-text-2, #64748b);
}

.badge-row {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-top: 12px;
}

.badge {
  font-size: 12px;
  font-weight: 600;
  padding: 4px 10px;
  border-radius: 999px;
}

.hot-badge { background: rgba(239, 68, 68, 0.15); color: #dc2626; }
.good-badge { background: rgba(59, 130, 246, 0.15); color: #2563eb; }
.up-badge { background: rgba(239, 68, 68, 0.12); color: #dc2626; }
.down-badge { background: rgba(16, 185, 129, 0.14); color: #059669; }
.neutral-badge { background: var(--vp-c-bg-mute, #f1f5f9); color: var(--vp-c-text-2, #475569); }

.hero-right {
  text-align: right;
  min-width: 140px;
}

.price-big {
  font-size: 32px;
  font-weight: 800;
  line-height: 1.1;
  color: var(--vp-c-text-1, #0f172a);
}

.change-pct {
  font-size: 15px;
  font-weight: 700;
  margin-top: 4px;
}

.mini-val-row {
  display: flex;
  gap: 12px;
  justify-content: flex-end;
  margin-top: 8px;
  font-size: 12px;
  color: var(--vp-c-text-2, #64748b);
}

/* Info Cards */
.info-card {
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 12px;
  padding: 18px;
}

.card-header {
  display: flex;
  justify-content: space-between;
  align-items: baseline;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 14px;
  padding-bottom: 10px;
  border-bottom: 1px solid var(--vp-c-divider, #f1f5f9);
}

.card-title {
  font-size: 15px;
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
}

.card-sub {
  font-size: 12px;
  color: var(--vp-c-text-3, #64748b);
}

.grid-2 {
  display: grid;
  grid-template-columns: repeat(2, 1fr);
  gap: 16px;
}

@media (max-width: 900px) {
  .grid-2 {
    grid-template-columns: 1fr;
  }
}

/* Valuation Pills & PE Ruler */
.val-metrics-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(120px, 1fr));
  gap: 10px;
  margin-bottom: 18px;
}

.metric-pill {
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 10px;
  padding: 10px 12px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.m-label {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.m-val {
  font-size: 17px;
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
}

.pe-ruler-wrap {
  margin-top: 26px;
}

.pe-ruler-bar {
  position: relative;
  display: grid;
  grid-template-columns: repeat(5, 1fr);
  height: 28px;
  border-radius: 999px;
  overflow: visible;
  margin-bottom: 14px;
}

.pe-seg {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 11px;
  font-weight: 700;
  color: #fff;
}

.seg-1 { background: #10b981; border-radius: 999px 0 0 999px; }
.seg-2 { background: #3b82f6; }
.seg-3 { background: #eab308; }
.seg-4 { background: #f97316; }
.seg-5 { background: #ef4444; border-radius: 0 999px 999px 0; }

.price-marker {
  position: absolute;
  top: -28px;
  transform: translateX(-50%);
  display: flex;
  flex-direction: column;
  align-items: center;
  z-index: 5;
}

.marker-tag {
  background: #0f172a;
  color: #fff;
  font-size: 11px;
  font-weight: 700;
  padding: 2px 8px;
  border-radius: 6px;
  white-space: nowrap;
  box-shadow: 0 2px 6px rgba(0, 0, 0, 0.25);
}

.marker-dot {
  width: 12px;
  height: 12px;
  margin-top: 4px;
  border-radius: 50%;
  background: #fff;
  border: 3px solid #0f172a;
}

.pe-bands-table-wrap {
  overflow-x: auto;
}

/* Mini Table */
.mini-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 13px;
  margin: 0 !important;
  display: table !important;
}

.mini-table th,
.mini-table td {
  padding: 7px 8px;
  text-align: center;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.mini-table th {
  background: var(--vp-c-bg-soft, #f8fafc);
  font-weight: 600;
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
}

.row-label {
  font-weight: 600;
  text-align: left !important;
  color: var(--vp-c-text-2, #475569);
}

.num-bold {
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
}

.ma-table {
  margin-bottom: 14px !important;
}

/* KV Grid */
.kv-grid {
  display: grid;
  grid-template-columns: repeat(2, 1fr);
  gap: 8px;
}

.kv-item {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
  padding: 8px 10px;
  border-radius: 8px;
  background: var(--vp-c-bg-soft, #f8fafc);
  font-size: 12px;
}

.kv-item.full {
  grid-column: 1 / -1;
}

.kv-item span {
  color: var(--vp-c-text-3, #64748b);
}

.kv-item b {
  color: var(--vp-c-text-1, #0f172a);
  text-align: right;
}

/* Chip Stack Bar */
.chip-stack-wrap {
  margin-bottom: 14px;
}

.chip-stack-bar {
  display: flex;
  height: 24px;
  border-radius: 8px;
  overflow: hidden;
  background: var(--vp-c-bg-mute, #e2e8f0);
}

.stack-seg {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 11px;
  font-weight: 700;
  color: #fff;
  transition: width 0.3s;
}

.seg-big { background: #ef4444; }
.seg-mid { background: #f59e0b; }
.seg-retail { background: #64748b; }

.stack-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  margin-top: 8px;
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
}

.dot {
  display: inline-block;
  width: 9px;
  height: 9px;
  border-radius: 50%;
  margin-right: 5px;
}

.dot-big { background: #ef4444; }
.dot-mid { background: #f59e0b; }
.dot-retail { background: #64748b; }

.tdcc-5w-wrap {
  margin-top: 14px;
}

.sub-section-label {
  font-size: 12px;
  font-weight: 700;
  margin-bottom: 6px;
  color: var(--vp-c-text-2, #475569);
}

/* Gates & Financials */
.gates-row {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 14px;
}

.gate-pill {
  font-size: 12px;
  font-weight: 600;
  padding: 4px 10px;
  border-radius: 8px;
}

.pass-gate { background: rgba(16, 185, 129, 0.15); color: #059669; }
.fail-gate { background: rgba(239, 68, 68, 0.12); color: #dc2626; }
.neutral-gate { background: var(--vp-c-bg-soft, #f1f5f9); color: var(--vp-c-text-2, #475569); }

.fin-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
  gap: 10px;
}

.fin-cell {
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 8px;
  padding: 10px 12px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.fin-cell span {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.fin-cell b {
  font-size: 15px;
  color: var(--vp-c-text-1, #0f172a);
}

/* Dividends */
.div-list {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.div-row {
  display: flex;
  align-items: center;
  gap: 10px;
  font-size: 13px;
}

.div-year {
  font-weight: 700;
  min-width: 44px;
  color: var(--vp-c-text-2, #475569);
}

.div-bar-track {
  flex: 1;
  height: 14px;
  border-radius: 999px;
  background: var(--vp-c-bg-mute, #e2e8f0);
  overflow: hidden;
}

.div-bar-fill {
  height: 100%;
  border-radius: 999px;
  background: linear-gradient(90deg, #10b981, #3b82f6);
}

.div-val {
  min-width: 110px;
  text-align: right;
  font-size: 12px;
  color: var(--vp-c-text-1, #0f172a);
}

.no-data-hint {
  font-size: 13px;
  color: var(--vp-c-text-3, #64748b);
  padding: 12px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border-radius: 8px;
}

/* 台股慣例：紅漲綠跌 */
.up-text { color: #dc2626 !important; }
.down-text { color: #059669 !important; }
.warn-text { color: #d97706 !important; }
</style>
