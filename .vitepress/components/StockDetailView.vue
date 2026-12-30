<template>
  <div class="stock-detail-root" ref="root">
    <!-- 搜尋與個股切換列（精簡單列 + 可收合進階篩選抽屜） -->
    <div v-if="!hideSelector" class="top-control-wrap">
      <div class="selector-bar">
        <div class="search-box">
          <span class="search-icon">🔍</span>
          <input
            v-model.trim="searchQuery"
            type="text"
            class="search-input"
            placeholder="輸入代號或名稱搜尋（例如：2330、台積電）..."
            @focus="dropdownOpen = true"
            @click="dropdownOpen = true"
            @blur="onSearchBlur"
            @keydown.down.prevent="moveDropdown(1)"
            @keydown.up.prevent="moveDropdown(-1)"
            @keydown.enter.prevent="selectHighlighted"
            @keydown.esc="dropdownOpen = false"
            role="combobox"
            aria-autocomplete="list"
            :aria-expanded="dropdownOpen"
          />
          <button v-if="searchQuery" class="clear-btn" @mousedown.prevent="searchQuery = ''; dropdownOpen = false">✕</button>
          <div v-if="dropdownOpen && filteredStocks.length" class="search-dropdown" role="listbox" ref="dropdown">
            <div
              v-for="(item, idx) in filteredStocks.slice(0, 20)"
              :key="item.code"
              class="dropdown-item"
              role="option"
              :aria-selected="idx === dropdownIndex"
              :class="{ active: idx === dropdownIndex, selected: currentStock && currentStock.code === item.code }"
              @mousedown.prevent="selectStock(item.code)"
              @mouseenter="dropdownIndex = idx"
            >
              <span class="dd-code">{{ item.code }}</span>
              <span class="dd-name">{{ item.name }}</span>
              <span class="dd-price">{{ fmtNum(item.price) }}</span>
              <span class="dd-score" :class="'st-' + (scoreMap[item.code]?.grade?.tone || 'neutral')">總分 {{ Math.round(scoreMap[item.code]?.total ?? 0) }}</span>
            </div>
          </div>
        </div>

        <select
          v-if="visibleStocks.length"
          class="stock-select"
          :value="selectedCode"
          aria-label="選擇個股"
          @change="selectStock($event.target.value)"
        >
          <option v-for="item in visibleStocks" :key="item.code" :value="item.code">
            {{ Math.round(scoreMap[item.code]?.total ?? 0) }}分｜{{ item.buyPriority === 1 ? '★ ' : (item.buyPriority === 2 ? '● ' : '') }}{{ item.code }} {{ item.name }} (GVI {{ fmtNum(item.valuation?.gvi) }} · {{ item.scores?.fourLevelsStatus || '-' }})
          </option>
        </select>

        <select class="stock-select sort-select" v-model="sortMode" aria-label="排序方式" title="依評分排序個股（分數高者排在前面）">
          <option v-for="o in sortOptions" :key="o.value" :value="o.value">{{ o.label }}</option>
        </select>

        <button
          type="button"
          class="filter-drawer-btn"
          :class="{ active: showFilterDrawer || activeExtraFilterCount > 0 }"
          @click="showFilterDrawer = !showFilterDrawer"
        >
          <span>🎛️ 篩選與雷達</span>
          <span v-if="activeFilterCount > 0" class="fd-count">{{ activeFilterCount }}</span>
          <span class="fd-caret">{{ showFilterDrawer ? '▲' : '▼' }}</span>
        </button>

        <div class="nav-controls" v-if="visibleStocks.length">
          <button class="nav-btn" @click="stepStock(-1)" title="上一檔">◀</button>
          <span class="nav-counter">{{ currentIndex + 1 }} / {{ visibleStocks.length }}</span>
          <button class="nav-btn" @click="stepStock(1)" title="下一檔">▶</button>
        </div>
      </div>

      <div v-if="favorites.length || recentForBar.length" class="fav-rec-bar">
        <template v-if="favorites.length">
          <span class="fr-label">★ 最愛</span>
          <button
            v-for="c in favorites"
            :key="'fav-' + c"
            type="button"
            class="fr-chip fr-fav"
            :class="{ active: c === selectedCode }"
            @click="selectStock(c)"
          >
            {{ c }} {{ stockNameOf(c) }}<span class="fr-x" title="移除最愛" @click.stop="removeFavorite(c)">✕</span>
          </button>
        </template>
        <template v-if="recentForBar.length">
          <span class="fr-label">🕐 最近</span>
          <button
            v-for="c in recentForBar"
            :key="'rec-' + c"
            type="button"
            class="fr-chip"
            :class="{ active: c === selectedCode }"
            @click="selectStock(c)"
          >{{ c }} {{ stockNameOf(c) }}</button>
        </template>
      </div>

      <!-- 已套用額外篩選提示條（抽屜收合時仍清楚可見） -->
      <div v-if="!showFilterDrawer && activeExtraFilterCount > 0" class="active-filter-strip">
        <span class="afs-lbl">已套用進階篩選：</span>
        <span v-if="onlyThreeUp" class="afs-chip" @click="onlyThreeUp = false">🚀 三率三升 ✕</span>
        <span v-if="onlyTripleSignal" class="afs-chip" @click="onlyTripleSignal = false">⚡ 三線同出 ✕</span>
        <span v-if="onlyFiveValue" class="afs-chip" @click="onlyFiveValue = false">💎 價值五條件(4+) ✕</span>
        <span v-if="onlyEmilyGood" class="afs-chip" @click="onlyEmilyGood = false">🏛️ 艾蜜莉優良 ✕</span>
        <span v-if="onlyZuluStrong" class="afs-chip" @click="onlyZuluStrong = false">🦅 祖魯成長 ✕</span>
        <button type="button" class="afs-reset" @click="resetExtraFilters">清除進階篩選</button>
      </div>

      <!-- 可收合：篩選條件與快選雷達抽屜 -->
      <div v-show="showFilterDrawer" class="filter-drawer-panel">
        <div class="fd-toggles">
          <label class="exclude-toggle" title="自動過濾 DRAM/面板/太陽能/LED 四大慘業與鋼鐵/塑化/水泥/航運/營建等景氣循環股">
            <input v-model="excludeCyclical" type="checkbox" />
            <span>🛡️ 排除慘業/循環</span>
            <span v-if="excludedCount" class="excl-count">({{ excludedCount }})</span>
          </label>

          <label class="exclude-toggle three-up-toggle" title="僅篩選毛利率/營益率/淨利率「三率三升」(QoQ 或 YoY) 之基本面回升股">
            <input v-model="onlyThreeUp" type="checkbox" />
            <span>🚀 僅看三率三升</span>
            <span class="excl-count">({{ threeUpCount }})</span>
          </label>

          <label class="exclude-toggle triple-sig-toggle" title="僅篩選『MACD翻正 + 布林開口放大 + 站上向上20MA + 量>=500張』三線同出訊號股">
            <input v-model="onlyTripleSignal" type="checkbox" />
            <span>⚡ 僅看三線同出</span>
            <span class="excl-count">({{ tripleSignalCount }})</span>
          </label>

          <label class="exclude-toggle fv-toggle" title="僅篩選『價值五條件』符合 4~5 項之個股">
            <input v-model="onlyFiveValue" type="checkbox" />
            <span>💎 價值五條件(4+)</span>
            <span class="excl-count">({{ fiveValueCount }})</span>
          </label>

          <label class="exclude-toggle emily-toggle" title="僅篩選『艾蜜莉企業體質 10 大條件』評為優良之個股">
            <input v-model="onlyEmilyGood" type="checkbox" />
            <span>🏛️ 艾蜜莉優良</span>
            <span class="excl-count">({{ emilyGoodCount }})</span>
          </label>

          <label class="exclude-toggle zulu-toggle" title="僅篩選『祖魯法則（小型高成長股）』評為強勢成長之個股">
            <input v-model="onlyZuluStrong" type="checkbox" />
            <span>🦅 祖魯成長</span>
            <span class="excl-count">({{ zuluStrongCount }})</span>
          </label>

          <button v-if="activeExtraFilterCount > 0" type="button" class="afs-reset" @click="resetExtraFilters">重置篩選</button>
        </div>

        <div v-if="!loading && priorityBuyStocks.length" class="quick-buy-bar">
          <span class="qb-label">🔥 四關卡優良 × GVI 推薦：</span>
          <div class="qb-chips">
            <button
              v-for="item in priorityBuyStocks"
              :key="'qb-' + item.code"
              type="button"
              class="qb-chip"
              :class="{
                'qb-strong': item.buyPriority === 1,
                'qb-active': currentStock && currentStock.code === item.code
              }"
              @click="selectStock(item.code)"
            >
              <span class="qb-tag">{{ item.buyPriority === 1 ? '★首選' : '優良' }}</span>
              <span class="qb-code">{{ item.code }}</span>
              <span class="qb-name">{{ item.name }}</span>
              <span class="qb-gvi">GVI {{ fmtNum(item.valuation?.gvi) }}</span>
              <span v-if="item.financials?.threeRates?.isThreeUp" class="qb-3up">🚀三率</span>
              <span v-if="item.tripleSignal?.isSignalToday" class="qb-triple">⚡三線</span>
            </button>
          </div>
        </div>

        <div v-if="!loading && tripleRadarStocks.length" class="quick-buy-bar triple-radar-bar">
          <span class="qb-label">⚡ 三線同出技術雷達：</span>
          <div class="qb-chips">
            <button
              v-for="item in tripleRadarStocks"
              :key="'tr-' + item.code"
              type="button"
              class="qb-chip"
              :class="{
                'qb-triple-hit': item.tripleSignal?.isSignalToday,
                'qb-active': currentStock && currentStock.code === item.code
              }"
              @click="selectStock(item.code)"
            >
              <span class="qb-tag">{{ item.tripleSignal?.isSignalToday ? '🔥成立' : '2/3觀察' }}</span>
              <span class="qb-code">{{ item.code }}</span>
              <span class="qb-name">{{ item.name }}</span>
              <span class="qb-gvi">帶寬 {{ fmtPct(item.tripleSignal?.bbWidth) }}</span>
            </button>
          </div>
        </div>
      </div>
    </div>

    <button
      v-if="showBackTop"
      type="button"
      class="back-top-btn"
      title="回到最上方"
      aria-label="回到最上方"
      @click="scrollToTop"
    >⬆ 頂部</button>

    <!-- 載入與空狀態 -->
    <div v-if="loading" class="detail-loading">
      <div class="spinner"></div>
      <span>載入個股詳細資料中...</span>
    </div>
    <div v-else-if="loadError" class="detail-empty">
      載入個股資料失敗：{{ loadError }}
    </div>
    <div v-else-if="!currentStock" class="detail-empty">
      找不到對應的個股資料，請從清單選擇或輸入其他代號。
    </div>

    <!-- 個股詳細健檢內容 -->
    <div v-else class="detail-content">
      <!-- 1. 標頭總覽卡（精簡高辨識度徽章，左邊框反映實戰定調燈號） -->
      <div class="hero-card" :class="'hero-tone-' + (decisionBoard?.stance?.tone || 'neutral')">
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
            <span v-if="currentStock.capital">股本 {{ fmtCapital(currentStock.capital) }}</span>
            <span v-if="currentStock.listedDate">上市 {{ fmtDate(currentStock.listedDate) }}</span>
            <span v-if="dataFreshness">資料截至 {{ dataFreshness.label }}<template v-if="dataFreshness.daysAgo !== null">（{{ dataFreshness.daysAgo }} 天前）</template></span>
            <span v-else-if="currentStock.closeDate">資料日 {{ currentStock.closeDate }}</span>
          </div>
          <div class="badge-row">
            <span v-if="decisionBoard" class="badge stance-hero-badge" :class="'dtone-' + decisionBoard.stance.tone">
              {{ decisionBoard.stance.badge }}
            </span>
            <span v-if="currentScore" class="badge score-hero-badge" :class="'st-bg-' + currentScore.grade.tone">
              🎯 綜合 {{ currentScore.total }} 分 ({{ currentScore.grade.letter }} · {{ currentScore.grade.label }})
            </span>
            <span v-if="currentStock.tripleSignal?.isSignalToday" class="badge triple-hit-badge">
              🔥 三線同出成立
            </span>
            <span v-else-if="currentStock.baseBreakout?.status === 'breakout'" class="badge hot-badge">
              {{ currentStock.baseBreakout.statusLabel }}
            </span>
            <span v-if="currentStock.financials?.threeRates?.isThreeUp" class="badge three-up-badge">
              {{ currentStock.financials.threeRates.statusLabel }}
            </span>
            <span v-if="currentStock.industryFilter?.isExcluded" class="badge excl-warn-badge">
              ⚠️ {{ currentStock.industryFilter.reason }}
            </span>
            <span v-if="dataFreshness && dataFreshness.stale" class="badge stale-badge">
              ⚠ 資料已 {{ dataFreshness.daysAgo }} 天未更新
            </span>
            <button
              type="button"
              class="fav-toggle-btn"
              :class="{ active: currentIsFavorite }"
              :title="currentIsFavorite ? '移出最愛' : '加入最愛'"
              @click="toggleFavorite"
            >{{ currentIsFavorite ? '★ 已收藏' : '☆ 加入最愛' }}</button>
          </div>
        </div>

        <div class="hero-right">
          <div class="price-big">{{ fmtNum(currentStock.price) }}</div>
          <div class="change-pct" :class="changeClass(currentStock.changePct)">
            {{ currentStock.changePct > 0 ? '▲ ' : (currentStock.changePct < 0 ? '▼ ' : '') }}{{ fmtSignedPct(currentStock.changePct) }}
          </div>
          <div class="mini-val-row">
            <span>PE <b>{{ fmtNum(currentStock.valuation?.pe) }}x</b></span>
            <span>殖利率 <b>{{ fmtPct(currentStock.valuation?.dividendYield) }}</b></span>
            <span>GVI <b>{{ fmtNum(currentStock.valuation?.gvi) }}</b></span>
          </div>
        </div>
      </div>

      <!-- 置頂分頁導覽列（預設「🎯 核心決策」單屏吸收，亦可切換各面向或全部展開） -->
      <div class="dim-tab-bar">
        <div class="dim-tab-list">
          <button
            v-for="t in dimTabs"
            :key="t.key"
            type="button"
            class="dim-tab"
            :class="{ active: dimFilter === t.key }"
            :aria-pressed="dimFilter === t.key"
            @click="dimFilter = t.key"
          >
            {{ t.label }}
          </button>
        </div>
        <span class="dim-tab-hint" v-if="currentRank.rank">
          排名 <b>#{{ currentRank.rank }}</b> / {{ currentRank.total }}
        </span>
      </div>

      <!-- 1.2 🧭 4 問實戰決策儀表板（收斂 7 套門派訊號，直擊買賣核心） -->
      <div v-if="decisionBoard" v-show="dimFilter === 'decision' || dimFilter === 'all'" class="decision-grid">
        <!-- ① 操作定調燈 -->
        <div class="dec-card" :class="'dec-border-' + decisionBoard.stance.tone">
          <div class="dec-head">
            <span class="dec-step">① 操作定調（好公司 vs 好買點）</span>
            <span class="dec-pill" :class="'dtone-' + decisionBoard.stance.tone">{{ decisionBoard.stance.quadrant }}</span>
          </div>
          <div class="dec-headline">{{ decisionBoard.stance.headline }}</div>
          <p class="dec-desc">{{ decisionBoard.stance.action }}</p>
          <div v-if="decisionBoard.stance.conflictNote" class="dec-conflict-note">
            {{ decisionBoard.stance.conflictNote }}
          </div>
          <div class="dec-foot">
            <span class="dec-meta">均線：{{ currentStock.ma?.price?.trend === 'up' ? '多頭上揚' : (currentStock.ma?.price?.trend === 'down' ? '偏弱整理' : '糾結') }} · 估值：{{ currentStock.scores?.valuationStatus || '-' }}</span>
            <button v-if="dimFilter === 'decision'" type="button" class="dec-jump-btn" @click="dimFilter = 'technical'">技術出場 →</button>
          </div>
        </div>

        <!-- ② 風報比（Risk / Reward）與關鍵價位尺 -->
        <div class="dec-card" :class="'dec-border-' + decisionBoard.riskReward.verdict.tone">
          <div class="dec-head">
            <span class="dec-step">② 風報比與關鍵價位尺</span>
            <span class="dec-pill" :class="'dtone-' + decisionBoard.riskReward.verdict.tone">
              賠率 {{ decisionBoard.riskReward.verdict.label }}
            </span>
          </div>

          <div class="rr-kpi-row">
            <div class="rr-kpi rr-risk">
              <span class="rr-lbl">防守支撐 ({{ decisionBoard.riskReward.support?.label || '-' }})</span>
              <b class="rr-val">{{ fmtNum(decisionBoard.riskReward.support?.price) }}</b>
              <span class="rr-sub down-text">風險 -{{ decisionBoard.riskReward.downsidePct ?? '-' }}%</span>
            </div>
            <div class="rr-kpi rr-cur">
              <span class="rr-lbl">目前股價</span>
              <b class="rr-val">{{ fmtNum(currentStock.price) }}</b>
              <span class="rr-sub">
                <template v-if="decisionBoard.riskReward.peg !== null">PEG {{ decisionBoard.riskReward.peg }}</template>
                <template v-if="decisionBoard.riskReward.peg !== null && decisionBoard.riskReward.pos1yPct !== null"> · </template>
                <template v-if="decisionBoard.riskReward.pos1yPct !== null">年位階 {{ decisionBoard.riskReward.pos1yPct }}%</template>
              </span>
            </div>
            <div class="rr-kpi rr-reward">
              <span class="rr-lbl">目標參考 ({{ decisionBoard.riskReward.target?.label || '-' }})</span>
              <b class="rr-val">{{ fmtNum(decisionBoard.riskReward.target?.price) }}</b>
              <span class="rr-sub" :class="(decisionBoard.riskReward.upsidePct || 0) > 0 ? 'up-text' : 'down-text'">
                空間 {{ fmtSignedPct(decisionBoard.riskReward.upsidePct) }}
              </span>
            </div>
          </div>

          <!-- 視覺化橫向關鍵價位尺 -->
          <div v-if="decisionBoard.riskReward.rulerPoints.length >= 2" class="rr-ruler-box">
            <div class="rr-track">
              <div
                v-for="pt in decisionBoard.riskReward.rulerPoints"
                :key="'rp-' + pt.key"
                class="rr-node"
                :class="'rr-node-' + pt.key"
                :style="{ left: pt.pct + '%' }"
                :title="`${pt.role}（${pt.label}）：${pt.price}`"
              >
                <span class="rr-node-role">{{ pt.role }}</span>
                <span class="rr-node-dot"></span>
                <span class="rr-node-price">{{ fmtNum(pt.price) }}</span>
              </div>
            </div>
          </div>

          <div class="dec-foot">
            <span class="dec-meta">{{ decisionBoard.riskReward.verdict.desc }}</span>
            <button v-if="dimFilter === 'decision'" type="button" class="dec-jump-btn" @click="dimFilter = 'fundamental'">估值河流 →</button>
          </div>
        </div>

        <!-- ③ 體質濃縮與紅旗異常清單（Red Flags Only） -->
        <div class="dec-card" :class="decisionBoard.redFlagScan.count === 0 ? 'dec-border-go' : (decisionBoard.redFlagScan.count <= 2 ? 'dec-border-wait' : 'dec-border-avoid')">
          <div class="dec-head">
            <span class="dec-step">③ 多門派體質濃縮與紅旗掃描</span>
            <span class="dec-pill" :class="decisionBoard.redFlagScan.count === 0 ? 'dtone-go' : (decisionBoard.redFlagScan.count <= 2 ? 'dtone-wait' : 'dtone-avoid')">
              {{ decisionBoard.redFlagScan.count === 0 ? '✅ 0 項紅旗' : `⚠️ ${decisionBoard.redFlagScan.count} 項注意` }}
            </span>
          </div>

          <div class="suite-chips-row">
            <span
              v-for="st in decisionBoard.redFlagScan.suites"
              :key="st.key"
              class="suite-chip"
              :class="'dtone-' + st.tone"
            >
              {{ st.label }}：<b>{{ st.value }}</b>
            </span>
          </div>

          <div v-if="decisionBoard.redFlagScan.flags.length" class="redflag-list">
            <div v-for="(rf, rfi) in decisionBoard.redFlagScan.flags" :key="'rf-' + rfi" class="redflag-item" :class="'rf-' + rf.level">
              <span class="rf-icon">{{ rf.level === 'high' ? '🔴' : (rf.level === 'med' ? '🟠' : '🟡') }}</span>
              <div class="rf-body">
                <b class="rf-title">{{ rf.title }}</b>
                <span class="rf-detail">{{ rf.detail }}</span>
              </div>
            </div>
          </div>
          <div v-else class="redflag-clean">
            ✅ 獲利能力、自由現金流、負債結構與流動性皆通過檢核，未發現異常紅旗。
          </div>

          <div class="dec-foot">
            <span class="dec-meta">ROE {{ fmtPct(currentStock.financials?.roe) }} · 自由現金流 {{ fmtNum(currentStock.financials?.fcfPerShare) }} 元/股</span>
            <button v-if="dimFilter === 'decision'" type="button" class="dec-jump-btn" @click="dimFilter = 'fundamental'">完整財報 →</button>
          </div>
        </div>

        <!-- ④ 土洋大戶籌碼同步率 -->
        <div class="dec-card" :class="'dec-border-' + decisionBoard.chipSync.tone">
          <div class="dec-head">
            <span class="dec-step">④ 土洋大戶籌碼同步率</span>
            <span class="dec-pill" :class="'dtone-' + decisionBoard.chipSync.tone">{{ decisionBoard.chipSync.badge }}</span>
          </div>

          <div class="dec-headline">{{ decisionBoard.chipSync.headline }}</div>
          <p v-if="decisionBoard.chipSync.subNote" class="dec-desc">{{ decisionBoard.chipSync.subNote }}</p>

          <div class="chip-sync-pills">
            <div v-for="(cp, cpi) in decisionBoard.chipSync.pills" :key="'cp-' + cpi" class="cs-pill">
              <span class="cs-lbl">{{ cp.label }}</span>
              <b class="cs-val" :class="cp.delta > 0 ? 'up-text' : (cp.delta < 0 ? 'down-text' : '')">{{ cp.value }}</b>
              <span class="cs-sub">{{ cp.sub }}</span>
            </div>
          </div>

          <div v-if="chipSyncChart" class="chipsync-wrap">
            <div class="chipsync-head">
              <span class="sub-section-label">📈 法人 5 日買超佔比 × 千張大戶持股（近 {{ chipSyncChart.days }} 個交易日 / {{ chipSyncChart.weekCount }} 週）</span>
            </div>
            <svg class="tdcc-svg" viewBox="0 0 520 160" role="img" aria-label="法人 5 日買超佔比與千張大戶持股趨勢折線圖">
              <template v-for="(t, i) in chipSyncChart.instTicks" :key="'csy-' + i">
                <line x1="46" x2="464" :y1="t.y" :y2="t.y" :class="t.zero ? 'chipsync-zero' : 'svg-grid'" />
                <text x="40" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}%</text>
              </template>
              <template v-for="(t, i) in chipSyncChart.bigTicks" :key="'csr-' + i">
                <text x="471" :y="t.y + 4" text-anchor="start" class="svg-tick chipsync-big-txt">{{ t.label }}%</text>
              </template>
              <path v-for="(seg, i) in chipSyncChart.instSegs" :key="'csl-' + i" :d="seg.d" :class="seg.cls" />
              <path v-if="chipSyncChart.bigPath" :d="chipSyncChart.bigPath" class="chipsync-big-line" />
              <g v-for="pt in chipSyncChart.bigPoints" :key="'csb-' + pt.date">
                <circle :cx="pt.x" :cy="pt.y" r="3" fill="#7c3aed" stroke="#ffffff" stroke-width="1">
                  <title>{{ pt.date }} 千張大戶持股 {{ pt.label }}%</title>
                </circle>
              </g>
              <text v-for="(xt, i) in chipSyncChart.xTicks" :key="'csx-' + i" :x="xt.x" y="152" :text-anchor="xt.anchor" class="svg-tick">{{ xt.label }}</text>
            </svg>
            <div class="tdcc-legend chipsync-legend">
              <span><i class="line-swatch chipsync-buy-sw"></i>法人 5 日買超（左軸）</span>
              <span><i class="line-swatch chipsync-sell-sw"></i>法人 5 日賣超（左軸）</span>
              <span v-if="chipSyncChart.hasBig"><i class="line-swatch chipsync-big-sw"></i>千張大戶%（右軸・週）</span>
              <span>最新 {{ chipSyncChart.latestDate.slice(5).replace('-', '/') }}：<b :class="chipSyncChart.latestInst >= 0 ? 'up-text' : 'down-text'">{{ chipSyncChart.latestInst > 0 ? '+' : '' }}{{ chipSyncChart.latestInst }}%</b></span>
            </div>
            <p class="chipsync-note">法人買超佔比＝近 5 日三大法人合計買賣超 ÷ 近 5 日成交量；千張大戶持股為 TDCC 每週集保資料（階梯線）。</p>
          </div>
          <div v-else-if="chipLoading" class="chipsync-empty">載入籌碼歷史中…</div>
          <div v-else class="chipsync-empty">此檔暫無每日法人買賣超歷史（上櫃個股或尚未產生），無法繪製籌碼趨勢圖。</div>

          <div class="dec-foot">
            <span class="dec-meta">集保特徵：{{ currentStock.chips?.features || currentStock.chips?.timingAdvice || '-' }}</span>
            <button v-if="dimFilter === 'decision'" type="button" class="dec-jump-btn" @click="dimFilter = 'chip'">籌碼明細 →</button>
          </div>
        </div>
      </div>

      <!-- 1.5 🎯 三面向評分總覽（主視覺保留三大面向分數，19項細項與跨股TOP 10改為按需展開） -->
      <div v-if="currentScore" v-show="dimFilter === 'decision' || dimFilter === 'all'" class="info-card score-card">
        <div class="card-header">
          <span class="card-title">🎯 三面向評分總覽（基本面 40% × 技術面 30% × 籌碼面 30%）</span>
          <span class="card-sub" v-if="currentRank.rank">
            目前篩選清單排名：<b>第 {{ currentRank.rank }} / {{ currentRank.total }} 名</b>
          </span>
        </div>

        <div class="score-top">
          <div class="score-total-box" :class="'st-' + currentScore.grade.tone">
            <div class="score-total-label">綜合評分</div>
            <div class="score-total-value">{{ currentScore.total }}</div>
            <div class="score-total-grade">{{ currentScore.grade.letter }} · {{ currentScore.grade.label }}</div>
            <div class="score-total-verdict">買進優先度：{{ currentScore.verdict.priority }}</div>
            <div class="score-total-text">{{ currentScore.verdict.text }}</div>
          </div>
          <div class="score-dims">
            <div
              v-for="d in currentScore.dims"
              :key="d.key"
              class="score-dim-card clickable-dim"
              :class="'st-' + gradeTone(d.score)"
              :title="`點擊切換至「${d.label}」詳細分頁`"
              @click="dimFilter = d.key"
            >
              <div class="sd-head">
                <span class="sd-name">{{ d.icon }} {{ d.label }}</span>
                <span class="sd-weight">權重 {{ Math.round(d.weight * 100) }}% →</span>
              </div>
              <div class="sd-score-row">
                <span class="sd-score">{{ d.score ?? '-' }}</span>
                <span class="sd-grade">{{ gradeLabel(d.score) }}</span>
              </div>
              <div class="score-bar"><div class="score-bar-fill" :style="{ width: (d.score || 0) + '%' }"></div></div>
              <div class="sd-desc">{{ d.desc }}</div>
            </div>
          </div>
        </div>

        <div class="score-folds-row">
          <details class="fold-panel">
            <summary class="fold-summary">
              <span>📋 展開三面向 19 項評分細項明細</span>
              <span class="fold-hint">查看 ROE、成長、本益比、均線、MACD、法人與大戶各項單獨得分</span>
            </summary>
            <div class="fold-body">
              <div class="score-breakdown-grid">
                <div v-for="d in currentScore.dims" :key="'bd-' + d.key" class="score-bd-card">
                  <div class="score-bd-title">{{ d.icon }} {{ d.label }}明細</div>
                  <div v-for="it in d.items" :key="it.key" class="score-bd-row">
                    <div class="sbr-head">
                      <span class="sbr-label">{{ it.label }}</span>
                      <span class="sbr-score" :class="'st-' + gradeTone(it.score)">{{ it.score === null || it.score === undefined ? '-' : Math.round(it.score) }}</span>
                    </div>
                    <div class="sbr-bar-wrap"><div class="sbr-bar" :class="'st-' + gradeTone(it.score)" :style="{ width: (it.score || 0) + '%' }"></div></div>
                    <div class="sbr-val">{{ it.value }}<template v-if="it.note"> · {{ it.note }}</template></div>
                  </div>
                </div>
              </div>
            </div>
          </details>

          <details class="fold-panel">
            <summary class="fold-summary">
              <span>🏆 查看目前篩選清單 綜合評分 TOP 10 排行榜</span>
              <span class="fold-hint">點擊任一列可快速切換個股</span>
            </summary>
            <div class="fold-body">
              <div class="chip-table-scroll">
                <table class="chip-table score-rank-table">
                  <thead>
                    <tr>
                      <th>排名</th><th>代號 / 名稱</th><th>綜合</th><th>基本面</th><th>技術面</th><th>籌碼面</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr
                      v-for="(it, idx) in topRankedStocks"
                      :key="'rk-' + it.code"
                      :class="{ 'rk-current': currentStock && currentStock.code === it.code }"
                      @click="selectStock(it.code)"
                    >
                      <td class="chip-date">{{ idx + 1 }}</td>
                      <td class="chip-date">{{ it.code }} {{ it.name }}</td>
                      <td :class="'st-' + (scoreMap[it.code]?.grade.tone || 'neutral')"><b>{{ scoreMap[it.code]?.total ?? '-' }}</b></td>
                      <td>{{ scoreMap[it.code]?.dimension.fundamental.score ?? '-' }}</td>
                      <td>{{ scoreMap[it.code]?.dimension.technical.score ?? '-' }}</td>
                      <td>{{ scoreMap[it.code]?.dimension.chip.score ?? '-' }}</td>
                    </tr>
                  </tbody>
                </table>
              </div>
            </div>
          </details>
        </div>
      </div>

      <!-- 1.8 📈 核心決策頁專屬：主圖快速切換卡（一張圖切換「日K+MACD聯動」與「本益比河流圖」，免上下來回捲動） -->
      <div v-if="dimFilter === 'decision'" class="info-card quick-chart-card">
        <div class="card-header">
          <div class="river-title-wrap">
            <span class="card-title">📈 核心走勢快覽</span>
            <div class="mode-switch">
              <button type="button" class="ms-btn" :class="{ active: quickChartMode === 'kline' }" @click="quickChartMode = 'kline'">🕯️ 日K × 量 × MACD</button>
              <button type="button" class="ms-btn" :class="{ active: quickChartMode === 'river' }" @click="quickChartMode = 'river'">🌊 估值河流圖</button>
            </div>
            <div v-if="quickChartMode === 'kline'" class="mode-switch">
              <button
                v-for="r in klineRanges"
                :key="'qkr-' + r.days"
                type="button"
                class="ms-btn"
                :class="{ active: klineRange === r.days }"
                @click="klineRange = r.days"
              >
                {{ r.label }}
              </button>
            </div>
            <div v-else class="mode-switch">
              <button type="button" class="ms-btn" :class="{ active: riverMode === 'pe' }" @click="riverMode = 'pe'">PE 盈餘法</button>
              <button type="button" class="ms-btn" :class="{ active: riverMode === 'pb' }" @click="riverMode = 'pb'">PB 淨值法</button>
            </div>
          </div>
          <span class="card-sub" v-if="quickChartMode === 'kline' && klineView">
            {{ klineView.last.date }} 收 <b :class="changeClass(klineView.change)">{{ fmtNum(klineView.last.close) }}</b>
            <template v-if="macdAnalysis"> · {{ macdAnalysis.histLabel }}</template>
          </span>
          <span class="card-sub" v-else-if="quickChartMode === 'river' && riverView">
            最新估算 {{ riverMode === 'pb' ? `PB ${riverView.latestPb || '-'}x` : `PE ${riverView.latestPe || '-'}x` }} · 合理估價 <b>{{ fmtNum(effectiveFairPrice) }}</b>
          </span>
        </div>

        <div v-if="chartLoading" class="no-data-hint">載入歷史走勢圖表中…</div>
        <template v-else-if="quickChartMode === 'kline' && klineView">
          <svg class="river-svg" :viewBox="klineView.macd ? '0 0 920 486' : '0 0 920 370'" role="img" aria-label="日K與MACD聯動看盤圖">
            <g v-for="(t, i) in klineView.yTicks" :key="'qky-' + i">
              <line x1="58" x2="904" :y1="t.y" :y2="t.y" class="svg-grid" />
              <text x="50" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}</text>
            </g>
            <g v-for="c in klineView.candles" :key="'qkc' + c.i">
              <title>{{ c.title }}</title>
              <line :x1="c.x" :x2="c.x" :y1="c.wickTop" :y2="c.wickBot" :stroke="c.up ? '#d92d20' : '#12805c'" stroke-width="1" />
              <rect :x="c.rectX" :y="c.rectY" :width="c.w" :height="c.h" :fill="c.up ? '#d92d20' : '#12805c'" />
              <rect :x="c.rectX" :y="c.volY" :width="c.w" :height="c.volH" :fill="c.up ? '#d92d20' : '#12805c'" opacity="0.5" />
            </g>
            <path v-if="klineView.ma60Path" :d="klineView.ma60Path" class="svg-wma60" />
            <path v-if="klineView.ma20Path" :d="klineView.ma20Path" class="svg-ma20" />
            <path v-if="klineView.ma5Path" :d="klineView.ma5Path" class="svg-ma5" />
            <line x1="58" x2="904" :y1="klineView.priceBottom" :y2="klineView.priceBottom" class="svg-axis" />
            <line x1="58" x2="904" :y1="klineView.volTop + klineView.volH" :y2="klineView.volTop + klineView.volH" class="svg-axis" />
            <text x="50" :y="klineView.volTop + 12" text-anchor="end" class="svg-tick">量</text>
            <g v-if="klineView.macd">
              <line x1="58" x2="904" :y1="klineView.macd.zeroY" :y2="klineView.macd.zeroY" class="svg-zero-axis" />
              <text x="50" :y="klineView.macd.zeroY + 4" text-anchor="end" class="svg-tick">0</text>
              <text x="64" y="382" class="svg-panel-tag">MACD(12,26,9)</text>
              <rect v-for="b in klineView.macd.bars" :key="'qmb-' + b.i" :x="b.x" :y="b.y" :width="b.w" :height="b.h" :fill="b.fill">
                <title>{{ b.title }}</title>
              </rect>
              <path :d="klineView.macd.difPath" class="svg-dif-line" />
              <path :d="klineView.macd.macdPath" class="svg-macd-line" />
              <g v-for="cr in klineView.macd.crosses" :key="'qmc-' + cr.i">
                <title>{{ cr.title }}</title>
                <circle :cx="cr.cx" :cy="cr.cy" r="3.4" :fill="cr.type === 'golden' ? '#dc2626' : '#059669'" stroke="#fff" stroke-width="1.1" />
              </g>
              <line x1="58" x2="904" y1="462" y2="462" class="svg-axis" />
            </g>
            <text v-for="(t, i) in klineView.xTicks" :key="'qkx' + i" :x="t.x" :y="klineView.macd ? 480 : 366" text-anchor="middle" class="svg-tick">{{ t.label }}</text>
          </svg>
          <div class="river-legend">
            <span><i class="line-swatch ma5-sw"></i>5MA</span>
            <span><i class="line-swatch ma20-sw"></i>20MA(月)</span>
            <span><i class="line-swatch wma60-sw"></i>60MA(季)</span>
            <span><i class="line-swatch dif-sw"></i>DIF</span>
            <span><i class="line-swatch macd-sw"></i>MACD</span>
            <span><i class="kline-sw-up"></i>紅K / 紅柱</span>
            <span><i class="kline-sw-down"></i>綠K / 綠柱</span>
          </div>
        </template>
        <template v-else-if="quickChartMode === 'river' && riverView && riverView.closePath">
          <svg class="river-svg" viewBox="0 0 920 340" role="img" aria-label="本益比河流圖">
            <g v-for="(t, i) in riverView.yTicks" :key="'qry' + i">
              <line x1="58" x2="904" :y1="t.y" :y2="t.y" class="svg-grid" />
              <text x="50" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}</text>
            </g>
            <path v-for="(b, i) in riverView.bands" :key="'qrb' + i" :d="b.path" :fill="b.color" fill-opacity="0.62" stroke="none" />
            <path v-if="riverView.wma60Path" :d="riverView.wma60Path" class="svg-wma60" />
            <path :d="riverView.closePath" class="svg-close" />
            <g v-if="riverView.fairY !== null">
              <line x1="58" x2="904" :y1="riverView.fairY" :y2="riverView.fairY" class="svg-fair-line" />
              <text x="898" :y="riverView.fairY - 5" text-anchor="end" class="svg-line-label fair-lbl">合理估價 {{ fmtNum(effectiveFairPrice) }}</text>
            </g>
            <g v-if="riverView.trailY !== null">
              <line x1="58" x2="904" :y1="riverView.trailY" :y2="riverView.trailY" class="svg-trail-line" />
              <text x="64" :y="riverView.trailY - 5" text-anchor="start" class="svg-line-label trail-lbl">警戒價(-{{ trailPctInput }}%) {{ fmtNum(dynamicCalc.trailStopPrice) }}</text>
            </g>
            <line x1="58" x2="904" y1="306" y2="306" class="svg-axis" />
            <text v-for="(t, i) in riverView.xTicks" :key="'qrx' + i" :x="t.x" y="328" text-anchor="middle" class="svg-tick">{{ t.label }}</text>
          </svg>
          <div class="river-legend">
            <span v-for="lg in riverView.legend" :key="'qlg-' + lg.label"><i :style="{ background: lg.color }"></i>{{ lg.label }}</span>
            <span><i class="line-swatch close-sw"></i>收盤價</span>
            <span v-if="riverView.wma60Path"><i class="line-swatch wma60-sw"></i>60週線</span>
            <span v-if="riverView.fairY !== null"><i class="line-swatch fair-sw"></i>合理估價</span>
            <span v-if="riverView.trailY !== null"><i class="line-swatch trail-sw"></i>移動警戒價</span>
          </div>
        </template>
        <div v-else class="no-data-hint">
          此檔暫無 <code>chart_history/{{ currentStock.code }}.csv</code> 歷史走勢資料。
        </div>
      </div>

      <!-- 2. 本益比 6 級距河流估價尺 -->
      <div v-show="showDim('fundamental')" class="info-card">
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

        <!-- 互動式河流圖（支援 盈餘法 PE / 淨值法 PB 切換 + 疊加 60 週線、自訂合理價、移動警戒價） -->
        <div class="river-section">
          <div class="river-header">
            <div class="river-title-wrap">
              <span class="sub-section-label">
                🌊 {{ riverMode === 'pb' ? '淨值比 (PB) 河流圖' : '本益比 (PE) 河流圖' }}（近 3 年走勢 × 動態出場參考線）
              </span>
              <div class="mode-switch">
                <button type="button" class="ms-btn" :class="{ active: riverMode === 'pe' }" @click="riverMode = 'pe'">盈餘法 (PE)</button>
                <button type="button" class="ms-btn" :class="{ active: riverMode === 'pb' }" @click="riverMode = 'pb'">淨值法 (PB)</button>
              </div>
            </div>
            <span class="card-sub" v-if="riverMode === 'pe' && riverView?.latestPe">最新估算 PE：<b>{{ riverView.latestPe }}x</b></span>
            <span class="card-sub" v-else-if="riverMode === 'pb' && riverView?.latestPb">
              最新估算 PB：<b>{{ riverView.latestPb }}x</b>（每股淨值 {{ fmtNum(currentStock.financials?.bvps) }} 元）
            </span>
          </div>
          <div v-if="chartLoading" class="no-data-hint">載入近 3 年歷史走勢與河流圖中…</div>
          <template v-else-if="riverView && riverView.closePath">
            <svg class="river-svg" viewBox="0 0 920 340" role="img" aria-label="本益比河流圖">
              <g v-for="(t, i) in riverView.yTicks" :key="'ry' + i">
                <line x1="58" x2="904" :y1="t.y" :y2="t.y" class="svg-grid" />
                <text x="50" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}</text>
              </g>
              <path v-for="(b, i) in riverView.bands" :key="'rb' + i" :d="b.path" :fill="b.color" fill-opacity="0.62" stroke="none" />
              <!-- 60 週線 (紫色實線) -->
              <path v-if="riverView.wma60Path" :d="riverView.wma60Path" class="svg-wma60" />
              <!-- 收盤價線 (深藍粗線) -->
              <path :d="riverView.closePath" class="svg-close" />
              <!-- 合理估價線 (藍色虛線) -->
              <g v-if="riverView.fairY !== null">
                <line x1="58" x2="904" :y1="riverView.fairY" :y2="riverView.fairY" class="svg-fair-line" />
                <text x="898" :y="riverView.fairY - 5" text-anchor="end" class="svg-line-label fair-lbl">合理估價 {{ fmtNum(effectiveFairPrice) }}</text>
              </g>
              <!-- 移動停利警戒線 (橘紅點虛線) -->
              <g v-if="riverView.trailY !== null">
                <line x1="58" x2="904" :y1="riverView.trailY" :y2="riverView.trailY" class="svg-trail-line" />
                <text x="64" :y="riverView.trailY - 5" text-anchor="start" class="svg-line-label trail-lbl">警戒價(-{{ trailPctInput }}%) {{ fmtNum(dynamicCalc.trailStopPrice) }}</text>
              </g>
              <line x1="58" x2="904" y1="306" y2="306" class="svg-axis" />
              <text v-for="(t, i) in riverView.xTicks" :key="'rx' + i" :x="t.x" y="328" text-anchor="middle" class="svg-tick">{{ t.label }}</text>
            </svg>
            <div class="river-legend">
              <span v-for="lg in riverView.legend" :key="lg.label"><i :style="{ background: lg.color }"></i>{{ lg.label }}</span>
              <span><i class="line-swatch close-sw"></i>收盤價</span>
              <span v-if="riverView.wma60Path"><i class="line-swatch wma60-sw"></i>60週線</span>
              <span v-if="riverView.fairY !== null"><i class="line-swatch fair-sw"></i>合理估價</span>
              <span v-if="riverView.trailY !== null"><i class="line-swatch trail-sw"></i>移動警戒價</span>
            </div>
          </template>
          <div v-else class="no-data-hint">
            此檔暫無 <code>chart_history/{{ currentStock.code }}.csv</code> 歷史走勢資料，可先參考上方 6 級距估價尺。
          </div>
        </div>
      </div>

      <!-- 2.5 🛡️ 動態出場策略與互動試算儀表板 -->
      <div v-show="showDim('technical')" class="info-card dynamic-card">
        <div class="card-header">
          <span class="card-title">🛡️ 動態出場策略與移動停利試算（估值分層 × 週線回落 × 60 週線）</span>
          <span class="card-sub">避免「賺 20% 就賣飛好公司」，調整合理估價與回落 % 即時連動上方河流圖</span>
        </div>

        <!-- 互動試算參數列 -->
        <div class="sim-controls">
          <label class="sim-field">
            <span>合理估價（元）</span>
            <div class="sim-input-row">
              <input
                v-model.number="customFairPrice"
                type="number"
                step="0.5"
                min="0"
                class="sim-input"
                placeholder="輸入重估合理價"
              />
              <button type="button" class="sim-reset-btn" @click="resetDynamicInputs" title="重置為系統估算合理價">重置</button>
            </div>
          </label>

          <label class="sim-field">
            <span>高點回落警戒：<b>-{{ trailPctInput }}%</b></span>
            <input
              v-model.number="trailPctInput"
              type="range"
              min="5"
              max="25"
              step="1"
              class="sim-range"
            />
          </label>

          <label class="sim-field">
            <span>我的買進成本（選填）</span>
            <input
              v-model.number="myCostPrice"
              type="number"
              step="0.5"
              min="0"
              class="sim-input"
              placeholder="輸入持股成本試算損益"
            />
          </label>
        </div>

        <!-- 動態操作燈號橫幅 -->
        <div class="dynamic-banner" :class="'zone-' + dynamicCalc.zone">
          <div class="banner-status">{{ dynamicCalc.statusLabel }}</div>
          <div class="banner-advice">{{ dynamicCalc.actionAdvice }}</div>
          <div v-if="costInsight" class="banner-cost-note">{{ costInsight }}</div>
        </div>

        <!-- 4 大核心動態防守價位 -->
        <div class="dynamic-metrics-grid">
          <div class="metric-pill">
            <span class="m-label">合理估價 / 溢價率</span>
            <span class="m-val">{{ fmtNum(effectiveFairPrice) }}</span>
            <span class="m-sub" :class="dynamicCalc.premiumPct > 20 ? 'up-text' : (dynamicCalc.premiumPct <= 0 ? 'down-text' : '')">
              溢價 {{ fmtSignedPct(dynamicCalc.premiumPct) }}
            </span>
          </div>
          <div class="metric-pill">
            <span class="m-label">近 52 週最高週收盤</span>
            <span class="m-val">{{ fmtNum(dynamicCalc.weeklyHigh52w) }}</span>
            <span class="m-sub">距高點 {{ fmtSignedPct(dynamicCalc.drawdownFromHighPct) }}</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">移動停利警戒價 (-{{ trailPctInput }}%)</span>
            <span class="m-val warn-text">{{ fmtNum(dynamicCalc.trailStopPrice) }}</span>
            <span class="m-sub">距警戒 {{ fmtSignedPct(dynamicCalc.bufferToTrailPct) }}</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">60 週線 (60WMA)</span>
            <span class="m-val">{{ fmtNum(dynamicCalc.wma60) }}</span>
            <span class="m-sub" :class="dynamicCalc.biasWma60Pct >= 0 ? 'up-text' : 'down-text'">
              乖離 {{ fmtSignedPct(dynamicCalc.biasWma60Pct) }}
            </span>
          </div>
        </div>
      </div>

      <!-- 2.8 ⚡ 三線同出策略檢核（MACD翻正 × 布林開口 × 上揚20MA） -->
      <div v-if="currentStock.tripleSignal" v-show="showDim('technical')" class="info-card triple-card">
        <div class="card-header">
          <span class="card-title">⚡ 三線同出策略（動能 × 波動 × 趨勢）</span>
          <div class="rev-badges">
            <span
              class="badge"
              :class="currentStock.tripleSignal.isSignalToday ? 'triple-hit-badge' : (currentStock.tripleSignal.isExitTriggered ? 'down-badge' : 'neutral-badge')"
            >
              {{ currentStock.tripleSignal.signalLabel }}
            </span>
            <span class="card-sub" v-if="currentStock.tripleSignal.date">基準日：<b>{{ currentStock.tripleSignal.date }}</b></span>
          </div>
        </div>

        <div class="triple-check-grid">
          <div class="triple-pill" :class="currentStock.tripleSignal.condMacd ? 'tp-pass' : 'tp-fail'">
            <div class="tp-top">
              <span class="tp-name">1️⃣ MACD(12,26,9) 翻正</span>
              <span class="tp-state">{{ currentStock.tripleSignal.condMacd ? '✅ 成立' : '— 未成立' }}</span>
            </div>
            <div class="tp-val">今 {{ fmtNum(currentStock.tripleSignal.macdOsc) }} / 昨 {{ fmtNum(currentStock.tripleSignal.macdOscPrev) }}</div>
            <div class="tp-desc">加權收盤價計算；需今 &gt; 0 且昨 &le; 0</div>
          </div>

          <div class="triple-pill" :class="currentStock.tripleSignal.condBbOpen ? 'tp-pass' : 'tp-fail'">
            <div class="tp-top">
              <span class="tp-name">2️⃣ 布林(20,2) 開口放大</span>
              <span class="tp-state">{{ currentStock.tripleSignal.condBbOpen ? '✅ 成立' : '— 未成立' }}</span>
            </div>
            <div class="tp-val">帶寬 {{ fmtPct(currentStock.tripleSignal.bbWidth) }} (昨 {{ fmtPct(currentStock.tripleSignal.bbWidthPrev) }})</div>
            <div class="tp-desc">
              上軌 {{ currentStock.tripleSignal.bbUpRising ? '▲上升' : '▼下降' }} · 下軌 {{ currentStock.tripleSignal.bbDnFalling ? '▼下降' : '▲上升' }}
            </div>
          </div>

          <div class="triple-pill" :class="currentStock.tripleSignal.condMaUp ? 'tp-pass' : 'tp-fail'">
            <div class="tp-top">
              <span class="tp-name">3️⃣ 站上向上 20MA</span>
              <span class="tp-state">{{ currentStock.tripleSignal.condMaUp ? '✅ 成立' : '— 未成立' }}</span>
            </div>
            <div class="tp-val">距 20MA {{ fmtSignedPct(currentStock.tripleSignal.distMa20Pct) }}</div>
            <div class="tp-desc">20MA {{ fmtNum(currentStock.tripleSignal.ma20) }} · 已連破月線 {{ currentStock.tripleSignal.exitBelowMaDays }} 日</div>
          </div>

          <div class="triple-pill" :class="currentStock.tripleSignal.condVol ? 'tp-pass' : 'tp-fail'">
            <div class="tp-top">
              <span class="tp-name">📊 最低成交量 (&ge;{{ currentStock.tripleSignal.minVolLots }}張)</span>
              <span class="tp-state">{{ currentStock.tripleSignal.condVol ? '✅ 達標' : '— 不足' }}</span>
            </div>
            <div class="tp-val">{{ fmtInt(currentStock.tripleSignal.volLots) }} 張</div>
            <div class="tp-desc">過濾冷門低流動性標的</div>
          </div>
        </div>

        <div v-if="currentStock.tripleBacktest" class="triple-bt-row">
          <span>3年回測：<b>{{ currentStock.tripleBacktest.trades }}</b> 次交易</span>
          <span>勝率：<b :class="currentStock.tripleBacktest.winRate >= 50 ? 'up-text' : ''">{{ fmtPct(currentStock.tripleBacktest.winRate) }}</b></span>
          <span>累積報酬：<b :class="changeClass(currentStock.tripleBacktest.cumReturn)">{{ fmtSignedPct(currentStock.tripleBacktest.cumReturn) }}</b></span>
          <span>平均單筆：<b :class="changeClass(currentStock.tripleBacktest.avgReturn)">{{ fmtSignedPct(currentStock.tripleBacktest.avgReturn) }}</b></span>
          <span>CAGR：<b :class="changeClass(currentStock.tripleBacktest.cagr)">{{ fmtSignedPct(currentStock.tripleBacktest.cagr) }}</b></span>
          <span>MDD：<b class="down-text">{{ fmtPct(currentStock.tripleBacktest.mdd) }}</b></span>
          <span>狀態：<b>{{ currentStock.tripleBacktest.status }}</b><template v-if="currentStock.tripleBacktest.entryDate && currentStock.tripleBacktest.entryDate !== '-'"> ({{ currentStock.tripleBacktest.entryDate }})</template></span>
        </div>

        <!-- 📦 癌爸型態：低檔盤整 → 試盤出量 → 爆量起漲 -->
        <div v-if="currentStock.baseBreakout" class="base-breakout-strip" :class="'bb-' + currentStock.baseBreakout.status">
          <div class="bb-left">
            <span class="bb-title">📦 癌爸型態（低檔盤整 × 試盤出量 × 爆量起漲）：</span>
            <b class="bb-status">{{ currentStock.baseBreakout.statusLabel }}</b>
          </div>
          <div class="bb-metrics">
            <span>箱型區間：<b>{{ fmtNum(currentStock.baseBreakout.boxLow) }} ~ {{ fmtNum(currentStock.baseBreakout.boxHigh) }}</b>（震幅 {{ fmtPct(currentStock.baseBreakout.boxAmplitudePct) }}）</span>
            <span>年內位階：<b>{{ fmtPct(currentStock.baseBreakout.position1yPct) }}</b></span>
            <span>試盤出量：<b>{{ currentStock.baseBreakout.trialVolCount }} 次</b><template v-if="currentStock.baseBreakout.lastTrialDates?.length"> ({{ currentStock.baseBreakout.lastTrialDates.join('、') }})</template></span>
            <span>近5日最大量能：<b>{{ fmtNum(currentStock.baseBreakout.maxVolRatio5d) }}x</b></span>
            <span>距箱頂：<b>{{ fmtSignedPct(currentStock.baseBreakout.breakoutPct) }}</b></span>
          </div>
        </div>
      </div>

      <!-- 2.8 🕯️ 日K線參考：OHLC 蠟燭 + MA5/MA20 + 成交量 -->
      <div v-show="showDim('technical')" class="info-card kline-card">
        <div class="card-header">
          <div class="river-title-wrap">
            <span class="card-title">🕯️ 日K線參考（MA5 / MA20 · 成交量）</span>
            <div class="mode-switch">
              <button
                v-for="r in klineRanges"
                :key="'kr-' + r.days"
                type="button"
                class="ms-btn"
                :class="{ active: klineRange === r.days }"
                @click="klineRange = r.days"
              >
                {{ r.label }}
              </button>
            </div>
          </div>
          <span class="card-sub" v-if="klineView">
            最新 <b>{{ klineView.last.date }}</b>：開 {{ fmtNum(klineView.last.open) }} · 高 {{ fmtNum(klineView.last.high) }} · 低 {{ fmtNum(klineView.last.low) }} · 收 <b :class="changeClass(klineView.change)">{{ fmtNum(klineView.last.close) }}</b>
          </span>
        </div>

        <div v-if="chartLoading" class="no-data-hint">載入日K線資料中…</div>
        <template v-else-if="klineView">
          <svg class="river-svg" viewBox="0 0 920 370" role="img" aria-label="日K線圖">
            <g v-for="(t, i) in klineView.yTicks" :key="'ky' + i">
              <line x1="58" x2="904" :y1="t.y" :y2="t.y" class="svg-grid" />
              <text x="50" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}</text>
            </g>
            <g v-for="c in klineView.candles" :key="'kc' + c.i">
              <title>{{ c.title }}</title>
              <line :x1="c.x" :x2="c.x" :y1="c.wickTop" :y2="c.wickBot" :stroke="c.up ? '#d92d20' : '#12805c'" stroke-width="1" />
              <rect :x="c.rectX" :y="c.rectY" :width="c.w" :height="c.h" :fill="c.up ? '#d92d20' : '#12805c'" />
              <rect :x="c.rectX" :y="c.volY" :width="c.w" :height="c.volH" :fill="c.up ? '#d92d20' : '#12805c'" opacity="0.5" />
            </g>
            <path v-if="klineView.ma5Path" :d="klineView.ma5Path" class="svg-ma5" />
            <path v-if="klineView.ma20Path" :d="klineView.ma20Path" class="svg-ma20" />
            <line x1="58" x2="904" :y1="klineView.priceBottom" :y2="klineView.priceBottom" class="svg-axis" />
            <line x1="58" x2="904" :y1="klineView.volTop + klineView.volH" :y2="klineView.volTop + klineView.volH" class="svg-axis" />
            <text x="50" :y="klineView.volTop + 12" text-anchor="end" class="svg-tick">量</text>
            <text v-for="(t, i) in klineView.xTicks" :key="'kx' + i" :x="t.x" y="366" text-anchor="middle" class="svg-tick">{{ t.label }}</text>
          </svg>
          <div class="river-legend">
            <span><i class="line-swatch ma5-sw"></i>MA5</span>
            <span><i class="line-swatch ma20-sw"></i>MA20</span>
            <span><i class="kline-sw-up"></i>上漲（紅）</span>
            <span><i class="kline-sw-down"></i>下跌（綠）</span>
          </div>
          <p class="kline-note">日K用於觀察型態與均線位置（資料為還原權息後的歷史日線）；本站繪製、非券商原圖，僅作技術面輔助判讀。</p>
        </template>
        <div v-else class="no-data-hint">
          此檔暫無 <code>chart_history/{{ currentStock.code }}.csv</code> 日K資料。
        </div>
      </div>

      <!-- 2.85 🧾 成交・三大法人・融資融券明細（近 20 日，上市個股） -->
      <div v-show="showDim('chip')" class="info-card chip-card">
        <div class="card-header">
          <span class="card-title">🧾 成交・三大法人・融資融券明細（近 20 日）</span>
          <span class="card-sub" v-if="chipRecent.length">
            資料日 <b>{{ chipRecent[0].date }}</b> · 單位：張（上櫃個股暫無此資料）
          </span>
        </div>

        <div v-if="chipLoading" class="no-data-hint">載入籌碼明細中…</div>
        <div v-else-if="chipRecent.length" class="chip-table-scroll">
          <table class="chip-table">
            <thead>
              <tr>
                <th rowspan="2">日期</th>
                <th colspan="4">成交資料</th>
                <th colspan="4">法人買賣超 (張)</th>
                <th colspan="2">融資 (張)</th>
                <th colspan="2">融券 (張)</th>
                <th rowspan="2">券資比<br>(%)</th>
              </tr>
              <tr>
                <th>張數</th>
                <th>筆數</th>
                <th>均張</th>
                <th>億元</th>
                <th>外資</th>
                <th>投信</th>
                <th>自營</th>
                <th>合計</th>
                <th>增減</th>
                <th>餘額</th>
                <th>增減</th>
                <th>餘額</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="r in chipRecent" :key="'chip-' + r.date">
                <td class="chip-date">{{ r.date.slice(5) }}</td>
                <td>{{ chipNum(r.volume) }}</td>
                <td>{{ chipNum(r.trades) }}</td>
                <td>{{ chipNum(r.avgLots, 2) }}</td>
                <td>{{ chipNum(r.amountYi, 2) }}</td>
                <td :class="chipCls(r.foreign)">{{ chipSigned(r.foreign) }}</td>
                <td :class="chipCls(r.trust)">{{ chipSigned(r.trust) }}</td>
                <td :class="chipCls(r.dealer)">{{ chipSigned(r.dealer) }}</td>
                <td :class="chipCls(r.instTotal)">{{ chipSigned(r.instTotal) }}</td>
                <td :class="chipCls(r.marginChg)">{{ chipSigned(r.marginChg) }}</td>
                <td>{{ chipNum(r.marginBal) }}</td>
                <td :class="chipCls(r.shortChg)">{{ chipSigned(r.shortChg) }}</td>
                <td>{{ chipNum(r.shortBal) }}</td>
                <td>{{ chipNum(r.shortRatio, 2) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-else class="no-data-hint">
          此檔暫無 <code>chip_history/{{ currentStock.code }}.csv</code> 籌碼明細（上櫃個股或尚未產生）。
        </div>
        <p class="kline-note">外資含外陸資與外資自營商；融資融券餘額為證交所 MI_MARGN 當日資料；券資比 = 融券餘額 ÷ 融資餘額。</p>
      </div>

      <!-- 2.9 📊 MACD(12,26,9) 多空動能與轉折分析 -->
      <div v-show="showDim('technical')" class="info-card macd-card">
        <div class="card-header">
          <div class="river-title-wrap">
            <span class="card-title">📊 MACD(12,26,9) 多空動能與轉折訊號</span>
            <div v-if="macdAnalysis" class="mode-switch">
              <button
                v-for="r in [
                  { label: '3個月', days: 60 },
                  { label: '6個月', days: 120 },
                  { label: '1年', days: 240 }
                ]"
                :key="'mr-' + r.days"
                type="button"
                class="ms-btn"
                :class="{ active: macdRange === r.days }"
                @click="macdRange = r.days"
              >
                {{ r.label }}
              </button>
            </div>
          </div>
          <span class="card-sub" v-if="macdAnalysis">
            基準日：<b>{{ macdAnalysis.date }}</b> · DIF <b>{{ fmtNum(macdAnalysis.dif) }}</b> / MACD <b>{{ fmtNum(macdAnalysis.macd) }}</b> / 柱狀體 <b :class="changeClass(macdAnalysis.osc)">{{ fmtNum(macdAnalysis.osc) }}</b>
          </span>
          <span class="card-sub" v-else>交叉訊號 × 紅綠柱變化 × 零軸基準 × 量價支撐確認</span>
        </div>

        <div v-if="chartLoading" class="no-data-hint">載入歷史日線並計算 MACD(12,26,9) 動能中…</div>
        <template v-else-if="macdAnalysis">
          <!-- 綜合動能解讀橫幅 -->
          <div class="macd-banner" :class="'mtone-' + macdAnalysis.summary.tone">
            <div class="macd-banner-head">{{ macdAnalysis.summary.headline }}</div>
            <div class="macd-banner-advice">{{ macdAnalysis.summary.advice }}</div>
            <div class="macd-banner-note">
              💡 提醒：MACD 屬於落後型指標，不單憑黃金交叉即進場，而是用來確認當下多空動能變化，並搭配 K 線趨勢、成交量與支撐壓力操作。
            </div>
          </div>

          <!-- 三大核心訊號卡：交叉 / 紅綠柱 / 零軸 -->
          <div class="macd-core-grid">
            <div class="macd-pill" :class="'mp-' + macdAnalysis.crossTone">
              <div class="mp-top">
                <span class="mp-label">1️⃣ 交叉訊號（DIF vs MACD）</span>
              </div>
              <div class="mp-main">{{ macdAnalysis.crossBadge }}</div>
              <div class="mp-desc">{{ macdAnalysis.crossDesc }}</div>
              <div class="mp-meta">
                <span v-if="macdAnalysis.lastGoldenCross">近次金叉：<b>{{ macdAnalysis.lastGoldenCross.date }}</b>（{{ macdAnalysis.lastGoldenCross.zoneLabel }}）</span>
                <span v-if="macdAnalysis.lastDeathCross">近次死叉：<b>{{ macdAnalysis.lastDeathCross.date }}</b>（{{ macdAnalysis.lastDeathCross.zoneLabel }}）</span>
              </div>
            </div>

            <div class="macd-pill" :class="'mp-' + macdAnalysis.histTone">
              <div class="mp-top">
                <span class="mp-label">2️⃣ 紅綠柱變化（OSC 力道）</span>
                <span class="mp-num">今 <b :class="changeClass(macdAnalysis.osc)">{{ fmtNum(macdAnalysis.osc) }}</b> / 昨 {{ fmtNum(macdAnalysis.prevOsc) }}</span>
              </div>
              <div class="mp-main">{{ macdAnalysis.histLabel }}</div>
              <div class="mp-desc">{{ macdAnalysis.histDesc }}</div>
              <div class="macd-mini-bars" title="近 5 個交易日紅綠柱變化">
                <span class="mini-bars-lbl">近5日柱體：</span>
                <span
                  v-for="(b, idx) in macdAnalysis.recentOsc"
                  :key="'mb-' + idx"
                  class="mini-osc-chip"
                  :class="b.osc >= 0 ? 'osc-red' : 'osc-green'"
                >
                  {{ b.date }} <b>{{ b.osc > 0 ? '+' : '' }}{{ fmtNum(b.osc) }}</b>
                </span>
              </div>
            </div>

            <div class="macd-pill" :class="'mp-' + macdAnalysis.zeroTone">
              <div class="mp-top">
                <span class="mp-label">3️⃣ 零軸位置（多空趨勢基準）</span>
              </div>
              <div class="mp-main">{{ macdAnalysis.zeroLabel }}</div>
              <div class="mp-desc">{{ macdAnalysis.zeroDesc }}</div>
              <div class="mp-meta">
                <span>DIF（快線）：<b :class="changeClass(macdAnalysis.dif)">{{ fmtNum(macdAnalysis.dif) }}</b></span>
                <span>MACD（慢線）：<b :class="changeClass(macdAnalysis.macd)">{{ fmtNum(macdAnalysis.macd) }}</b></span>
              </div>
            </div>
          </div>

          <!-- 雙層同步 SVG：股價均線支撐壓力 + MACD 紅綠柱/DIF/MACD/金死叉 -->
          <div v-if="macdChartSvg" class="macd-chart-wrap">
            <svg class="river-svg macd-svg" viewBox="0 0 920 342" role="img" aria-label="MACD 多空動能走勢圖">
              <!-- 上面板：股價 + 20MA + 60MA + 20日支撐壓力 -->
              <g v-for="(t, i) in macdChartSvg.priceYTicks" :key="'mpy-' + i">
                <line :x1="macdChartSvg.L" :x2="macdChartSvg.W - macdChartSvg.R" :y1="t.y" :y2="t.y" class="svg-grid" />
                <text :x="macdChartSvg.L - 8" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}</text>
              </g>
              <g v-if="macdChartSvg.resistY !== null">
                <line :x1="macdChartSvg.L" :x2="macdChartSvg.W - macdChartSvg.R" :y1="macdChartSvg.resistY" :y2="macdChartSvg.resistY" class="svg-resist-line" />
                <text :x="macdChartSvg.W - macdChartSvg.R - 4" :y="macdChartSvg.resistY - 4" text-anchor="end" class="svg-line-label resist-lbl">20日壓力 {{ fmtNum(macdChartSvg.resistPrice) }}</text>
              </g>
              <g v-if="macdChartSvg.supportY !== null">
                <line :x1="macdChartSvg.L" :x2="macdChartSvg.W - macdChartSvg.R" :y1="macdChartSvg.supportY" :y2="macdChartSvg.supportY" class="svg-support-line" />
                <text :x="macdChartSvg.L + 6" :y="macdChartSvg.supportY - 4" text-anchor="start" class="svg-line-label support-lbl">20日支撐 {{ fmtNum(macdChartSvg.supportPrice) }}</text>
              </g>
              <path v-if="macdChartSvg.ma60Path" :d="macdChartSvg.ma60Path" class="svg-macd-ma60" />
              <path v-if="macdChartSvg.ma20Path" :d="macdChartSvg.ma20Path" class="svg-macd-ma20" />
              <path :d="macdChartSvg.closePath" class="svg-close" />
              <line :x1="macdChartSvg.L" :x2="macdChartSvg.W - macdChartSvg.R" :y1="macdChartSvg.pBot" :y2="macdChartSvg.pBot" class="svg-axis" />
              <text :x="macdChartSvg.L + 6" :y="macdChartSvg.pTop + 11" class="svg-panel-tag">股價與均線 (20MA / 60MA)</text>

              <!-- 下面板：MACD(12,26,9) 紅綠柱 + DIF + MACD + 0 軸 -->
              <g v-for="(t, i) in macdChartSvg.macdYTicks" :key="'mmy-' + i">
                <line :x1="macdChartSvg.L" :x2="macdChartSvg.W - macdChartSvg.R" :y1="t.y" :y2="t.y" class="svg-grid" />
                <text :x="macdChartSvg.L - 8" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}</text>
              </g>
              <line :x1="macdChartSvg.L" :x2="macdChartSvg.W - macdChartSvg.R" :y1="macdChartSvg.zeroY" :y2="macdChartSvg.zeroY" class="svg-zero-axis" />
              <text :x="macdChartSvg.W - macdChartSvg.R - 4" :y="macdChartSvg.zeroY - 4" text-anchor="end" class="svg-zero-lbl">0 軸</text>
              <rect
                v-for="b in macdChartSvg.bars"
                :key="'oscb-' + b.i"
                :x="b.x"
                :y="b.y"
                :width="b.w"
                :height="b.h"
                :fill="b.fill"
              >
                <title>{{ b.title }}</title>
              </rect>
              <path :d="macdChartSvg.difPath" class="svg-dif-line" />
              <path :d="macdChartSvg.macdPath" class="svg-macd-line" />
              <!-- 黃金交叉 ▲ / 死亡交叉 ▼ 標記 -->
              <g v-for="c in macdChartSvg.crosses" :key="'mc-' + c.i">
                <title>{{ c.title }}</title>
                <circle :cx="c.cx" :cy="c.cy" r="3.8" :fill="c.type === 'golden' ? '#dc2626' : '#059669'" stroke="#ffffff" stroke-width="1.2" />
                <text
                  :x="c.cx"
                  :y="c.type === 'golden' ? c.cy - 6 : c.cy + 13"
                  text-anchor="middle"
                  class="svg-cross-mark"
                  :fill="c.type === 'golden' ? '#dc2626' : '#059669'"
                >{{ c.type === 'golden' ? '▲' : '▼' }}</text>
              </g>
              <line :x1="macdChartSvg.L" :x2="macdChartSvg.W - macdChartSvg.R" :y1="macdChartSvg.mBot" :y2="macdChartSvg.mBot" class="svg-axis" />
              <text :x="macdChartSvg.L + 6" :y="macdChartSvg.mTop + 11" class="svg-panel-tag">MACD(12, 26, 9) 紅綠柱 × DIF / MACD</text>
              <text v-for="(t, i) in macdChartSvg.xTicks" :key="'mx-' + i" :x="t.x" y="335" text-anchor="middle" class="svg-tick">{{ t.label }}</text>
            </svg>

            <div class="river-legend macd-legend">
              <span><i class="line-swatch close-sw"></i>收盤價</span>
              <span><i class="line-swatch ma20-sw"></i>20MA</span>
              <span><i class="line-swatch wma60-sw"></i>60MA</span>
              <span><i class="line-swatch dif-sw"></i>DIF 快線</span>
              <span><i class="line-swatch macd-sw"></i>MACD 慢線</span>
              <span><i style="background: #dc2626;"></i>紅柱放大</span>
              <span><i style="background: #f87171;"></i>紅柱縮短</span>
              <span><i style="background: #059669;"></i>綠柱放大</span>
              <span><i style="background: #6ee7b7;"></i>綠柱縮短</span>
              <span><b class="up-text">▲</b> 黃金交叉</span>
              <span><b class="down-text">▼</b> 死亡交叉</span>
              <span class="legend-hint">（游標移至柱體或交叉點可看當日數值）</span>
            </div>
          </div>

          <!-- 4️⃣ 多維度配合確認（不要只看黃金交叉就進場！） -->
          <div class="macd-confirm-section">
            <div class="sub-section-label">4️⃣ 多維度配合確認（避免單看 MACD 落後訊號追高殺低）</div>
            <div class="macd-confirm-grid">
              <div class="mc-item" :class="'mp-' + macdAnalysis.trendCheck.tone">
                <div class="mc-title">📈 K 線與趨勢方向</div>
                <div class="mc-status">{{ macdAnalysis.trendCheck.status }}</div>
                <div class="mc-detail">{{ macdAnalysis.trendCheck.detail }}</div>
              </div>
              <div class="mc-item" :class="'mp-' + macdAnalysis.volumeCheck.tone">
                <div class="mc-title">📊 成交量變化</div>
                <div class="mc-status">{{ macdAnalysis.volumeCheck.status }}</div>
                <div class="mc-detail">{{ macdAnalysis.volumeCheck.detail }}</div>
              </div>
              <div class="mc-item" :class="'mp-' + macdAnalysis.srCheck.tone">
                <div class="mc-title">🧱 支撐與壓力位置</div>
                <div class="mc-status">{{ macdAnalysis.srCheck.status }}</div>
                <div class="mc-detail">{{ macdAnalysis.srCheck.detail }}</div>
              </div>
            </div>
          </div>

          <!-- 📌 MACD 操作口訣即時對照 -->
          <div class="macd-mantra-box">
            <div class="sub-section-label">📌 MACD 操作口訣對照（自動高亮目前符合項目）</div>
            <div class="mantra-grid">
              <div
                v-for="m in macdAnalysis.mantras"
                :key="m.id"
                class="mantra-pill"
                :class="[m.active ? 'mantra-active mact-' + m.tone : 'mantra-idle']"
              >
                <span class="mantra-dot">{{ m.active ? '●' : '○' }}</span>
                <span>{{ m.text }}</span>
                <span v-if="m.active" class="mantra-now">目前符合</span>
              </div>
            </div>
          </div>
        </template>
        <div v-else class="no-data-hint">
          此檔歷史日線資料不足 35 個交易日，暫無法繪製完整 MACD(12,26,9) 走勢。
        </div>
      </div>

      <!-- 2.10 📉 RSI(14) 相對強弱：超買超賣、50 軸交叉、價量背離 -->
      <div v-show="showDim('technical')" class="info-card rsi-card">
        <div class="card-header">
          <div class="river-title-wrap">
            <span class="card-title">📉 RSI(14) 相對強弱指標</span>
            <div v-if="rsiAnalysis" class="mode-switch">
              <button
                v-for="r in [
                  { label: '3個月', days: 60 },
                  { label: '6個月', days: 120 },
                  { label: '1年', days: 240 }
                ]"
                :key="'rr-' + r.days"
                type="button"
                class="ms-btn"
                :class="{ active: rsiRange === r.days }"
                @click="rsiRange = r.days"
              >
                {{ r.label }}
              </button>
            </div>
          </div>
          <span class="card-sub" v-if="rsiAnalysis">
            基準日：<b>{{ rsiAnalysis.date }}</b> · RSI <b :class="changeClass(rsiAnalysis.change)">{{ fmtNum(rsiAnalysis.value) }}</b>
          </span>
          <span class="card-sub" v-else>超買超賣 × 50 軸趨勢 × 價量背離</span>
        </div>

        <div v-if="chartLoading" class="no-data-hint">載入歷史日線並計算 RSI(14) 中…</div>
        <template v-else-if="rsiAnalysis">
          <div class="rsi-banner" :class="'rtone-' + rsiAnalysis.tone">
            <div class="rsi-banner-head">{{ rsiAnalysis.headline }}（{{ rsiAnalysis.zoneLabel }}）</div>
            <div class="rsi-banner-advice">{{ rsiAnalysis.advice }}</div>
          </div>

          <div class="kv-grid rsi-kv-grid">
            <div class="kv-item">
              <span>RSI 數值</span>
              <b>{{ fmtNum(rsiAnalysis.value) }}<small v-if="rsiAnalysis.change !== null" :class="changeClass(rsiAnalysis.change)"> {{ rsiAnalysis.change >= 0 ? '+' : '' }}{{ fmtNum(rsiAnalysis.change) }}</small></b>
            </div>
            <div class="kv-item">
              <span>50 軸近期交叉</span>
              <b v-if="rsiAnalysis.lastCross" :class="rsiAnalysis.lastCross.dir === 'up' ? 'up-text' : 'down-text'">
                {{ rsiAnalysis.lastCross.dir === 'up' ? '上穿 50 轉強' : '下破 50 轉弱' }}（{{ rsiAnalysis.lastCross.date }}）
              </b>
              <b v-else>近 {{ rsiAnalysis.series.length }} 日無交叉</b>
            </div>
            <div class="kv-item">
              <span>價量背離偵測</span>
              <b v-if="rsiAnalysis.divergence" :class="rsiAnalysis.divergence.type === 'top' ? 'down-text' : 'up-text'">{{ rsiAnalysis.divergence.label }}</b>
              <b v-else>無背離</b>
            </div>
          </div>
          <p v-if="rsiAnalysis.divergence" class="rsi-divergence-desc">⚠ {{ rsiAnalysis.divergence.desc }}</p>

          <div v-if="rsiChartSvg" class="macd-chart-wrap">
            <svg class="river-svg rsi-svg" :viewBox="`0 0 ${rsiChartSvg.W} ${rsiChartSvg.H}`" role="img" aria-label="RSI(14) 走勢圖">
              <rect :x="rsiChartSvg.L" :y="rsiChartSvg.T" :width="rsiChartSvg.W - rsiChartSvg.L - rsiChartSvg.R" :height="rsiChartSvg.y70 - rsiChartSvg.T" class="rsi-zone-hi" />
              <rect :x="rsiChartSvg.L" :y="rsiChartSvg.y30" :width="rsiChartSvg.W - rsiChartSvg.L - rsiChartSvg.R" :height="rsiChartSvg.B - rsiChartSvg.y30" class="rsi-zone-lo" />
              <line :x1="rsiChartSvg.L" :x2="rsiChartSvg.W - rsiChartSvg.R" :y1="rsiChartSvg.y70" :y2="rsiChartSvg.y70" class="rsi-line-70" />
              <line :x1="rsiChartSvg.L" :x2="rsiChartSvg.W - rsiChartSvg.R" :y1="rsiChartSvg.y50" :y2="rsiChartSvg.y50" class="svg-grid" />
              <line :x1="rsiChartSvg.L" :x2="rsiChartSvg.W - rsiChartSvg.R" :y1="rsiChartSvg.y30" :y2="rsiChartSvg.y30" class="rsi-line-30" />
              <text :x="rsiChartSvg.L - 8" :y="rsiChartSvg.y70 + 4" text-anchor="end" class="svg-tick">70</text>
              <text :x="rsiChartSvg.L - 8" :y="rsiChartSvg.y50 + 4" text-anchor="end" class="svg-tick">50</text>
              <text :x="rsiChartSvg.L - 8" :y="rsiChartSvg.y30 + 4" text-anchor="end" class="svg-tick">30</text>
              <line :x1="rsiChartSvg.L" :x2="rsiChartSvg.W - rsiChartSvg.R" :y1="rsiChartSvg.B" :y2="rsiChartSvg.B" class="svg-axis" />
              <text :x="rsiChartSvg.L + 6" :y="rsiChartSvg.T + 11" class="svg-panel-tag">RSI(14)</text>
              <path :d="rsiChartSvg.path" class="rsi-line" />
              <circle v-if="rsiChartSvg.lastY !== null" :cx="rsiChartSvg.lastX" :cy="rsiChartSvg.lastY" r="3.5" class="rsi-dot" />
              <text v-for="(t, i) in rsiChartSvg.xTicks" :key="'rx-' + i" :x="t.x" y="192" text-anchor="middle" class="svg-tick">{{ t.label }}</text>
            </svg>
          </div>

          <p class="stock-note">RSI 採 Wilder 平滑法計算，依本站日線收盤價（還原權息）推算，僅作動能與超買超賣參考；RSI 在強勢股中可長時間停留在 70 以上，不宜單獨作為賣出依據。</p>
        </template>
        <div v-else class="no-data-hint">
          此檔歷史日線資料不足 16 個交易日，暫無法計算 RSI(14)。
        </div>
      </div>

      <!-- 2.11 🧪 策略回測實驗室：自選策略與停損停利，用本站日線即時回測 -->
      <div v-show="showDim('technical')" class="info-card bt-card">
        <div class="card-header">
          <div class="river-title-wrap">
            <span class="card-title">🧪 策略回測實驗室</span>
            <span class="card-sub" v-if="backtestResult">
              期間：<b>{{ backtestResult.startDate }}</b> ~ <b>{{ backtestResult.endDate }}</b> · 調整策略或參數即時重算
            </span>
            <span class="card-sub" v-else>選策略 × 停損停利 × 資金曲線 × 逐筆交易</span>
          </div>
        </div>

        <div class="bt-controls">
          <div class="mode-switch">
            <button
              v-for="s in btStrategies"
              :key="'bts-' + s.key"
              type="button"
              class="ms-btn"
              :class="{ active: btStrategy === s.key }"
              @click="btStrategy = s.key"
            >{{ s.label }}</button>
          </div>
          <label class="bt-param">
            停損
            <input v-model.number="btStopLoss" type="number" min="0" max="50" step="1" class="bt-input" aria-label="停損百分比" /> %
          </label>
          <label class="bt-param">
            停利
            <input v-model.number="btTakeProfit" type="number" min="0" max="500" step="5" class="bt-input" aria-label="停利百分比" /> %
          </label>
          <span class="bt-param-hint">0 = 不啟用，僅依策略訊號出場</span>
        </div>
        <p class="bt-strategy-desc">{{ btStrategyDesc }}</p>

        <div v-if="chartLoading" class="no-data-hint">載入歷史日線並執行回測中…</div>
        <template v-else-if="backtestResult">
          <div class="kv-grid bt-kpi-grid">
            <div class="kv-item"><span>策略總報酬</span><b :class="changeClass(backtestResult.metrics.totalReturn)">{{ fmtSignedPct(backtestResult.metrics.totalReturn) }}</b></div>
            <div class="kv-item"><span>年化報酬 (CAGR)</span><b :class="changeClass(backtestResult.metrics.cagr)">{{ fmtSignedPct(backtestResult.metrics.cagr) }}</b></div>
            <div class="kv-item"><span>勝率（已平倉 {{ backtestResult.metrics.tradeCount }} 筆）</span><b>{{ fmtPct(backtestResult.metrics.winRate) }}</b></div>
            <div class="kv-item"><span>盈虧比</span><b>{{ backtestResult.metrics.profitFactor === null ? '-' : fmtNum(backtestResult.metrics.profitFactor) }}</b></div>
            <div class="kv-item"><span>最大回撤 (MDD)</span><b class="down-text">{{ fmtPct(backtestResult.metrics.mdd) }}</b></div>
            <div class="kv-item"><span>買進持有同期報酬</span><b :class="changeClass(backtestResult.metrics.buyHoldReturn)">{{ fmtSignedPct(backtestResult.metrics.buyHoldReturn) }}</b></div>
            <div v-if="backtestResult.benchmark" class="kv-item"><span>大盤 0050 同期報酬</span><b :class="changeClass(backtestResult.metrics.benchmarkReturn)">{{ fmtSignedPct(backtestResult.metrics.benchmarkReturn) }}</b></div>
          </div>

          <div v-if="backtestSvg" class="macd-chart-wrap">
            <svg class="river-svg bt-svg" :viewBox="`0 0 ${backtestSvg.W} ${backtestSvg.H}`" role="img" aria-label="策略資金曲線與買進持有比較圖">
              <g v-for="(t, i) in backtestSvg.yTicks" :key="'bty-' + i">
                <line :x1="backtestSvg.L" :x2="backtestSvg.W - backtestSvg.R" :y1="t.y" :y2="t.y" class="svg-grid" />
                <text :x="backtestSvg.L - 8" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}</text>
              </g>
              <line :x1="backtestSvg.L" :x2="backtestSvg.W - backtestSvg.R" :y1="backtestSvg.baseY" :y2="backtestSvg.baseY" class="svg-zero-axis" />
              <path :d="backtestSvg.buyHoldPath" class="bt-buyhold-line" />
              <path v-if="backtestSvg.benchmarkPath" :d="backtestSvg.benchmarkPath" class="bt-bench-line" />
              <path :d="backtestSvg.equityPath" class="bt-equity-line" />
              <g v-for="(m, i) in backtestSvg.markers" :key="'btm-' + i">
                <circle :cx="m.x" :cy="m.y" r="3" :fill="m.type === 'buy' ? '#dc2626' : '#059669'" stroke="#fff" stroke-width="1">
                  <title>{{ m.type === 'buy' ? '買進' : '賣出' }}</title>
                </circle>
              </g>
              <line :x1="backtestSvg.L" :x2="backtestSvg.W - backtestSvg.R" :y1="backtestSvg.B" :y2="backtestSvg.B" class="svg-axis" />
              <text :x="backtestSvg.L + 6" :y="backtestSvg.T + 11" class="svg-panel-tag">資金曲線（期初 = 0%）</text>
              <text v-for="(t, i) in backtestSvg.xTicks" :key="'btx-' + i" :x="t.x" y="250" text-anchor="middle" class="svg-tick">{{ t.label }}</text>
            </svg>
            <div class="river-legend">
              <span><i class="line-swatch bt-equity-sw"></i>{{ backtestResult.strategyLabel }}（含成本）</span>
              <span><i class="line-swatch bt-buyhold-sw"></i>買進持有（未計成本）</span>
              <span v-if="backtestSvg.benchmarkPath"><i class="line-swatch bt-bench-sw"></i>大盤 0050（基準）</span>
              <span><i class="bt-dot bt-dot-buy"></i>買進</span>
              <span><i class="bt-dot bt-dot-sell"></i>賣出</span>
            </div>
          </div>

          <details class="fold-panel fund-fold">
            <summary class="fold-summary">
              <span>📜 逐筆交易明細</span>
              <span class="fold-hint">共 {{ backtestResult.trades.length }} 筆 · 曝險 {{ fmtPct(backtestResult.metrics.exposure) }}</span>
            </summary>
            <div class="fold-body">
              <div class="pe-bands-table-wrap">
                <table class="mini-table">
                  <thead>
                    <tr>
                      <th>#</th><th>進場日</th><th>進場價</th><th>出場日</th><th>出場價</th><th>報酬（含成本）</th><th>持有日</th><th>出場原因</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr v-for="(t, ti) in backtestResult.trades" :key="'btt-' + ti">
                      <td class="num-bold">{{ ti + 1 }}</td>
                      <td>{{ t.entryDate }}</td>
                      <td>{{ fmtNum(t.entryPrice) }}</td>
                      <td>{{ t.exitDate || '—' }}</td>
                      <td>{{ fmtNum(t.exitPrice) }}</td>
                      <td :class="changeClass(t.retPct)">{{ fmtSignedPct(t.retPct) }}</td>
                      <td>{{ t.days }}</td>
                      <td>{{ t.reason }}</td>
                    </tr>
                  </tbody>
                </table>
              </div>
            </div>
          </details>

          <div class="bt-compare-box">
            <div class="tr-header">
              <span class="sub-section-label">🔀 多檔同策略比較</span>
              <span class="badge neutral-badge">{{ backtestResult.strategyLabel }} · 停損 {{ backtestResult.stopLossPct }}% / 停利 {{ backtestResult.takeProfitPct }}%</span>
            </div>
            <div class="bt-compare-controls">
              <select v-model="btComparePick" class="stock-select bt-compare-select" aria-label="選擇比較個股">
                <option value="">-- 選擇個股 --</option>
                <option v-for="s in stocks" :key="'bcp-' + s.code" :value="s.code">{{ s.code }} {{ s.name }}</option>
              </select>
              <button type="button" class="ms-btn" :disabled="!btComparePick || btCompareCodes.length >= 5" @click="addBtCompare">＋ 加入比較（上限 5 檔）</button>
              <button
                v-for="c in btCompareCodes"
                :key="'bcc-' + c"
                type="button"
                class="fr-chip"
                @click="removeBtCompare(c)"
                :title="`移除 ${c}`"
              >{{ c }} {{ stockNameOf(c) }} <span class="fr-x">✕</span></button>
              <span v-if="btCompareLoading" class="bt-param-hint">載入比較個股日線中…</span>
            </div>
            <div v-if="btComparisons.length > 1" class="pe-bands-table-wrap">
              <table class="mini-table">
                <thead>
                  <tr><th>排名</th><th>個股</th><th>策略總報酬</th><th>年化 (CAGR)</th><th>勝率</th><th>最大回撤</th><th>交易筆數</th></tr>
                </thead>
                <tbody>
                  <tr v-for="(row, ri) in btComparisons" :key="'bcr-' + row.code">
                    <td class="num-bold">{{ ri + 1 }}</td>
                    <td class="row-label">
                      <button v-if="!row.isCurrent" type="button" class="stock-link" @click="selectStock(row.code)">{{ row.code }} {{ row.name }}</button>
                      <span v-else>{{ row.code }} {{ row.name }} <span class="latest-q-tag">本股</span></span>
                    </td>
                    <td v-if="row.loading">載入中…</td>
                    <td v-else-if="row.missing">—</td>
                    <template v-else>
                      <td :class="changeClass(row.totalReturn)">{{ fmtSignedPct(row.totalReturn) }}</td>
                      <td :class="changeClass(row.cagr)">{{ fmtSignedPct(row.cagr) }}</td>
                      <td>{{ fmtPct(row.winRate) }}</td>
                      <td class="down-text">{{ fmtPct(row.mdd) }}</td>
                      <td>{{ row.tradeCount }}</td>
                    </template>
                  </tr>
                </tbody>
              </table>
            </div>
            <p v-else class="bt-param-hint">加入個股後，會用與上方相同的策略與停損停利參數在該股日線上回測，並依總報酬排序；點個股名稱可切換到該股。</p>
          </div>

          <p class="stock-note">回測規則：訊號收盤判定、次日開盤執行；全倉進出；成本 = 手續費 0.1425%×6 折（雙邊）＋ 證交稅 0.3%（賣出）；資料為還原權息日線。買進持有與 0050 基準自策略可交易起日計算、未計成本。過去績效不代表未來，僅供策略研究。</p>
        </template>
        <div v-else class="no-data-hint">
          此檔歷史日線資料不足（需約 45 個交易日以上），暫無法執行回測。
        </div>
      </div>

      <!-- 3. 價量均線 + TDCC 籌碼 雙欄卡片 -->
      <div v-show="showDim('technical') || showDim('chip')" class="grid-2" :class="{ 'single-col': dimFilter !== 'all' }">
        <!-- 價量多週期均線與技術時機 -->
        <div v-show="showDim('technical')" class="info-card">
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
        <div v-show="showDim('chip')" class="info-card">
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
            <div class="kv-item"><span>千張大戶人數</span><b>{{ fmtInt(currentStock.chips?.holders1000 ?? tdccTrend?.rowsDesc?.[0]?.holders1000) }} 人</b></div>
            <div class="kv-item"><span>外資持股比例</span><b>{{ fmtPct(currentStock.chips?.foreignPct) }}</b></div>
            <div class="kv-item full"><span>主力籌碼特徵</span><b>{{ currentStock.chips?.features || '-' }}</b></div>
          </div>

          <!-- 近 2 個月（8~9 週）TDCC 大戶 vs 散戶趨勢圖與明細表 -->
          <div v-if="tdccTrend && tdccTrend.dates.length" class="tdcc-5w-wrap">
            <div class="tdcc-trend-header">
              <span class="sub-section-label">📈 近 2 個月集保大戶趨勢（{{ tdccTrend.dates.length }} 週）</span>
              <span v-if="tdccTrend.signalLabel" class="tdcc-sig-badge" :class="tdccTrend.signalClass">{{ tdccTrend.signalLabel }}</span>
            </div>

            <template v-if="tdccTrend.dates.length >= 2">
              <div class="tdcc-delta-row">
                <span>千張大戶：<b :class="changeClass(tdccTrend.deltaOver1000)">{{ fmtSignedPct(tdccTrend.deltaOver1000) }}</b></span>
                <span>散戶(&lt;100張)：<b :class="changeClass(-(tdccTrend.deltaUnder100 || 0))">{{ fmtSignedPct(tdccTrend.deltaUnder100) }}</b></span>
                <span>千張人數：<b :class="changeClass(tdccTrend.deltaHolders1000)">{{ tdccTrend.deltaHolders1000 > 0 ? '+' : '' }}{{ tdccTrend.deltaHolders1000 ?? '-' }} 人</b></span>
              </div>

              <svg class="tdcc-svg" viewBox="0 0 520 150" role="img" aria-label="近 2 個月集保大戶與散戶趨勢圖">
                <line x1="42" x2="478" y1="22" y2="22" class="svg-grid" />
                <line x1="42" x2="478" y1="70" y2="70" class="svg-grid" />
                <line x1="42" x2="478" y1="118" y2="118" class="svg-grid" />
                <text x="36" y="25" text-anchor="end" class="svg-tick tdcc-big-txt">{{ tdccTrend.bigMax }}%</text>
                <text x="36" y="121" text-anchor="end" class="svg-tick tdcc-big-txt">{{ tdccTrend.bigMin }}%</text>
                <text x="484" y="25" text-anchor="start" class="svg-tick tdcc-ret-txt">{{ tdccTrend.retMax }}%</text>
                <text x="484" y="121" text-anchor="start" class="svg-tick tdcc-ret-txt">{{ tdccTrend.retMin }}%</text>
                <path :d="tdccTrend.bigPath" class="tdcc-big-line" />
                <path :d="tdccTrend.retPath" class="tdcc-ret-line" />
                <g v-for="pt in tdccTrend.points" :key="'tp-' + pt.date">
                  <circle :cx="pt.x" :cy="pt.yBig" r="3.5" fill="#ef4444">
                    <title>{{ pt.dateLabel }} 千張大戶: {{ pt.over1000 }}% ({{ pt.holders1000 }}人)</title>
                  </circle>
                  <circle :cx="pt.x" :cy="pt.yRet" r="3" fill="#64748b">
                    <title>{{ pt.dateLabel }} 散戶(&lt;100張): {{ pt.under100 }}%</title>
                  </circle>
                </g>
                <text v-for="xt in tdccTrend.xLabels" :key="'tx-' + xt.label" :x="xt.x" y="140" text-anchor="middle" class="svg-tick">{{ xt.label }}</text>
              </svg>
              <div class="tdcc-legend">
                <span><i class="dot dot-big"></i>千張大戶% (左軸)</span>
                <span><i class="dot dot-retail"></i>100張以下散戶% (右軸)</span>
              </div>
            </template>

            <div v-else class="tdcc-hint-box">
              目前本機累積 1 週快照（{{ fmtDate(tdccTrend.dates[0]) }}）。執行 <code>python python/Stock_GVI_Unified.py</code>（或待每週六 GitHub Actions 排程執行）將自動從神秘金字塔補齊近 2 個月（9 週）歷史，立即顯示雙折線趨勢圖！
            </div>

            <div class="tdcc-table-mode-bar" v-if="tdccTrend.dates.length >= 2">
              <div class="mode-switch">
                <button type="button" class="ms-btn" :class="{ active: tdccTableMode === 'pct' }" @click="tdccTableMode = 'pct'">持股比重%</button>
                <button type="button" class="ms-btn" :class="{ active: tdccTableMode === 'delta' }" @click="tdccTableMode = 'delta'">比重增減%</button>
              </div>
              <span class="card-sub">{{ tdccTableMode === 'delta' ? '對比最新一週變化（紅增綠減）' : '各週結算持股分佈' }}</span>
            </div>

            <div class="tdcc-table-scroll">
              <table v-if="tdccTableMode === 'pct' || !tdccTrend.weeklyDeltas.length" class="mini-table">
                <thead>
                  <tr>
                    <th>結算日</th>
                    <th>&lt;100張%</th>
                    <th>100-1000張%</th>
                    <th>&gt;1000張%</th>
                    <th>千張人數</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="row in tdccTrend.rowsDesc" :key="'tr-' + row.date">
                    <td>{{ row.dateLabel }}</td>
                    <td>{{ row.under100 }}%</td>
                    <td>{{ row.mid100_1000 }}%</td>
                    <td class="num-bold">{{ row.over1000 }}%</td>
                    <td>{{ row.holders1000 }}</td>
                  </tr>
                </tbody>
              </table>

              <table v-else class="mini-table">
                <thead>
                  <tr>
                    <th>週期間</th>
                    <th>1000張以上增減</th>
                    <th>100張以下散戶增減</th>
                    <th>千張人數增減</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="d in tdccTrend.weeklyDeltas" :key="'td-' + d.label">
                    <td class="row-label">{{ d.label }}</td>
                    <td class="num-bold" :class="changeClass(d.deltaOver1000)">{{ fmtSignedPct(d.deltaOver1000, 2) }}</td>
                    <td :class="changeClass(-d.deltaUnder100)">{{ fmtSignedPct(d.deltaUnder100, 2) }}</td>
                    <td :class="changeClass(d.deltaHolders)">{{ d.deltaHolders > 0 ? '+' : '' }}{{ d.deltaHolders }}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>

      <!-- 0. GVI 評等：三好一公道、CS 選股、三因子評分（資料來源 Stock_GVI_ThreeFactor.csv） -->
      <div v-show="showDim('gvi')" class="info-card gvi-card">
        <div class="card-header">
          <span class="card-title">🏆 GVI 評等（三好一公道 · CS · 三因子）</span>
          <span class="card-sub">
            <template v-if="gviRankInfo">三因子排名 <b>{{ gviRankInfo.rank }}</b> / {{ gviRankInfo.total }}</template>
            <template v-else>三因子評分：-</template>
          </span>
        </div>

        <div v-if="gviSummary" class="gvi-highlight" :class="'ghl-' + gviSummary.tone">
          <div class="ghl-chips">
            <span class="ghl-chip">三好一公道 <b>{{ gviSummary.goodGrade }}</b> · {{ gviSummary.goodPass }}/{{ gviSummary.goodTotal }} 達標</span>
            <span class="ghl-chip">CS <b>{{ gviSummary.csGrade }}</b> · {{ gviSummary.csPass }}/{{ gviSummary.csTotal }} 達標</span>
            <span class="ghl-chip" :class="gviSummary.quality ? 'ghl-yes' : 'ghl-no'">
              {{ gviSummary.quality ? '✓ 通過品質篩選' : '✗ 未通過品質篩選' }}
            </span>
          </div>
          <div v-if="gviSummary.exclude" class="ghl-warn">⚠ 排除原因：{{ gviSummary.exclude }}</div>
          <div v-if="gviSummary.failed.length" class="ghl-failed">
            <span>未達標條件：</span>
            <b v-for="f in gviSummary.failed" :key="'gf-' + f" class="ghl-fail-tag">{{ f }}</b>
          </div>
          <div v-else class="ghl-allpass">三好一公道與 CS 條件全數達標</div>
        </div>

        <div v-if="!gviRow" class="chipsync-empty">此個股不在 GVI 三因子名單中（可能為上櫃或資料不足），請至全市場頁面查看。</div>

        <template v-else>
          <div class="gvi-grid">
            <div class="gvi-block">
              <div class="gvi-block-head">
                <span class="sub-section-label">三好一公道</span>
                <b class="gvi-score">{{ gviRow['三好一公道分數'] || '-' }}</b>
                <span class="badge good-badge">{{ gviRow['三好一公道評等'] || '-' }}</span>
              </div>
              <ul class="gvi-list">
                <li v-for="it in gviGoodItems" :key="it.label" :class="it.ok ? 'pass' : 'fail'">
                  <span>{{ it.label }}</span><b>{{ it.val }}</b>
                </li>
              </ul>
            </div>

            <div class="gvi-block">
              <div class="gvi-block-head">
                <span class="sub-section-label">CS 選股</span>
                <b class="gvi-score">{{ gviRow['CS_總得分'] || '-' }}</b>
                <span class="badge neutral-badge">{{ gviRow['CS選股評等'] || '-' }}</span>
              </div>
              <ul class="gvi-list">
                <li v-for="it in gviCsItems" :key="it.label" :class="it.ok ? 'pass' : 'fail'">
                  <span>{{ it.label }}</span><b>{{ it.ok ? 'Pass' : 'Fail' }}</b>
                </li>
              </ul>
            </div>

            <div class="gvi-block">
              <div class="gvi-block-head">
                <span class="sub-section-label">三因子與品質篩選</span>
                <b class="gvi-score">{{ gviNum(gviRow['三因子評分'], 2) }}</b>
                <span class="badge" :class="gviRow['通過品質篩選'] === 'True' ? 'fv5-badge' : 'warn-badge'">
                  {{ gviRow['通過品質篩選'] === 'True' ? '通過品質篩選' : '未通過品質篩選' }}
                </span>
              </div>
              <ul class="gvi-list">
                <li class="neutral"><span>GVI 指標</span><b>{{ gviNum(gviRow['GVI指標'], 2) }}</b></li>
                <li class="neutral"><span>ROE / 淨值比</span><b>{{ gviNum(gviRow['ROE'], 2) }}% / {{ gviNum(gviRow['淨值比'], 2) }}</b></li>
                <li class="neutral"><span>20 日報酬率</span><b>{{ gviPct(gviRow['20日報酬率']) }}</b></li>
                <li class="neutral"><span>量能訊號</span><b>{{ gviRow['量能訊號'] || '-' }}（{{ gviNum(gviRow['量能倍數'], 2) }}x）</b></li>
                <li class="neutral"><span>排除原因</span><b>{{ gviRow['排除原因'] || '無' }}</b></li>
              </ul>
            </div>

            <div class="gvi-block">
              <div class="gvi-block-head">
                <span class="sub-section-label">五大守則與回測持股</span>
              </div>
              <ul class="gvi-list">
                <li class="neutral"><span>五大守則建議</span><b>{{ currentStock.technical?.fiveRules || gviRow['五大守則建議'] || '-' }}</b></li>
                <li class="neutral"><span>回測持股狀態</span><b>{{ currentStock.backtest?.status || '-' }}</b></li>
                <li class="neutral"><span>進場日期</span><b>{{ currentStock.backtest?.entryDate || '-' }}</b></li>
                <li class="neutral"><span>當前損益</span><b :class="changeClass(currentStock.backtest?.currentPnl)">{{ fmtSignedPct(currentStock.backtest?.currentPnl) }}</b></li>
              </ul>
            </div>
          </div>
        </template>

        <div class="gvi-links">
          <a :href="gviLink('Stock_GVI_ThreeFactor')">📊 三因子全市場表</a>
          <a :href="gviLink('Stock_GVI_Backtest')">📈 GVI 回測報告</a>
          <a :href="gviLink('Stock_GVI_Radar')">🎯 台股全覽雷達</a>
        </div>
      </div>

      <!-- 4. 財報體質、6 大獲利能力與同業 PK 比較 -->
      <div v-show="showDim('fundamental')" class="info-card">
        <div class="card-header">
          <span class="card-title">📊 財報六大獲利能力、現金流與同業 PK</span>
          <span class="card-sub">財務健康評分：<b>{{ fmtNum(currentStock.scores?.financialHealthScore) }}</b> / 100 · CS 評等：<b>{{ currentStock.scores?.csGrade || '-' }}</b></span>
        </div>

        <!-- 💎 價值五條件檢核（長期獲利 + 高殖利率 + 穩定配發 + 經常性收入 + 低本益比） -->
        <div v-if="currentStock.fiveValue" class="fv-card-box">
          <div class="tr-header">
            <span class="sub-section-label">💎 價值五條件檢核</span>
            <span class="badge" :class="currentStock.fiveValue.passedCount === 5 ? 'fv5-badge' : (currentStock.fiveValue.passedCount >= 4 ? 'good-badge' : 'neutral-badge')">
              {{ currentStock.fiveValue.passedCount }} / 5 符合<template v-if="currentStock.fiveValue.cond5Pe10"> · ★PE≤10超便宜</template>
            </span>
          </div>
          <div class="fv-grid">
            <div class="fv-pill" :class="currentStock.fiveValue.cond1ProfitUp ? 'fv-pass' : 'fv-fail'">
              <span class="fv-t">① 近2~3年淨利連增 {{ currentStock.fiveValue.cond1ProfitUp ? '✅' : '—' }}</span>
              <b class="fv-v">{{ currentStock.fiveValue.cond1ProfitUp ? `${currentStock.fiveValue.cond1Years}年連增` : '未達連增' }}</b>
              <span class="fv-sub" v-if="currentStock.fiveValue.netIncomeTrend?.length">
                {{ currentStock.fiveValue.netIncomeTrend.map(n => `${n.year}:${n.netIncomeBillion}億`).join(' / ') }}
              </span>
            </div>
            <div class="fv-pill" :class="currentStock.fiveValue.cond2Yield3 ? 'fv-pass' : 'fv-fail'">
              <span class="fv-t">② 殖利率 ≥ 3% {{ currentStock.fiveValue.cond2Yield3 ? '✅' : '—' }}</span>
              <b class="fv-v">{{ fmtPct(currentStock.fiveValue.dividendYieldPct) }}</b>
              <span class="fv-sub">現金殖利率門檻</span>
            </div>
            <div class="fv-pill" :class="currentStock.fiveValue.cond3Payout30 ? 'fv-pass' : 'fv-fail'">
              <span class="fv-t">③ 配發率 ≥ 30% {{ currentStock.fiveValue.cond3Payout30 ? '✅' : '—' }}</span>
              <b class="fv-v">{{ fmtPct(currentStock.fiveValue.payoutRatioPct) }}</b>
              <span class="fv-sub">現金股利 / EPS</span>
            </div>
            <div class="fv-pill" :class="currentStock.fiveValue.cond4Recurring ? 'fv-pass' : 'fv-fail'">
              <span class="fv-t">④ 經常性收入體質 {{ currentStock.fiveValue.cond4Recurring ? '✅' : '—' }}</span>
              <b class="fv-v">{{ currentStock.fiveValue.cond4Recurring ? '符合' : '偏波動' }}</b>
              <span class="fv-sub">{{ currentStock.fiveValue.recurringNote }}</span>
            </div>
            <div class="fv-pill" :class="currentStock.fiveValue.cond5Pe15 ? 'fv-pass' : 'fv-fail'">
              <span class="fv-t">⑤ 本益比 ≤ 15倍 {{ currentStock.fiveValue.cond5Pe15 ? '✅' : '—' }}</span>
              <b class="fv-v">{{ fmtNum(currentStock.fiveValue.pe) }}x</b>
              <span class="fv-sub">{{ currentStock.fiveValue.cond5Pe10 ? '★ ≤10倍 優先低估區' : (currentStock.fiveValue.cond5Pe15 ? '符合 ≤15倍' : '高於 15倍') }}</span>
            </div>
          </div>
        </div>

        <div class="gates-row">
          <span class="gate-pill" :class="passClass(currentStock.scores?.l1Profit)">L1 獲利能力：{{ currentStock.scores?.l1Profit || '-' }}</span>
          <span class="gate-pill" :class="passClass(currentStock.scores?.l2Safety)">L2 財務安全：{{ currentStock.scores?.l2Safety || '-' }}</span>
          <span class="gate-pill" :class="passClass(currentStock.scores?.l3Growth)">L3 成長動能：{{ currentStock.scores?.l3Growth || '-' }}</span>
          <span class="gate-pill neutral-gate">四關卡總評：{{ currentStock.scores?.fourLevelsStatus || '-' }}</span>
        </div>

        <!-- 6 大獲利能力重點卡 -->
        <div class="profit6-grid">
          <div class="profit6-card">
            <div class="p6-title">1️⃣ 營業毛利率</div>
            <div class="p6-val">{{ fmtPct(currentStock.financials?.grossMargin) }}</div>
            <div class="p6-desc">越高代表成本越低、產品具競爭優勢</div>
          </div>
          <div class="profit6-card">
            <div class="p6-title">2️⃣ 營業利益率</div>
            <div class="p6-val">{{ fmtPct(currentStock.financials?.opMargin) }}</div>
            <div class="p6-desc">反應企業本業經營獲利能力</div>
          </div>
          <div class="profit6-card">
            <div class="p6-title">3️⃣ 業外損益 / 佔比</div>
            <div class="p6-val">
              <template v-if="currentStock.financials?.nonOpMargin !== null && currentStock.financials?.nonOpMargin !== undefined">
                {{ fmtPct(currentStock.financials?.nonOpMargin) }}
              </template>
              <template v-else>
                {{ fmtPct(currentStock.financials?.nonOpRatio) }}
              </template>
            </div>
            <div class="p6-desc">本業佔比 {{ fmtPct(currentStock.financials?.coreRatio) }}（業外越低越專注本業）</div>
            <div v-if="(currentStock.financials?.nonOpMargin ?? currentStock.financials?.nonOpRatio) < 0" class="p6-desc warn-text">⚠ 業外虧損：業外為負，代表業外吃掉部分獲利</div>
          </div>
          <div class="profit6-card">
            <div class="p6-title">4️⃣ 稅後淨利率</div>
            <div class="p6-val">{{ fmtPct(currentStock.financials?.netMargin) }}</div>
            <div class="p6-desc">最終實際獲利，宜與毛利/營益率比對</div>
          </div>
          <div class="profit6-card">
            <div class="p6-title">5️⃣ 資產報酬率 (ROA)</div>
            <div class="p6-val">{{ fmtPct(currentStock.financials?.roa) }}</div>
            <div class="p6-desc">運用總資產創造獲利的能力</div>
          </div>
          <div class="profit6-card">
            <div class="p6-title">6️⃣ 股東權益報酬率 (ROE)</div>
            <div class="p6-val">{{ fmtPct(currentStock.financials?.roe) }}</div>
            <div class="p6-desc">以股東淨資產創造獲利的能力</div>
          </div>
        </div>

        <!-- 本業獲利透視：營益率、本業佔比與近四季趨勢 -->
        <div v-if="opProfitInfo" v-show="showDim('fundamental')" class="info-card op-profit-card">
          <div class="card-header">
            <span class="card-title">🏭 本業獲利透視</span>
            <span class="card-sub">本業佔稅前比越高，代表獲利越靠本業</span>
          </div>
          <div class="op-kpi-grid">
            <div class="op-kpi"><span>營業利益率</span><b>{{ fmtPct(opProfitInfo.opMargin) }}</b></div>
            <div class="op-kpi"><span>本業佔稅前比</span><b>{{ fmtPct(opProfitInfo.coreRatio) }}</b></div>
            <div class="op-kpi"><span>營益率 較上季</span><b :class="changeClass(opProfitInfo.qoq)">{{ fmtSignedPct(opProfitInfo.qoq) }}</b></div>
            <div class="op-kpi"><span>營益率 較去年同期</span><b :class="changeClass(opProfitInfo.yoy)">{{ fmtSignedPct(opProfitInfo.yoy) }}</b></div>
          </div>
          <div v-if="opProfitInfo.quarters.length" class="op-quarters">
            <div class="op-q-title">近四季獲利結構（營業利益率 = 本業；業外 = 稅前 − 本業）</div>
            <div class="op-q-legend">
              <span><i class="op-sw op-sw-core"></i>本業（營業利益）</span>
              <span><i class="op-sw op-sw-gain"></i>業外收益</span>
              <span><i class="op-sw op-sw-loss"></i>業外虧損</span>
            </div>
            <div v-for="q in opProfitInfo.quarters" :key="q.quarter" class="op-q-row">
              <span class="op-q-label">{{ q.quarter }}</span>
              <div class="op-q-track">
                <div class="op-q-fill op-q-core" :style="{ left: q.core.left + '%', width: q.core.width + '%' }"></div>
                <div
                  v-if="q.nonOp"
                  class="op-q-fill"
                  :class="q.nonOpCls === 'loss' ? 'op-q-loss' : 'op-q-gain'"
                  :style="{ left: q.nonOp.left + '%', width: q.nonOp.width + '%' }"
                ></div>
              </div>
              <span class="op-q-val">
                <b>{{ fmtPct(q.opMargin) }}</b>
                <template v-if="q.hasPretax">
                  <small :class="q.nonOpMargin < 0 ? 'down-text' : 'up-text'">業外 {{ fmtSignedPct(q.nonOpMargin) }}</small>
                </template>
              </span>
            </div>
            <div v-if="!opProfitInfo.quarters.some((q) => q.hasPretax)" class="chipsync-note">
              尚未有稅前淨利的季資料，下次 GVI 資料更新後會顯示業外部分。
            </div>
          </div>
        </div>

        <details class="fold-panel fund-fold">
          <summary class="fold-summary">
            <span>📐 更多財務指標與杜邦分析</span>
            <span class="fold-hint">每股數據、現金流、ROE 拆解</span>
          </summary>
          <div class="fold-body">
        <!-- 其他每股與財務安全指標 -->
        <div class="fin-grid">
          <div class="fin-cell"><span>稅前淨利率</span><b>{{ fmtPct(currentStock.financials?.pretaxMargin) }}</b></div>
          <div class="fin-cell"><span>每股稅後盈餘 (EPS)</span><b>{{ fmtNum(currentStock.valuation?.eps) }} 元</b></div>
          <div class="fin-cell"><span>每股稅前盈餘</span><b>{{ fmtNum(currentStock.financials?.pretaxEps) }} 元</b></div>
          <div class="fin-cell"><span>每股淨值 (BVPS)</span><b>{{ fmtNum(currentStock.financials?.bvps) }} 元</b></div>
          <div class="fin-cell"><span>總資產週轉率</span><b>{{ fmtNum(currentStock.financials?.assetTurnover) }}</b></div>
          <div class="fin-cell"><span>每股營業現金流</span><b>{{ fmtNum(currentStock.financials?.ocfPerShare) }}</b></div>
          <div class="fin-cell"><span>每股自由現金流</span><b>{{ fmtNum(currentStock.financials?.fcfPerShare) }}</b></div>
          <div class="fin-cell"><span>負債比率</span><b>{{ fmtPct(currentStock.financials?.debtRatio) }}</b></div>
          <div class="fin-cell"><span>流動比率</span><b>{{ fmtPct(currentStock.financials?.currentRatio) }}</b></div>
          <div class="fin-cell"><span>現金流量比</span><b>{{ fmtPct(currentStock.financials?.cashFlowRatio) }}</b></div>
        </div>

        <!-- 🔬 杜邦分析三因子拆解（ROE = 稅後淨利率 × 總資產週轉率 × 權益乘數） -->
        <div v-if="dupont" class="dupont-box">
          <div class="tr-header">
            <span class="sub-section-label">🔬 杜邦分析拆解（檢視 ROE 提升來源）</span>
            <span class="badge neutral-badge">{{ dupont.typeLabel }}</span>
          </div>
          <div class="dupont-formula">
            <div class="dp-cell">
              <span class="dp-lbl">稅後淨利率</span>
              <b class="dp-val">{{ fmtPct(dupont.netMargin) }}</b>
              <span class="dp-hint">獲利能力</span>
            </div>
            <span class="dp-op">×</span>
            <div class="dp-cell">
              <span class="dp-lbl">總資產週轉率</span>
              <b class="dp-val">{{ dupont.assetTurnover !== null ? fmtNum(dupont.assetTurnover) : '-' }}</b>
              <span class="dp-hint">營運效率</span>
            </div>
            <span class="dp-op">×</span>
            <div class="dp-cell">
              <span class="dp-lbl">權益乘數</span>
              <b class="dp-val">{{ dupont.equityMultiplier !== null ? fmtNum(dupont.equityMultiplier) : '-' }}</b>
              <span class="dp-hint">財務槓桿</span>
            </div>
            <span class="dp-op">≈</span>
            <div class="dp-cell dp-result">
              <span class="dp-lbl">ROE</span>
              <b class="dp-val">{{ fmtPct(dupont.roe) }}</b>
              <span class="dp-hint">股東權益報酬</span>
            </div>
          </div>
        </div>

          </div>
        </details>

        <!-- 📈 基本面回升檢視：三率三升 (毛利率 / 營益率 / 淨利率 近 4 季) -->
        <div v-if="currentStock.financials?.threeRates?.quarters?.length" class="three-rates-box">
          <div class="tr-header">
            <span class="sub-section-label">📈 基本面回升檢視：三率趨勢（毛利率 / 營益率 / 淨利率）</span>
            <span
              class="badge"
              :class="currentStock.financials.threeRates.isThreeUp ? 'three-up-badge' : 'neutral-badge'"
            >
              {{ currentStock.financials.threeRates.statusLabel }}
            </span>
          </div>

          <div class="tr-delta-grid">
            <div class="tr-delta-pill">
              <span class="m-label">毛利率 季增 / 年增</span>
              <div class="tr-delta-vals">
                <b :class="changeClass(currentStock.financials.threeRates.qoqDelta?.gross)">QoQ {{ fmtDeltaPt(currentStock.financials.threeRates.qoqDelta?.gross) }}</b>
                <span class="tr-sep">/</span>
                <b :class="changeClass(currentStock.financials.threeRates.yoyDelta?.gross)">YoY {{ fmtDeltaPt(currentStock.financials.threeRates.yoyDelta?.gross) }}</b>
              </div>
            </div>
            <div class="tr-delta-pill">
              <span class="m-label">營益率 季增 / 年增</span>
              <div class="tr-delta-vals">
                <b :class="changeClass(currentStock.financials.threeRates.qoqDelta?.op)">QoQ {{ fmtDeltaPt(currentStock.financials.threeRates.qoqDelta?.op) }}</b>
                <span class="tr-sep">/</span>
                <b :class="changeClass(currentStock.financials.threeRates.yoyDelta?.op)">YoY {{ fmtDeltaPt(currentStock.financials.threeRates.yoyDelta?.op) }}</b>
              </div>
            </div>
            <div class="tr-delta-pill">
              <span class="m-label">淨利率 季增 / 年增</span>
              <div class="tr-delta-vals">
                <b :class="changeClass(currentStock.financials.threeRates.qoqDelta?.net)">QoQ {{ fmtDeltaPt(currentStock.financials.threeRates.qoqDelta?.net) }}</b>
                <span class="tr-sep">/</span>
                <b :class="changeClass(currentStock.financials.threeRates.yoyDelta?.net)">YoY {{ fmtDeltaPt(currentStock.financials.threeRates.yoyDelta?.net) }}</b>
              </div>
            </div>
          </div>

          <div class="pe-bands-table-wrap">
            <table class="mini-table">
              <thead>
                <tr>
                  <th>季度</th>
                  <th>毛利率 (%)</th>
                  <th>營益率 (%)</th>
                  <th>稅後淨利率 (%)</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(q, qi) in currentStock.financials.threeRates.quarters" :key="'trq-' + q.quarter">
                  <td class="row-label">{{ q.quarter }}<span v-if="qi === 0" class="latest-q-tag">最新</span></td>
                  <td :class="{ 'num-bold': qi === 0 }">{{ fmtPct(q.grossMargin) }}</td>
                  <td :class="{ 'num-bold': qi === 0 }">{{ fmtPct(q.opMargin) }}</td>
                  <td :class="{ 'num-bold': qi === 0 }">{{ fmtPct(q.netMargin) }}</td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <details class="fold-panel fund-fold">
          <summary class="fold-summary">
            <span>🏛️ 艾蜜莉 10 條件 ／ 🦅 祖魯法則 14 項</span>
            <span class="fold-hint">體質與成長檢核明細</span>
          </summary>
          <div class="fold-body">
        <!-- 🏛️ 艾蜜莉企業體質 10 大條件檢核（對應書中表 2） -->
        <div v-if="currentStock.emilyCheck" class="emily-box">
          <div class="tr-header">
            <span class="sub-section-label">🏛️ 艾蜜莉企業體質 10 大條件檢核（表 2）</span>
            <span class="badge" :class="currentStock.emilyCheck.grade === '優良' ? 'pass-gate' : (currentStock.emilyCheck.grade === '正常' ? 'good-badge' : 'down-badge')">
              {{ currentStock.emilyCheck.passed }} / {{ currentStock.emilyCheck.checked }} 合格 · {{ currentStock.emilyCheck.grade }}
            </span>
          </div>
          <div class="pe-bands-table-wrap">
            <table class="mini-table emily-table">
              <thead>
                <tr>
                  <th>#</th>
                  <th>評估條件</th>
                  <th>合格標準</th>
                  <th>目前數值 / 說明</th>
                  <th>判定</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="row in currentStock.emilyCheck.items" :key="'em-' + row.no">
                  <td class="num-bold">{{ row.no }}</td>
                  <td class="row-label">{{ row.title }}</td>
                  <td class="em-std">{{ row.std }}</td>
                  <td class="em-val">{{ row.value }}</td>
                  <td>
                    <span v-if="row.state === 'pass'" class="em-tag em-pass">✅ 合格</span>
                    <span v-else-if="row.state === 'fail'" class="em-tag em-fail">❌ 注意</span>
                    <span v-else class="em-tag em-na">— 待補</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

        <!-- 🦅 祖魯法則：小型高成長股 14 項評估 -->
        <div v-if="currentStock.zuluCheck" class="zulu-box">
          <div class="tr-header">
            <span class="sub-section-label">🦅 「祖魯法則」分析評估法（小型高成長股 14 項）</span>
            <span class="badge" :class="currentStock.zuluCheck.grade === '強勢成長' ? 'hot-badge' : (currentStock.zuluCheck.grade === '觀察' ? 'good-badge' : 'neutral-badge')">
              {{ currentStock.zuluCheck.passed }} / {{ currentStock.zuluCheck.checked }} 合格 · {{ currentStock.zuluCheck.grade }}<template v-if="currentStock.zuluCheck.peg !== null"> · PEG {{ currentStock.zuluCheck.peg }}</template>
            </span>
          </div>
          <div class="pe-bands-table-wrap">
            <table class="mini-table emily-table">
              <thead>
                <tr>
                  <th>#</th>
                  <th>評估條件</th>
                  <th>合格標準</th>
                  <th>目前數值 / 說明</th>
                  <th>判定</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="row in currentStock.zuluCheck.items" :key="'zu-' + row.no">
                  <td class="num-bold">{{ row.no }}</td>
                  <td class="row-label">{{ row.title }}</td>
                  <td class="em-std">{{ row.std }}</td>
                  <td class="em-val">{{ row.value }}</td>
                  <td>
                    <span v-if="row.state === 'pass'" class="em-tag em-pass">✅ 合格</span>
                    <span v-else-if="row.state === 'fail'" class="em-tag em-fail">❌ 未達</span>
                    <span v-else class="em-tag em-na">— 待補/質化</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>

          </div>
        </details>

        <details class="fold-panel fund-fold">
          <summary class="fold-summary">
            <span>⚖️ 同業／雙股 PK 比較</span>
            <span class="fold-hint">選擇任一檔進行獲利能力對照</span>
          </summary>
          <div class="fold-body">
        <!-- ⚖️ 同業 / 雙股獲利能力 PK 比較表 -->
        <div v-if="stocks.length > 1" class="pk-section">
          <div class="pk-header">
            <span class="sub-section-label">⚖️ 同業／雙股獲利能力 PK 比較表</span>
            <div class="pk-picker">
              <span class="pk-picker-label">比較對象：</span>
              <select v-model="compareCode" class="pk-select" aria-label="選擇比較個股">
                <option value="">-- 選擇同業或任一檔個股進行 PK --</option>
                <option v-for="peer in compareOptions" :key="'pk-' + peer.code" :value="peer.code">
                  {{ peer.isSamePeer ? '【同業】' : '' }}{{ peer.code }} {{ peer.name }} ({{ peer.industry || peer.sector }})
                </option>
              </select>
            </div>
          </div>

          <div v-if="compareStock" class="pk-table-wrap">
            <table class="mini-table pk-table">
              <thead>
                <tr>
                  <th class="pk-metric-col">獲利能力指標</th>
                  <th>({{ currentStock.code }}) {{ currentStock.name }}</th>
                  <th>({{ compareStock.code }}) {{ compareStock.name }}</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="row in compareRows" :key="row.label">
                  <td class="row-label">{{ row.label }}</td>
                  <td :class="{ 'pk-win': row.winner === 'left' }">
                    {{ row.leftText }} <span v-if="row.winner === 'left'" class="pk-trophy">🏆</span>
                  </td>
                  <td :class="{ 'pk-win': row.winner === 'right' }">
                    {{ row.rightText }} <span v-if="row.winner === 'right'" class="pk-trophy">🏆</span>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
          </div>
        </details>
      </div>

      <!-- 4.5 📅 每月營收趨勢（近 12 個月） -->
      <div v-if="revChartView" v-show="showDim('fundamental')" class="info-card">
        <div class="card-header">
          <span class="card-title">📅 每月營收趨勢（近 12 個月）</span>
          <div class="rev-badges">
            <span v-if="currentStock.monthlyRevenue?.isRecordHigh12m" class="badge hot-badge">🏆 創近 12 月新高</span>
            <span v-if="(currentStock.monthlyRevenue?.streakYoYUp || 0) >= 3" class="badge three-up-badge">
              🔥 營收連 {{ currentStock.monthlyRevenue.streakYoYUp }} 月年增
            </span>
            <span class="card-sub">最新：<b>{{ currentStock.monthlyRevenue?.latestMonth }}</b></span>
          </div>
        </div>

        <div class="val-metrics-grid">
          <div class="metric-pill">
            <span class="m-label">最新月營收 ({{ currentStock.monthlyRevenue?.latestMonth }})</span>
            <span class="m-val">{{ fmtNum(currentStock.monthlyRevenue?.latestRevBillion) }} 億</span>
          </div>
          <div class="metric-pill">
            <span class="m-label">月增率 (MoM)</span>
            <span class="m-val" :class="changeClass(currentStock.monthlyRevenue?.momPct)">
              {{ fmtSignedPct(currentStock.monthlyRevenue?.momPct) }}
            </span>
          </div>
          <div class="metric-pill">
            <span class="m-label">年增率 (YoY)</span>
            <span class="m-val" :class="changeClass(currentStock.monthlyRevenue?.yoyPct)">
              {{ fmtSignedPct(currentStock.monthlyRevenue?.yoyPct) }}
            </span>
          </div>
          <div class="metric-pill">
            <span class="m-label">累計營收年增率</span>
            <span class="m-val" :class="changeClass(currentStock.monthlyRevenue?.cumYoyPct)">
              {{ fmtSignedPct(currentStock.monthlyRevenue?.cumYoyPct) }}
            </span>
          </div>
        </div>

        <!-- 柱狀（月營收）+ 折線（YoY%）SVG 組合圖 -->
        <svg class="rev-svg" viewBox="0 0 920 230" role="img" aria-label="近 12 個月營收與年增率趨勢圖">
          <g v-for="(t, i) in revChartView.yTicks" :key="'rvy-' + i">
            <line x1="60" x2="860" :y1="t.y" :y2="t.y" class="svg-grid" />
            <text x="52" :y="t.y + 4" text-anchor="end" class="svg-tick">{{ t.label }}億</text>
          </g>
          <text x="868" y="24" text-anchor="start" class="svg-tick rev-yoy-lbl">{{ revChartView.yoyMax }}%</text>
          <text x="868" y="192" text-anchor="start" class="svg-tick rev-yoy-lbl">{{ revChartView.yoyMin }}%</text>
          <line v-if="revChartView.zeroY !== null" x1="60" x2="860" :y1="revChartView.zeroY" :y2="revChartView.zeroY" class="rev-zero-line" />

          <g v-for="bar in revChartView.bars" :key="'rvb-' + bar.ym">
            <title>{{ bar.ym }} 月營收 {{ bar.revBillion }} 億 · MoM {{ fmtSignedPct(bar.momPct) }} · YoY {{ fmtSignedPct(bar.yoyPct) }}</title>
            <rect
              :x="bar.x"
              :y="bar.y"
              :width="bar.w"
              :height="bar.h"
              rx="4"
              :fill="bar.isLatest ? '#2563eb' : (bar.yoyPct !== null && bar.yoyPct >= 0 ? 'rgba(59, 130, 246, 0.55)' : 'rgba(148, 163, 184, 0.55)')"
            />
            <text :x="bar.cx" y="212" text-anchor="middle" class="svg-tick">{{ bar.ymShort }}</text>
          </g>

          <path v-if="revChartView.yoyPath" :d="revChartView.yoyPath" class="rev-yoy-line" />
          <g v-for="pt in revChartView.yoyPoints" :key="'rvp-' + pt.ym">
            <circle :cx="pt.cx" :cy="pt.yoyY" r="4" fill="#ea580c" stroke="#fff" stroke-width="1.5">
              <title>{{ pt.ym }} 年增率 YoY: {{ fmtSignedPct(pt.yoyPct) }}</title>
            </circle>
          </g>
        </svg>

        <div class="river-legend">
          <span><i style="background: rgba(59, 130, 246, 0.65);"></i>月營收（億元，左軸）</span>
          <span><i class="line-swatch trail-sw"></i>年增率 YoY%（右軸）</span>
        </div>

        <div class="rev-table-scroll">
          <table class="mini-table">
            <thead>
              <tr>
                <th>月份</th>
                <th>月營收 (億元)</th>
                <th>月增率 MoM (%)</th>
                <th>年增率 YoY (%)</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="(m, mi) in revChartView.rowsDesc" :key="'rvm-' + m.ym">
                <td class="row-label">{{ m.ym }}<span v-if="mi === 0" class="latest-q-tag">最新</span></td>
                <td :class="{ 'num-bold': mi === 0 }">{{ fmtNum(m.revBillion) }}</td>
                <td :class="changeClass(m.momPct)">{{ fmtSignedPct(m.momPct) }}</td>
                <td :class="changeClass(m.yoyPct)" class="num-bold">{{ fmtSignedPct(m.yoyPct) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <!-- 5. 近 5 年股利政策 + 3 年策略回測 -->
      <div v-show="showDim('fundamental') || showDim('technical')" class="grid-2" :class="{ 'single-col': dimFilter !== 'all' }">
        <div v-show="showDim('fundamental')" class="info-card">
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

        <div v-show="showDim('technical')" class="info-card">
          <div class="card-header">
            <span class="card-title">🎯 3 年策略回測對比（三策略並排驗證）</span>
            <span class="card-sub">原策略 vs 動態出場 vs 三線同出 (隔日開盤進出)</span>
          </div>

          <table v-if="currentStock.dynamicBacktest || currentStock.tripleBacktest" class="mini-table bt-compare-table">
            <thead>
              <tr>
                <th>指標</th>
                <th>原策略 (20MA/+35%)</th>
                <th>動態出場 (-10%+60週線)</th>
                <th>三線同出 (破20MA三日)</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td class="row-label">年化報酬率 (CAGR)</td>
                <td :class="changeClass(currentStock.backtest?.cagr)" class="num-bold">{{ fmtSignedPct(currentStock.backtest?.cagr) }}</td>
                <td :class="changeClass(currentStock.dynamicBacktest?.cagr)" class="num-bold">{{ fmtSignedPct(currentStock.dynamicBacktest?.cagr) }}</td>
                <td :class="changeClass(currentStock.tripleBacktest?.cagr)" class="num-bold">{{ fmtSignedPct(currentStock.tripleBacktest?.cagr) }}</td>
              </tr>
              <tr>
                <td class="row-label">累積報酬率</td>
                <td :class="changeClass(currentStock.backtest?.cumReturn)">{{ fmtSignedPct(currentStock.backtest?.cumReturn) }}</td>
                <td :class="changeClass(currentStock.dynamicBacktest?.cumReturn)">{{ fmtSignedPct(currentStock.dynamicBacktest?.cumReturn) }}</td>
                <td :class="changeClass(currentStock.tripleBacktest?.cumReturn)">{{ fmtSignedPct(currentStock.tripleBacktest?.cumReturn) }}</td>
              </tr>
              <tr>
                <td class="row-label">最大回撤 (MDD)</td>
                <td class="down-text">{{ fmtPct(currentStock.backtest?.mdd) }}</td>
                <td class="down-text">{{ fmtPct(currentStock.dynamicBacktest?.mdd) }}</td>
                <td class="down-text">{{ fmtPct(currentStock.tripleBacktest?.mdd) }}</td>
              </tr>
              <tr>
                <td class="row-label">勝率</td>
                <td>{{ fmtPct(currentStock.backtest?.winRate) }}</td>
                <td>—</td>
                <td>{{ fmtPct(currentStock.tripleBacktest?.winRate) }}</td>
              </tr>
            </tbody>
          </table>

          <div class="kv-grid">
            <div class="kv-item"><span>買進持有報酬</span><b>{{ fmtSignedPct(currentStock.backtest?.buyHoldReturn) }}</b></div>
            <div class="kv-item"><span>原策略盈虧比</span><b>{{ fmtNum(currentStock.backtest?.profitFactor) }}</b></div>
            <div class="kv-item"><span>動態減碼 / 全出</span><b>{{ currentStock.dynamicBacktest?.partialExits ?? 0 }} 次 / {{ currentStock.dynamicBacktest?.fullExits ?? 0 }} 次</b></div>
            <div class="kv-item"><span>三線同出交易次數</span><b>{{ currentStock.tripleBacktest?.trades ?? 0 }} 次（{{ currentStock.tripleBacktest?.status || '-' }}）</b></div>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<script>
import Papa from 'papaparse';
import { analyzeMacd, buildMacdPanelSvg } from '../utils/macd';
import { analyzeRsi, buildRsiPanelSvg } from '../utils/rsi';
import { BT_STRATEGIES, runBacktest, buildBacktestSvg } from '../utils/backtest';
import { scoreStock, gradeOf, buildDecisionDashboard } from '../utils/stockScore';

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
      loadError: '',
      stocks: [],
      selectedCode: '',
      searchQuery: '',
      dropdownOpen: false,
      dropdownIndex: 0,
      excludeCyclical: true,
      onlyThreeUp: false,
      onlyTripleSignal: false,
      onlyFiveValue: false,
      onlyEmilyGood: false,
      onlyZuluStrong: false,
      // 河流圖與動態出場試算狀態
      chartLoading: false,
      chartCache: {},
      chartPoints: [],
      customFairPrice: null,
      trailPctInput: 10,
      myCostPrice: null,
      compareCode: '',
      riverMode: 'pe',
      tdccTableMode: 'pct',
      macdRange: 120,
      rsiRange: 120,
      btStrategies: BT_STRATEGIES,
      btStrategy: 'macd',
      btStopLoss: 8,
      btTakeProfit: 35,
      benchPoints: null,
      btCompareCodes: [],
      btCompareCache: {},
      btCompareLoading: false,
      btComparePick: '',
      favorites: [],
      recentStocks: [],
      klineRange: 120,
      klineRanges: [
        { label: '3個月', days: 60 },
        { label: '6個月', days: 120 },
        { label: '1年', days: 240 },
        { label: '3年', days: 0 }
      ],
      chipCache: {},
      chipRows: [],
      chipLoading: false,
      chipSummaryMap: {},
      chipSummaryLoaded: false,
      threeFactorMap: {},
      threeFactorLoaded: false,
      sortMode: 'total',
      dimFilter: 'decision',
      showBackTop: false,
      showFilterDrawer: false,
      quickChartMode: 'kline',
      sortOptions: [
        { value: 'total', label: '🎯 綜合評分 高→低' },
        { value: 'fundamental', label: '📊 基本面 高→低' },
        { value: 'technical', label: '📈 技術面 高→低' },
        { value: 'chip', label: '🧾 籌碼面 高→低' },
        { value: 'default', label: '原順序（優先序/GVI）' }
      ],
      dimTabs: [
        { key: 'decision', label: '🎯 核心決策' },
        { key: 'fundamental', label: '📊 基本面' },
        { key: 'technical', label: '📈 技術面' },
        { key: 'chip', label: '🧾 籌碼面' },
        { key: 'gvi', label: '🏆 GVI 評等' },
        { key: 'all', label: '全部展開' }
      ]
    };
  },
  computed: {
    decisionBoard() {
      if (!this.currentStock) return null;
      return buildDecisionDashboard(this.currentStock, {
        scoreResult: this.currentScore,
        chipSummary: this.chipSummaryMap[this.currentStock.code] || null,
        macdAnalysis: this.macdAnalysis,
        dynamicCalc: this.dynamicCalc,
        effectiveFairPrice: this.effectiveFairPrice
      });
    },
    activeExtraFilterCount() {
      return [
        this.onlyThreeUp,
        this.onlyTripleSignal,
        this.onlyFiveValue,
        this.onlyEmilyGood,
        this.onlyZuluStrong
      ].filter(Boolean).length;
    },
    activeFilterCount() {
      return this.activeExtraFilterCount + (this.excludeCyclical ? 1 : 0);
    },
    scoreMap() {
      const map = {};
      for (const s of this.stocks) {
        map[s.code] = scoreStock(s, { chipSummary: this.chipSummaryMap[s.code] || null });
      }
      return map;
    },
    currentScore() {
      return this.currentStock ? this.scoreMap[this.currentStock.code] || null : null;
    },
    rankedStocks() {
      const sm = this.scoreMap;
      return this.visibleStocks.slice().sort((a, b) => (sm[b.code]?.total ?? -1) - (sm[a.code]?.total ?? -1));
    },
    topRankedStocks() {
      return this.rankedStocks.slice(0, 10);
    },
    currentRank() {
      if (!this.currentStock) return { rank: null, total: this.rankedStocks.length };
      const idx = this.rankedStocks.findIndex(s => s.code === this.currentStock.code);
      return { rank: idx >= 0 ? idx + 1 : null, total: this.rankedStocks.length };
    },
    activeDimLabel() {
      const t = this.dimTabs.find(x => x.key === this.dimFilter);
      return t ? t.label : '全部面向';
    },
    visibleStocks() {
      let list = this.stocks;
      if (this.excludeCyclical) {
        list = list.filter(s => !s.industryFilter?.isExcluded);
      }
      if (this.onlyThreeUp) {
        list = list.filter(s => s.financials?.threeRates?.isThreeUp);
      }
      if (this.onlyTripleSignal) {
        list = list.filter(s => s.tripleSignal?.isSignalToday || (s.tripleSignal?.passedCoreCount || 0) >= 2);
      }
      if (this.onlyFiveValue) {
        list = list.filter(s => (s.fiveValue?.passedCount || 0) >= 4);
      }
      if (this.onlyEmilyGood) {
        list = list.filter(s => s.emilyCheck?.grade === '優良');
      }
      if (this.onlyZuluStrong) {
        list = list.filter(s => s.zuluCheck?.grade === '強勢成長');
      }
      if (this.sortMode === 'default') return list;
      const sm = this.scoreMap;
      const scoreOf = (s) => {
        const r = sm[s.code];
        if (!r) return -1;
        if (this.sortMode === 'total') return r.total ?? -1;
        return r.dimension?.[this.sortMode]?.score ?? -1;
      };
      return list.slice().sort((a, b) => scoreOf(b) - scoreOf(a));
    },
    zuluStrongCount() {
      const base = this.excludeCyclical
        ? this.stocks.filter(s => !s.industryFilter?.isExcluded)
        : this.stocks;
      return base.filter(s => s.zuluCheck?.grade === '強勢成長').length;
    },
    emilyGoodCount() {
      const base = this.excludeCyclical
        ? this.stocks.filter(s => !s.industryFilter?.isExcluded)
        : this.stocks;
      return base.filter(s => s.emilyCheck?.grade === '優良').length;
    },
    fiveValueCount() {
      const base = this.excludeCyclical
        ? this.stocks.filter(s => !s.industryFilter?.isExcluded)
        : this.stocks;
      return base.filter(s => (s.fiveValue?.passedCount || 0) >= 4).length;
    },
    excludedCount() {
      return this.stocks.filter(s => s.industryFilter?.isExcluded).length;
    },
    threeUpCount() {
      const base = this.excludeCyclical
        ? this.stocks.filter(s => !s.industryFilter?.isExcluded)
        : this.stocks;
      return base.filter(s => s.financials?.threeRates?.isThreeUp).length;
    },
    tripleSignalCount() {
      const base = this.excludeCyclical
        ? this.stocks.filter(s => !s.industryFilter?.isExcluded)
        : this.stocks;
      return base.filter(s => s.tripleSignal?.isSignalToday || (s.tripleSignal?.passedCoreCount || 0) >= 2).length;
    },
    tripleRadarStocks() {
      const base = this.excludeCyclical
        ? this.stocks.filter(s => !s.industryFilter?.isExcluded)
        : this.stocks;
      return base
        .filter(s => s.tripleSignal?.isSignalToday || (s.tripleSignal?.passedCoreCount || 0) >= 2)
        .sort((a, b) => Number(b.tripleSignal?.isSignalToday) - Number(a.tripleSignal?.isSignalToday));
    },
    priorityBuyStocks() {
      return this.visibleStocks.filter(s => (s.buyPriority || 9) <= 2);
    },
    filteredStocks() {
      const q = (this.searchQuery || '').toLowerCase();
      const base = this.visibleStocks;
      if (!q) return base;
      return base.filter(s =>
        String(s.code).toLowerCase().includes(q) ||
        String(s.name).toLowerCase().includes(q) ||
        String(s.companyName || '').toLowerCase().includes(q)
      );
    },
    currentIndex() {
      if (!this.visibleStocks.length) return -1;
      const idx = this.visibleStocks.findIndex(s => s.code === this.selectedCode);
      return idx >= 0 ? idx : 0;
    },
    currentStock() {
      if (!this.stocks.length) return null;
      const exact = this.stocks.find(s => s.code === this.selectedCode);
      if (exact && (!this.excludeCyclical || !exact.industryFilter?.isExcluded || this.hideSelector)) {
        return exact;
      }
      return this.visibleStocks[0] || this.stocks[0];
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
    tdccTrend() {
      const h = this.currentStock?.chips?.history5w;
      if (!h || !Array.isArray(h.dates) || !h.dates.length) return null;

      // 確保由舊到新排序（相容舊版由新到舊的資料）
      const rows = h.dates.map((dt, i) => ({
        date: String(dt),
        dateLabel: String(dt).length === 8 ? `${String(dt).slice(4, 6)}/${String(dt).slice(6, 8)}` : String(dt),
        under100: Number(h.under100?.[i] ?? 0),
        mid100_1000: Number(h.mid100_1000?.[i] ?? 0),
        over1000: Number(h.over1000?.[i] ?? 0),
        holders1000: Number(h.holders1000?.[i] ?? 0),
      })).sort((a, b) => a.date.localeCompare(b.date));

      const first = rows[0];
      const last = rows[rows.length - 1];
      const deltaOver1000 = rows.length >= 2 ? Number((last.over1000 - first.over1000).toFixed(2)) : null;
      const deltaUnder100 = rows.length >= 2 ? Number((last.under100 - first.under100).toFixed(2)) : null;
      const deltaHolders1000 = rows.length >= 2 ? Math.round(last.holders1000 - first.holders1000) : null;

      let signalLabel = '';
      let signalClass = 'neutral-badge';
      if (deltaOver1000 !== null && deltaUnder100 !== null) {
        if (deltaOver1000 >= 0.5 && deltaUnder100 <= -0.5) {
          signalLabel = '🔥 大戶吸籌・散戶退場';
          signalClass = 'hot-badge';
        } else if (deltaOver1000 <= -0.5 && deltaUnder100 >= 0.5) {
          signalLabel = '⚠️ 大戶減碼・散戶接手';
          signalClass = 'down-badge';
        } else if (deltaOver1000 > 0) {
          signalLabel = '📈 大戶微幅增持';
          signalClass = 'good-badge';
        } else {
          signalLabel = '➖ 籌碼結構持平';
        }
      }

      const bigVals = rows.map(r => r.over1000);
      const retVals = rows.map(r => r.under100);
      const bMin = Math.min(...bigVals);
      const bMax = Math.max(...bigVals);
      const bPad = Math.max(0.5, (bMax - bMin) * 0.2);
      const bigMin = Number(Math.max(0, bMin - bPad).toFixed(1));
      const bigMax = Number(Math.min(100, bMax + bPad).toFixed(1));

      const rMin = Math.min(...retVals);
      const rMax = Math.max(...retVals);
      const rPad = Math.max(0.5, (rMax - rMin) * 0.2);
      const retMin = Number(Math.max(0, rMin - rPad).toFixed(1));
      const retMax = Number(Math.min(100, rMax + rPad).toFixed(1));

      const L = 42, R = 478, T = 22, B = 118;
      const xAt = (i) => (rows.length === 1 ? (L + R) / 2 : L + ((R - L) * i) / (rows.length - 1));
      const yBigAt = (v) => T + ((bigMax - v) / Math.max(0.1, bigMax - bigMin)) * (B - T);
      const yRetAt = (v) => T + ((retMax - v) / Math.max(0.1, retMax - retMin)) * (B - T);

      const points = rows.map((r, i) => ({
        ...r,
        x: Number(xAt(i).toFixed(1)),
        yBig: Number(yBigAt(r.over1000).toFixed(1)),
        yRet: Number(yRetAt(r.under100).toFixed(1)),
      }));

      const bigPath = 'M' + points.map(p => `${p.x},${p.yBig}`).join('L');
      const retPath = 'M' + points.map(p => `${p.x},${p.yRet}`).join('L');
      const xIdx = [...new Set([0, Math.floor((rows.length - 1) / 2), rows.length - 1])];
      const xLabels = xIdx.map(i => ({ x: points[i].x, label: points[i].dateLabel }));

      const weekLabels = ['近一週', '近二週', '近三週', '近四週', '近五週', '近六週', '近七週', '近八週'];
      const weeklyDeltas = [];
      for (let w = 1; w <= Math.min(8, rows.length - 1); w++) {
        const prev = rows[rows.length - 1 - w];
        weeklyDeltas.push({
          label: weekLabels[w - 1] || `近${w}週`,
          deltaOver1000: Number((last.over1000 - prev.over1000).toFixed(2)),
          deltaUnder100: Number((last.under100 - prev.under100).toFixed(2)),
          deltaHolders: Math.round(last.holders1000 - prev.holders1000),
        });
      }

      return {
        dates: rows.map(r => r.date),
        rowsDesc: [...rows].reverse(),
        weeklyDeltas,
        deltaOver1000,
        deltaUnder100,
        deltaHolders1000,
        signalLabel,
        signalClass,
        bigMin, bigMax, retMin, retMax,
        points, bigPath, retPath, xLabels,
      };
    },
    maxDivCash() {
      const list = this.currentStock?.dividends || [];
      return Math.max(1, ...list.map(d => Number(d.cash) || 0));
    },
    revChartView() {
      const mr = this.currentStock?.monthlyRevenue;
      const months = mr?.months || [];
      if (!months.length) return null;

      const L = 60, R = 860, T = 20, B = 190;
      const plotW = R - L;
      const plotH = B - T;
      const maxRev = Math.max(1, ...months.map(m => Number(m.revBillion) || 0)) * 1.12;
      const step = plotW / months.length;
      const barW = Math.max(14, Math.min(40, step * 0.56));

      const yRev = (v) => B - (Math.max(0, v) / maxRev) * plotH;
      const dec = maxRev >= 100 ? 0 : (maxRev >= 10 ? 1 : 2);
      const yTicks = [0, 0.5, 1].map(r => {
        const v = maxRev * r;
        return { y: Number(yRev(v).toFixed(1)), label: v.toFixed(dec) };
      });

      const yoyVals = months.map(m => m.yoyPct).filter(v => v !== null && v !== undefined && !isNaN(Number(v))).map(Number);
      let yoyMin = yoyVals.length ? Math.min(0, ...yoyVals) : -10;
      let yoyMax = yoyVals.length ? Math.max(10, ...yoyVals) : 20;
      const pad = Math.max(5, (yoyMax - yoyMin) * 0.15);
      yoyMin = Math.floor(yoyMin - pad);
      yoyMax = Math.ceil(yoyMax + pad);
      const yYoy = (v) => T + ((yoyMax - v) / Math.max(1, yoyMax - yoyMin)) * plotH;
      const zeroY = (yoyMin < 0 && yoyMax > 0) ? Number(yYoy(0).toFixed(1)) : null;

      const bars = months.map((m, i) => {
        const cx = L + step * (i + 0.5);
        const topY = yRev(Number(m.revBillion) || 0);
        return {
          ...m,
          ymShort: m.ym.slice(2),
          cx: Number(cx.toFixed(1)),
          x: Number((cx - barW / 2).toFixed(1)),
          y: Number(topY.toFixed(1)),
          w: Number(barW.toFixed(1)),
          h: Number(Math.max(2, B - topY).toFixed(1)),
          isLatest: i === months.length - 1,
        };
      });

      const yoyPoints = bars
        .filter(b => b.yoyPct !== null && b.yoyPct !== undefined && !isNaN(Number(b.yoyPct)))
        .map(b => ({
          ym: b.ym,
          cx: b.cx,
          yoyPct: b.yoyPct,
          yoyY: Number(yYoy(Number(b.yoyPct)).toFixed(1)),
        }));
      const yoyPath = yoyPoints.length >= 2
        ? 'M' + yoyPoints.map(p => `${p.cx},${p.yoyY}`).join('L')
        : '';

      return {
        yTicks,
        yoyMin,
        yoyMax,
        zeroY,
        bars,
        yoyPoints,
        yoyPath,
        rowsDesc: [...months].reverse(),
      };
    },
    compareOptions() {
      if (!this.currentStock || !this.stocks.length) return [];
      const cur = this.currentStock;
      return this.stocks
        .filter(s => s.code !== cur.code)
        .map(s => ({
          ...s,
          isSamePeer: Boolean(
            (cur.industry && cur.industry !== '-' && s.industry === cur.industry) ||
            (cur.sector && cur.sector !== '-' && s.sector === cur.sector)
          )
        }))
        .sort((a, b) => Number(b.isSamePeer) - Number(a.isSamePeer));
    },
    compareStock() {
      if (!this.compareCode) return null;
      return this.stocks.find(s => s.code === this.compareCode) || null;
    },
    compareRows() {
      const a = this.currentStock;
      const b = this.compareStock;
      if (!a || !b) return [];
      const makeRow = (label, lv, rv, fmt, lowerBetter = false) => {
        const ln = lv !== null && lv !== undefined && !isNaN(Number(lv)) ? Number(lv) : null;
        const rn = rv !== null && rv !== undefined && !isNaN(Number(rv)) ? Number(rv) : null;
        let winner = '';
        if (ln !== null && rn !== null && ln !== rn) {
          if (lowerBetter) {
            winner = Math.abs(ln) < Math.abs(rn) ? 'left' : 'right';
          } else {
            winner = ln > rn ? 'left' : 'right';
          }
        }
        return { label, leftText: fmt(lv), rightText: fmt(rv), winner };
      };
      return [
        makeRow('1️⃣ 營業毛利率', a.financials?.grossMargin, b.financials?.grossMargin, this.fmtPct),
        makeRow('2️⃣ 營業利益率', a.financials?.opMargin, b.financials?.opMargin, this.fmtPct),
        makeRow('3️⃣ 業外佔稅前比 (越低越專注本業)', a.financials?.nonOpRatio, b.financials?.nonOpRatio, this.fmtPct, true),
        makeRow('稅前淨利率', a.financials?.pretaxMargin, b.financials?.pretaxMargin, this.fmtPct),
        makeRow('4️⃣ 稅後淨利率', a.financials?.netMargin, b.financials?.netMargin, this.fmtPct),
        makeRow('每股稅前盈餘 (元)', a.financials?.pretaxEps, b.financials?.pretaxEps, this.fmtNum),
        makeRow('每股稅後盈餘 EPS (元)', a.valuation?.eps, b.valuation?.eps, this.fmtNum),
        makeRow('每股淨值 (元)', a.financials?.bvps, b.financials?.bvps, this.fmtNum),
        makeRow('5️⃣ 資產報酬率 (ROA)', a.financials?.roa, b.financials?.roa, this.fmtPct),
        makeRow('6️⃣ 股東權益報酬率 (ROE)', a.financials?.roe, b.financials?.roe, this.fmtPct),
      ];
    },
    defaultFairPrice() {
      const de = this.currentStock?.dynamicExit;
      if (de?.fairPrice) return de.fairPrice;
      if (this.peBands.length >= 4) {
        return Number(((this.peBands[2].price + this.peBands[3].price) / 2).toFixed(2));
      }
      return this.currentStock?.price || null;
    },
    effectiveFairPrice() {
      const n = Number(this.customFairPrice);
      return n > 0 ? n : this.defaultFairPrice;
    },
    dynamicCalc() {
      const s = this.currentStock;
      const de = s?.dynamicExit || {};
      const curr = Number(s?.price ?? de.weeklyClose ?? 0);
      const high52w = Number(de.weeklyHigh52w || curr || 0);
      const wma60 = Number(de.wma60 || 0);
      const fair = Number(this.effectiveFairPrice || 0);
      const trailPct = Math.max(1, Math.min(50, Number(this.trailPctInput) || 10)) / 100;

      const trailStopPrice = high52w > 0 ? Number((high52w * (1 - trailPct)).toFixed(2)) : null;
      const premiumPct = fair > 0 && curr > 0 ? Number((((curr - fair) / fair) * 100).toFixed(2)) : null;
      const drawdownFromHighPct = high52w > 0 && curr > 0 ? Number((((curr - high52w) / high52w) * 100).toFixed(2)) : null;
      const bufferToTrailPct = trailStopPrice > 0 && curr > 0 ? Number((((curr - trailStopPrice) / trailStopPrice) * 100).toFixed(2)) : null;
      const biasWma60Pct = wma60 > 0 && curr > 0 ? Number((((curr - wma60) / wma60) * 100).toFixed(2)) : null;

      let zone = 'unknown';
      let statusLabel = '資料不足';
      let actionAdvice = '尚無足夠週線資料計算動態出場位階。';

      if (curr > 0) {
        if (fair > 0 && curr <= fair) {
          zone = 'undervalued';
          statusLabel = '🟢 低估續抱區（免設停利）';
          actionAdvice = `現價 ${curr} 低於合理估價 ${fair}（折價 ${Math.abs(premiumPct).toFixed(1)}%）。此時無須啟動移動停利，避免好公司在便宜區被洗出場。`;
        } else if (wma60 > 0 && curr < wma60) {
          zone = 'below_wma60';
          statusLabel = '🔴 跌破 60 週線（長線轉弱）';
          actionAdvice = `現價 ${curr} 已跌破 60 週線 ${wma60}，且位於合理價之上，建議依長線紀律分批減碼或清倉鎖利。`;
        } else if (trailStopPrice > 0 && curr <= trailStopPrice) {
          zone = 'trail_triggered';
          statusLabel = `🟠 觸發 -${this.trailPctInput}% 移動停利警戒`;
          actionAdvice = `位於溢價區且自 52 週最高週收盤 ${high52w} 回落破警戒價 ${trailStopPrice}，建議先減碼 1/4（25%），剩餘 3/4 以 60 週線 (${wma60 || '-'}) 防守。`;
        } else {
          zone = 'tracking_safe';
          statusLabel = '🟡 溢價動態追蹤中（安全）';
          actionAdvice = `高於合理估價 ${fair || '-'}，尚未跌破 -${this.trailPctInput}% 警戒價 ${trailStopPrice || '-'}。可續抱並隨週收盤創高自動上調警戒價！`;
        }
      }

      return {
        weeklyHigh52w: high52w || null,
        trailStopPrice,
        wma60: wma60 || null,
        premiumPct,
        drawdownFromHighPct,
        bufferToTrailPct,
        biasWma60Pct,
        zone,
        statusLabel,
        actionAdvice
      };
    },
    costInsight() {
      const cost = Number(this.myCostPrice);
      const curr = Number(this.currentStock?.price || 0);
      if (!cost || cost <= 0 || !curr) return '';
      const ret = ((curr - cost) / cost) * 100;
      const retStr = `${ret >= 0 ? '+' : ''}${ret.toFixed(1)}%`;
      if (ret >= 20 && this.dynamicCalc.zone === 'undervalued') {
        return `💡 你的帳面報酬為 ${retStr}（已達傳統 20% 停利點），但股價仍在合理估價 ${this.effectiveFairPrice} 之下——這正是「賺 20% 就跑」容易賣飛好公司的情境，建議續抱！`;
      }
      if (ret >= 20 && this.dynamicCalc.zone === 'tracking_safe') {
        return `💡 你的帳面報酬為 ${retStr}，目前守在移動警戒價 ${this.dynamicCalc.trailStopPrice} 之上，可繼續讓獲利奔跑。`;
      }
      if (this.dynamicCalc.zone === 'trail_triggered') {
        return `⚠️ 你的帳面報酬為 ${retStr}，已觸發回落警戒價 ${this.dynamicCalc.trailStopPrice}，建議先落袋 1/4 鎖住獲利。`;
      }
      return `📌 依買進成本 ${cost} 試算，目前帳面報酬率為 ${retStr}。`;
    },
    dupont() {
      const f = this.currentStock?.financials;
      if (!f) return null;
      const netMargin = f.netMargin !== null && f.netMargin !== undefined ? Number(f.netMargin) : null;
      const roe = f.roe !== null && f.roe !== undefined ? Number(f.roe) : null;
      const roa = f.roa !== null && f.roa !== undefined ? Number(f.roa) : null;
      const debtRatio = f.debtRatio !== null && f.debtRatio !== undefined ? Number(f.debtRatio) : null;
      let assetTurnover = f.assetTurnover !== null && f.assetTurnover !== undefined ? Number(f.assetTurnover) : null;
      if (assetTurnover === null && roa !== null && netMargin !== null && Math.abs(netMargin) > 0.1) {
        assetTurnover = Number((roa / netMargin).toFixed(2));
      }
      const equityMultiplier = (debtRatio !== null && debtRatio < 100)
        ? Number((1 / (1 - debtRatio / 100)).toFixed(2))
        : null;
      if (netMargin === null && roe === null) return null;

      let typeLabel = '均衡型體質';
      if (netMargin !== null && netMargin >= 20) typeLabel = '💎 高獲利護城河型';
      else if (assetTurnover !== null && assetTurnover >= 1.5) typeLabel = '⚡ 高週轉效率型';
      else if (equityMultiplier !== null && equityMultiplier >= 3.0) typeLabel = '⚖️ 高財務槓桿型';

      return { netMargin, assetTurnover, equityMultiplier, roe, typeLabel };
    },
    riverView() {
      const pts = this.chartPoints;
      if (!pts || pts.length < 2) return null;
      const L = 58, R = 16, T = 16, B = 306, W = 920;
      // 每 5 個交易日取樣一點近似週線
      const sampled = pts.filter((_, i) => i % 5 === 0 || i === pts.length - 1);
      const isPb = this.riverMode === 'pb';
      const bvps = Number(this.currentStock?.financials?.bvps || (this.currentStock?.price && this.currentStock?.valuation?.pb ? this.currentStock.price / this.currentStock.valuation.pb : 0));
      const curPb = bvps > 0 && this.currentStock?.price ? this.currentStock.price / bvps : 1.5;

      // PB 依個股位階自適應級距，避免高 PB 科技股超出河道
      let multiples = [5, 10, 15, 20, 25, 30];
      if (isPb) {
        const scale = curPb > 3.0 ? Math.ceil(curPb / 2.2) : 1;
        multiples = [0.6, 1.0, 1.4, 1.8, 2.2, 2.6].map(m => Number((m * scale).toFixed(1)));
      }
      const bandColors = ['#93c5fd', '#86efac', '#fde047', '#fdba74', '#f87171'];

      const baseVal = (p) => (isPb ? (bvps > 0 ? bvps : 0) : (p.eps && p.eps > 0 ? p.eps : 0));
      const topMult = multiples[multiples.length - 1];

      let maxY = 0;
      sampled.forEach((p) => {
        maxY = Math.max(maxY, p.close || 0);
        const bv = baseVal(p);
        if (bv > 0) maxY = Math.max(maxY, bv * topMult);
      });
      if (this.effectiveFairPrice) maxY = Math.max(maxY, Number(this.effectiveFairPrice));
      if (this.dynamicCalc.trailStopPrice) maxY = Math.max(maxY, Number(this.dynamicCalc.trailStopPrice));
      if (!isFinite(maxY) || maxY <= 0) maxY = 1;
      maxY *= 1.08;

      const xAt = (i) => L + (W - L - R) * (sampled.length === 1 ? 0 : i / (sampled.length - 1));
      const yAt = (v) => T + ((maxY - v) / maxY) * (B - T);

      const bands = [];
      let seg = [];
      const flush = () => {
        if (seg.length >= 2) {
          for (let k = 0; k < multiples.length - 1; k++) {
            const top = seg.map((i) => `${xAt(i).toFixed(1)},${yAt(baseVal(sampled[i]) * multiples[k + 1]).toFixed(1)}`);
            const bot = seg.slice().reverse().map((i) => `${xAt(i).toFixed(1)},${yAt(baseVal(sampled[i]) * multiples[k]).toFixed(1)}`);
            bands.push({ path: `M${top.join('L')}L${bot.join('L')}Z`, color: bandColors[k] });
          }
        }
        seg = [];
      };
      sampled.forEach((p, i) => {
        if (baseVal(p) > 0) seg.push(i);
        else flush();
      });
      flush();

      const closePath = 'M' + sampled.map((p, i) => `${xAt(i).toFixed(1)},${yAt(p.close).toFixed(1)}`).join('L');

      // 60 週均線曲線 (sampled 已經近似每週 1 點)
      let wma60Path = '';
      const wmaWin = Math.min(60, Math.max(20, Math.floor(sampled.length / 2)));
      if (sampled.length >= wmaWin) {
        let sum = 0;
        sampled.forEach((p, i) => {
          sum += p.close;
          if (i >= wmaWin) sum -= sampled[i - wmaWin].close;
          if (i >= wmaWin - 1) {
            const avg = sum / wmaWin;
            wma60Path += `${wma60Path ? 'L' : 'M'}${xAt(i).toFixed(1)},${yAt(avg).toFixed(1)}`;
          }
        });
      }

      const fairY = this.effectiveFairPrice > 0 ? yAt(Number(this.effectiveFairPrice)) : null;
      const trailY = this.dynamicCalc.trailStopPrice > 0 ? yAt(Number(this.dynamicCalc.trailStopPrice)) : null;
      const dec = maxY >= 100 ? 0 : (maxY >= 10 ? 1 : 2);
      const yTicks = [0, 1, 2, 3, 4].map((i) => {
        const v = (maxY * i) / 4;
        return { y: yAt(v), label: v.toFixed(dec) };
      });
      const xIdx = [...new Set([0, Math.floor(sampled.length * 0.25), Math.floor(sampled.length * 0.5), Math.floor(sampled.length * 0.75), sampled.length - 1])];
      const xTicks = xIdx.map((j) => ({
        x: Math.min(W - R - 20, Math.max(L + 20, xAt(j))),
        label: (sampled[j]?.date || '').slice(0, 7)
      }));

      const lastPt = sampled[sampled.length - 1];
      const latestPe = lastPt?.eps > 0 ? (lastPt.close / lastPt.eps).toFixed(1) : null;
      const latestPb = bvps > 0 ? (lastPt.close / bvps).toFixed(2) : null;
      const legend = bandColors.map((color, k) => ({ color, label: `${multiples[k]}~${multiples[k + 1]}x` }));

      return { bands, closePath, wma60Path, fairY, trailY, yTicks, xTicks, legend, latestPe, latestPb };
    },
    chipRecent() {
      return this.chipRows.slice(-20).reverse();
    },
    opProfitInfo() {
      const f = this.currentStock?.financials;
      if (!f) return null;
      const tr = f.threeRates || {};
      const quarters = (tr.quarters || []).slice(0, 4);
      const num = (v) => (v === null || v === undefined || v === '' || !Number.isFinite(Number(v)) ? null : Number(v));
      const scale = Math.max(
        1,
        ...quarters.flatMap((q) => [Math.abs(num(q.opMargin) || 0), Math.abs(num(q.pretaxMargin) || 0)])
      );
      const pct = (v) => ((Math.abs(v) / scale) * 100).toFixed(2);
      return {
        opMargin: f.opMargin,
        coreRatio: f.coreRatio,
        qoq: tr.qoqDelta?.op,
        yoy: tr.yoyDelta?.op,
        quarters: quarters.map((q) => {
          const op = num(q.opMargin) || 0;
          const pt = num(q.pretaxMargin);
          const seg = { core: { left: 0, width: pct(op) }, nonOp: null, nonOpCls: '' };
          if (pt !== null) {
            const diff = pt - op;
            if (diff >= 0) {
              seg.nonOp = { left: pct(op), width: pct(diff) };
              seg.nonOpCls = 'gain';
            } else {
              seg.nonOp = { left: pct(pt), width: pct(op - pt) };
              seg.nonOpCls = 'loss';
            }
          }
          return {
            quarter: q.quarter,
            opMargin: q.opMargin,
            nonOpMargin: num(q.nonOpMargin),
            hasPretax: pt !== null,
            ...seg
          };
        })
      };
    },
    gviRow() {
      if (!this.currentStock) return null;
      return this.threeFactorMap[this.currentStock.code] || null;
    },
    gviSummary() {
      const r = this.gviRow;
      if (!r) return null;
      const good = this.gviGoodItems;
      const cs = this.gviCsItems;
      const goodPass = good.filter((i) => i.ok).length;
      const csPass = cs.filter((i) => i.ok).length;
      const failed = [...good, ...cs].filter((i) => !i.ok).map((i) => i.label);
      const quality = r['通過品質篩選'] === 'True';
      const exclude = String(r['排除原因'] || '').trim();
      let tone = 'watch';
      if (quality && !exclude && failed.length === 0) tone = 'good';
      else if (!quality || exclude) tone = 'warn';
      return {
        goodPass,
        goodTotal: good.length,
        csPass,
        csTotal: cs.length,
        failed,
        quality,
        exclude,
        tone,
        goodGrade: r['三好一公道評等'] || '-',
        csGrade: r['CS選股評等'] || '-'
      };
    },
    gviRankInfo() {
      const code = this.currentStock?.code;
      if (!code) return null;
      const list = Object.values(this.threeFactorMap)
        .map((r) => ({ code: r.code, score: Number(r['三因子評分']) }))
        .filter((r) => Number.isFinite(r.score))
        .sort((a, b) => b.score - a.score);
      const idx = list.findIndex((r) => r.code === code);
      return idx < 0 ? null : { rank: idx + 1, total: list.length };
    },
    gviGoodItems() {
      const r = this.gviRow;
      if (!r) return [];
      return [
        { label: 'ROE ≥ 12%', ok: r['三好_ROE'] === 'Pass', val: `${this.gviNum(r.ROE)}%` },
        { label: '負債比率 ≤ 50%', ok: r['三好_淨負債'] === 'Pass', val: `${this.gviNum(r['負債比率'])}%` },
        { label: '淨利成長率 > 0', ok: r['三好_EPS成長'] === 'Pass', val: `${this.gviNum(r['淨利成長率'])}%` },
        { label: '本益比 0 ~ 20', ok: r['一公道_本益比'] === 'Pass', val: this.gviNum(r['本益比']) }
      ];
    },
    gviCsItems() {
      const r = this.gviRow;
      if (!r) return [];
      return [
        ['A1 本益比 < 15', 'CS_A1_本益比<15'],
        ['A2 殖利率 > 5%', 'CS_A2_殖利率>5%'],
        ['B1 本益比 < 10', 'CS_B1_本益比<10'],
        ['B2 低於五年最低 PE', 'CS_B2_低於五年最低PE'],
        ['C1 營收成長 > 0', 'CS_C1_營收成長>0'],
        ['C2 毛利率 > 0', 'CS_C2_毛利率>0'],
        ['C3 營業利益率 > 0', 'CS_C3_營業利益率>0'],
        ['C6 本業比例 > 60%', 'CS_C6_本業比例>60%'],
        ['C7 ROE > 10', 'CS_C7_ROE>10']
      ].map(([label, key]) => ({ label, ok: r[key] === 'Pass' }));
    },
    chipSyncChart() {
      const rows = (this.chipRows || []).filter(
        (r) => r && r.date && Number.isFinite(r.instTotal) && Number.isFinite(r.volume)
      );
      if (rows.length < 5) return null;

      // 每日「法人 5 日買超佔比」＝ 近 5 日三大法人合計買賣超 ÷ 近 5 日成交量 × 100
      const daily = [];
      let sumInst = 0;
      let sumVol = 0;
      for (let i = 0; i < rows.length; i++) {
        sumInst += rows[i].instTotal;
        sumVol += rows[i].volume;
        if (i >= 5) {
          sumInst -= rows[i - 5].instTotal;
          sumVol -= rows[i - 5].volume;
        }
        if (i >= 4 && sumVol > 0) {
          daily.push({ date: rows[i].date, ratio: (sumInst / sumVol) * 100 });
        }
      }
      if (daily.length < 2) return null;

      const recent = daily.slice(-60);
      const n = recent.length;
      const L = 46;
      const R = 464;
      const T = 12;
      const B = 134;
      const xAt = (i) => (n === 1 ? (L + R) / 2 : L + ((R - L) * i) / (n - 1));

      // 左軸：法人 5 日買超佔比（以 0 為對稱中心）
      const maxAbsRaw = Math.max(1, ...recent.map((p) => Math.abs(p.ratio))) * 1.08;
      const pow10 = Math.pow(10, Math.floor(Math.log10(maxAbsRaw)));
      const norm = maxAbsRaw / pow10;
      const niceStep = norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 5 ? 5 : 10;
      const yMax = niceStep * pow10;
      const yInst = (v) => T + ((yMax - v) / (2 * yMax)) * (B - T);
      const zeroY = yInst(0);
      const tickDec = yMax >= 10 ? 0 : 1;
      const instTicks = [1, 0.5, 0, -0.5, -1].map((k) => {
        const v = yMax * k;
        return {
          y: Number(yInst(v).toFixed(1)),
          label: Math.abs(v) < 1e-9 ? '0' : v.toFixed(tickDec),
          zero: Math.abs(v) < 1e-9
        };
      });

      // 買超（紅）／賣超（綠）分段折線；跨越 0 軸時內插切點
      const pts = recent.map((p, i) => ({ date: p.date, ratio: p.ratio, x: xAt(i), y: yInst(p.ratio) }));
      const instSegs = [];
      const pushSeg = (x1, y1, x2, y2, positive) => {
        instSegs.push({
          d: `M${x1.toFixed(1)},${y1.toFixed(1)}L${x2.toFixed(1)},${y2.toFixed(1)}`,
          cls: positive ? 'chipsync-buy-line' : 'chipsync-sell-line'
        });
      };
      for (let i = 1; i < pts.length; i++) {
        const a = pts[i - 1];
        const b = pts[i];
        if (a.ratio >= 0 && b.ratio >= 0) {
          pushSeg(a.x, a.y, b.x, b.y, true);
        } else if (a.ratio <= 0 && b.ratio <= 0) {
          pushSeg(a.x, a.y, b.x, b.y, false);
        } else {
          const crossX = a.x + ((0 - a.ratio) / (b.ratio - a.ratio)) * (b.x - a.x);
          pushSeg(a.x, a.y, crossX, zeroY, a.ratio >= 0);
          pushSeg(crossX, zeroY, b.x, b.y, b.ratio >= 0);
        }
      }
      const lastPt = pts[pts.length - 1];

      // 右軸：千張大戶持股％（TDCC 週資料，階梯線）
      const h5 = this.currentStock?.chips?.history5w || {};
      const wDates = Array.isArray(h5.dates) ? h5.dates : [];
      const wVals = Array.isArray(h5.over1000) ? h5.over1000 : [];
      const normDate = (s) => {
        const t = String(s ?? '').trim();
        if (/^\d{8}$/.test(t)) return `${t.slice(0, 4)}-${t.slice(4, 6)}-${t.slice(6, 8)}`;
        if (/^\d{4}\/\d{1,2}\/\d{1,2}$/.test(t)) {
          const [y, m, d] = t.split('/');
          return `${y}-${m.padStart(2, '0')}-${d.padStart(2, '0')}`;
        }
        return t.replace(/\//g, '-');
      };
      const weekly = [];
      wDates.forEach((d, i) => {
        const value = Number(wVals[i]);
        const date = normDate(d);
        if (!date || !Number.isFinite(value)) return;
        // 對齊到日期不晚於該週結算日的最後一個交易日
        let idx = -1;
        for (let j = 0; j < recent.length; j++) {
          if (recent[j].date <= date) idx = j;
          else break;
        }
        if (idx < 0) return;
        if (weekly.length && weekly[weekly.length - 1].xi === idx) {
          weekly[weekly.length - 1] = { date, value, xi: idx };
        } else {
          weekly.push({ date, value, xi: idx });
        }
      });
      weekly.sort((a, b) => a.xi - b.xi);

      let bigPath = '';
      let bigPoints = [];
      let bigTicks = [];
      if (weekly.length) {
        const vals = weekly.map((p) => p.value);
        const rawMin = Math.min(...vals);
        const rawMax = Math.max(...vals);
        const pad = Math.max(0.05, (rawMax - rawMin) * 0.25);
        const bigMin = rawMin - pad;
        const bigMax = rawMax + pad;
        const yBig = (v) => T + ((bigMax - v) / Math.max(0.01, bigMax - bigMin)) * (B - T);
        bigPoints = weekly.map((p) => ({
          date: p.date,
          value: p.value,
          label: p.value.toFixed(2),
          x: Number(xAt(p.xi).toFixed(1)),
          y: Number(yBig(p.value).toFixed(1))
        }));
        if (bigPoints.length === 1) {
          bigPath = `M${bigPoints[0].x},${bigPoints[0].y}H${R}`;
        } else {
          let d = `M${bigPoints[0].x},${bigPoints[0].y}`;
          for (let i = 1; i < bigPoints.length; i++) {
            d += `H${bigPoints[i].x}V${bigPoints[i].y}`;
          }
          bigPath = d + `H${R}`;
        }
        bigTicks = [bigMax, (bigMax + bigMin) / 2, bigMin].map((v) => ({
          y: Number(yBig(v).toFixed(1)),
          label: v.toFixed(2)
        }));
      }

      const xIdx = [...new Set([0, Math.round((n - 1) / 3), Math.round(((n - 1) * 2) / 3), n - 1])];
      const xTicks = xIdx.map((i) => ({
        x: Number(xAt(i).toFixed(1)),
        label: recent[i].date.slice(5).replace('-', '/'),
        anchor: i === 0 ? 'start' : (i === n - 1 ? 'end' : 'middle')
      }));

      return {
        days: n,
        weekCount: weekly.length,
        instSegs,
        instTicks,
        xTicks,
        bigPath,
        bigPoints,
        bigTicks,
        hasBig: bigPoints.length > 0,
        latestDate: lastPt.date,
        latestInst: Number(lastPt.ratio.toFixed(2))
      };
    },
    klineView() {
      const pts = this.chartPoints;
      if (!pts || !pts.length) return null;
      const L = 58, R = 16, W = 920, priceBottom = 268, volTop = 284, volH = 70;
      const range = this.klineRange === 0 ? pts.length : Math.min(this.klineRange, pts.length);
      const start = pts.length - range;
      const view = pts.slice(start);
      const prefix = [0];
      pts.forEach((p) => prefix.push(prefix[prefix.length - 1] + p.close));
      const maAt = (idx, win) => (idx + 1 < win ? null : (prefix[idx + 1] - prefix[idx + 1 - win]) / win);
      let min = Math.min(...view.map((p) => (p.low === null ? p.close : p.low)));
      let max = Math.max(...view.map((p) => (p.high === null ? p.close : p.high)));
      if (!isFinite(min) || !isFinite(max) || max <= min) max = (min || 0) + 1;
      const pad = (max - min) * 0.08;
      min = Math.max(0, min - pad);
      max += pad;
      const step = (W - L - R) / view.length;
      const bodyW = Math.max(1, step * 0.65);
      const y = (v) => 14 + ((max - v) / (max - min)) * (priceBottom - 14);
      const volMax = Math.max(...view.map((p) => p.volume || 0), 1);
      const dec = max >= 100 ? 0 : (max >= 10 ? 1 : 2);
      const fmt = (v) => (v === null || v === undefined ? '-' : Number(v).toFixed(2));
      const candles = view.map((p, i) => {
        const x = L + step * (i + 0.5);
        const o = p.open === null ? p.close : p.open;
        const up = p.close >= o;
        const yTop = y(Math.max(o, p.close));
        const yBot = y(Math.min(o, p.close));
        const vh = volH * ((p.volume || 0) / volMax);
        return {
          i, x, w: bodyW, up,
          wickTop: y(p.high === null ? p.close : p.high),
          wickBot: y(p.low === null ? p.close : p.low),
          rectX: x - bodyW / 2, rectY: yTop, h: Math.max(1, yBot - yTop),
          volY: volTop + volH - vh, volH: vh,
          title: `${p.date} 開 ${fmt(p.open)} 高 ${fmt(p.high)} 低 ${fmt(p.low)} 收 ${fmt(p.close)} 量 ${Number(p.volume || 0).toLocaleString()}`
        };
      });
      const maPath = (win) => {
        let d = '';
        view.forEach((p, j) => {
          const v = maAt(start + j, win);
          if (v === null) return;
          d += `${d ? 'L' : 'M'}${(L + step * (j + 0.5)).toFixed(1)},${y(v).toFixed(1)}`;
        });
        return d;
      };
      const yTicks = [0, 1, 2, 3, 4].map((i) => {
        const v = min + ((max - min) * i) / 4;
        return { y: y(v), label: v.toFixed(dec) };
      });
      const xIdx = [...new Set([0, Math.floor(range * 0.25), Math.floor(range * 0.5), Math.floor(range * 0.75), range - 1])];
      const xTicks = xIdx.map((j) => ({
        x: Math.min(W - R - 16, Math.max(L + 16, L + step * (j + 0.5))),
        label: view[j].date.slice(0, 7)
      }));
      const last = view[view.length - 1];
      const prev = pts.length > 1 ? pts[pts.length - 2] : null;
      const change = prev ? last.close - prev.close : 0;
      return { candles, ma5Path: maPath(5), ma20Path: maPath(20), yTicks, xTicks, last, change, volH, volTop, priceBottom };
    },
    macdAnalysis() {
      return analyzeMacd(this.chartPoints);
    },
    macdChartSvg() {
      return buildMacdPanelSvg(this.macdAnalysis, this.macdRange);
    },
    rsiAnalysis() {
      return analyzeRsi(this.chartPoints);
    },
    rsiChartSvg() {
      return buildRsiPanelSvg(this.rsiAnalysis, this.rsiRange);
    },
    backtestResult() {
      return runBacktest(this.chartPoints, {
        strategy: this.btStrategy,
        stopLossPct: this.btStopLoss,
        takeProfitPct: this.btTakeProfit,
        benchmarkPoints: this.benchPoints
      });
    },
    backtestSvg() {
      return buildBacktestSvg(this.backtestResult);
    },
    btStrategyDesc() {
      return this.btStrategies.find((s) => s.key === this.btStrategy)?.desc || '';
    },
    currentIsFavorite() {
      const code = this.currentStock?.code || this.selectedCode;
      return !!code && this.favorites.includes(code);
    },
    recentForBar() {
      return this.recentStocks.filter((c) => !this.favorites.includes(c)).slice(0, 8);
    },
    dataFreshness() {
      const raw = String(this.currentStock?.closeDate || this.chartPoints[this.chartPoints.length - 1]?.date || '').trim();
      if (!raw) return null;
      const m = raw.match(/^(\d{4})-(\d{2})-(\d{2})/) || raw.match(/^(\d{4})(\d{2})(\d{2})$/);
      if (!m) return { label: raw, daysAgo: null, stale: false };
      const d = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
      const now = new Date();
      const t = Date.UTC(now.getFullYear(), now.getMonth(), now.getDate());
      const daysAgo = Math.round((t - d) / 86400000);
      return { label: `${m[1]}-${m[2]}-${m[3]}`, daysAgo, stale: daysAgo > 10 };
    },
    btComparisons() {
      const opts = {
        strategy: this.btStrategy,
        stopLossPct: this.btStopLoss,
        takeProfitPct: this.btTakeProfit,
        benchmarkPoints: this.benchPoints
      };
      const rows = [];
      if (this.currentStock && this.backtestResult) {
        const m = this.backtestResult.metrics;
        rows.push({ code: this.currentStock.code, name: this.currentStock.name, totalReturn: m.totalReturn, cagr: m.cagr, winRate: m.winRate, mdd: m.mdd, tradeCount: m.tradeCount, isCurrent: true, loading: false, missing: false });
      }
      this.btCompareCodes.forEach((code) => {
        const pts = this.btCompareCache[code];
        if (!pts) {
          rows.push({ code, name: this.stockNameOf(code), totalReturn: null, cagr: null, winRate: null, mdd: null, tradeCount: null, isCurrent: false, loading: true, missing: false });
          return;
        }
        const r = runBacktest(pts, opts);
        if (!r) {
          rows.push({ code, name: this.stockNameOf(code), totalReturn: null, cagr: null, winRate: null, mdd: null, tradeCount: null, isCurrent: false, loading: false, missing: true });
          return;
        }
        const m = r.metrics;
        rows.push({ code, name: this.stockNameOf(code), totalReturn: m.totalReturn, cagr: m.cagr, winRate: m.winRate, mdd: m.mdd, tradeCount: m.tradeCount, isCurrent: false, loading: false, missing: false });
      });
      return rows.sort((a, b) => (b.totalReturn ?? -Infinity) - (a.totalReturn ?? -Infinity));
    }
  },
  watch: {
    searchQuery() {
      this.dropdownIndex = 0;
      if (this.searchQuery) this.dropdownOpen = true;
    },
    selectedCode() {
      this.syncUrlState();
    },
    dimFilter() {
      this.syncUrlState();
    },
    btStrategy() {
      this.syncUrlState();
    },
    btStopLoss() {
      this.syncUrlState();
    },
    btTakeProfit() {
      this.syncUrlState();
    },
    initialCode(newVal) {
      if (newVal) {
        this.selectedCode = String(newVal).split('.')[0].trim();
      }
    },
    currentStock: {
      immediate: true,
      handler(stock) {
        if (stock && stock.code) {
          this.resetDynamicInputs();
          this.myCostPrice = null;
          this.loadChartHistory(stock.code);
          this.loadChipHistory(stock.code);
        }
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
    this.loadChipSummary();
    this.loadThreeFactor();
    this.loadPersistedLists();
    this.readUrlState();
    this.loadBenchmark();
    if (typeof window !== 'undefined') window.addEventListener('scroll', this.onPageScroll, { passive: true });
    if (Array.isArray(this.externalStocks) && this.externalStocks.length) {
      this.stocks = this.externalStocks;
      this.loading = false;
      this.ensureSelected();
      return;
    }
    await this.loadDetailsJson();
    this.ensureSelected();
  },
  beforeUnmount() {
    if (typeof window !== 'undefined') window.removeEventListener('scroll', this.onPageScroll);
  },
  methods: {
    onPageScroll() {
      this.showBackTop = window.scrollY > 500;
    },
    scrollToTop() {
      const el = this.$refs.root;
      if (!el) return;
      const reduce = typeof window.matchMedia === 'function' && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
      window.scrollTo({ top: el.getBoundingClientRect().top + window.scrollY - 80, behavior: reduce ? 'auto' : 'smooth' });
    },
    readUrlState() {
      if (this.hideSelector || typeof window === 'undefined') return;
      try {
        const p = new URLSearchParams(window.location.search);
        const code = p.get('code');
        if (code) this.selectedCode = code.split('.')[0].trim();
        const tab = p.get('tab');
        if (tab && this.dimTabs.some((t) => t.key === tab)) this.dimFilter = tab;
        const strategy = p.get('strategy');
        if (strategy && this.btStrategies.some((s) => s.key === strategy)) this.btStrategy = strategy;
        const sl = parseFloat(p.get('sl'));
        if (Number.isFinite(sl)) this.btStopLoss = Math.min(50, Math.max(0, sl));
        const tp = parseFloat(p.get('tp'));
        if (Number.isFinite(tp)) this.btTakeProfit = Math.min(500, Math.max(0, tp));
      } catch (e) {
        // 忽略格式異常的網址參數
      }
    },
    syncUrlState() {
      if (this.hideSelector || typeof window === 'undefined') return;
      try {
        const p = new URLSearchParams(window.location.search);
        if (this.selectedCode) p.set('code', String(this.selectedCode)); else p.delete('code');
        if (this.dimFilter && this.dimFilter !== 'decision') p.set('tab', this.dimFilter); else p.delete('tab');
        if (this.btStrategy && this.btStrategy !== 'macd') p.set('strategy', this.btStrategy); else p.delete('strategy');
        const sl = Number(this.btStopLoss);
        if (Number.isFinite(sl) && sl !== 8) p.set('sl', String(Math.round(sl))); else p.delete('sl');
        const tp = Number(this.btTakeProfit);
        if (Number.isFinite(tp) && tp !== 35) p.set('tp', String(Math.round(tp))); else p.delete('tp');
        const qs = p.toString();
        window.history.replaceState(null, '', `${window.location.pathname}${qs ? `?${qs}` : ''}${window.location.hash}`);
      } catch (e) {
        // 忽略無法寫入網址的環境（如 iframe 限制）
      }
    },
    readPersistedList(key) {
      try {
        const v = JSON.parse(localStorage.getItem(key) || '[]');
        return Array.isArray(v) ? v.filter((x) => typeof x === 'string').map((x) => x.split('.')[0].trim()).filter(Boolean) : [];
      } catch (e) {
        return [];
      }
    },
    persistList(key, list) {
      try {
        localStorage.setItem(key, JSON.stringify(list));
      } catch (e) {
        // 無痕模式或儲存空間不足時略過
      }
    },
    loadPersistedLists() {
      this.favorites = this.readPersistedList('stockDetail:favorites');
      this.recentStocks = this.readPersistedList('stockDetail:recent');
    },
    toggleFavorite() {
      const code = String(this.currentStock?.code || this.selectedCode || '').split('.')[0].trim();
      if (!code) return;
      this.favorites = this.favorites.includes(code)
        ? this.favorites.filter((c) => c !== code)
        : [code, ...this.favorites];
      this.persistList('stockDetail:favorites', this.favorites);
    },
    removeFavorite(code) {
      this.favorites = this.favorites.filter((c) => c !== code);
      this.persistList('stockDetail:favorites', this.favorites);
    },
    pushRecent(code) {
      const pure = String(code || '').split('.')[0].trim();
      if (!pure) return;
      this.recentStocks = [pure, ...this.recentStocks.filter((c) => c !== pure)].slice(0, 10);
      this.persistList('stockDetail:recent', this.recentStocks);
    },
    stockNameOf(code) {
      const s = this.stocks.find((x) => x.code === code);
      return s ? s.name : '';
    },
    parseChartCsv(text) {
      const parsed = Papa.parse(text, { header: true, skipEmptyLines: true }).data || [];
      const numOrNull = (v) => (v !== undefined && v !== null && v !== '' && isFinite(parseFloat(v)) ? parseFloat(v) : null);
      return parsed
        .map((r) => ({
          date: String(r.date || '').trim(),
          open: numOrNull(r.open),
          high: numOrNull(r.high),
          low: numOrNull(r.low),
          close: parseFloat(r.close),
          volume: numOrNull(r.volume) ?? 0,
          eps: numOrNull(r.eps_ttm)
        }))
        .filter((p) => p.date && isFinite(p.close));
    },
    async fetchChartPoints(code) {
      if (!code || typeof window === 'undefined') return [];
      if (this.chartCache[code]) return this.chartCache[code];
      try {
        const res = await fetch(`${import.meta.env.BASE_URL}chart_history/${code}.csv`);
        if (!res.ok) return [];
        const pts = this.parseChartCsv(await res.text());
        this.chartCache[code] = pts;
        return pts;
      } catch (e) {
        return [];
      }
    },
    async loadBenchmark() {
      const pts = await this.fetchChartPoints('0050');
      this.benchPoints = pts.length ? pts : null;
    },
    addBtCompare() {
      const code = String(this.btComparePick || '').split('.')[0].trim();
      if (!code || this.btCompareCodes.length >= 5) return;
      if (code === this.currentStock?.code || this.btCompareCodes.includes(code)) return;
      this.btCompareCodes.push(code);
      this.btComparePick = '';
      this.loadBtCompare(code);
    },
    removeBtCompare(code) {
      this.btCompareCodes = this.btCompareCodes.filter((c) => c !== code);
    },
    async loadBtCompare(code) {
      if (this.btCompareCache[code]) return;
      this.btCompareLoading = true;
      try {
        const pts = await this.fetchChartPoints(code);
        this.btCompareCache = { ...this.btCompareCache, [code]: pts };
      } finally {
        this.btCompareLoading = false;
      }
    },
    async loadDetailsJson() {
      this.loadError = '';
      try {
        const url = `${import.meta.env.BASE_URL}Stock_GVI_Details.json`;
        const res = await fetch(url);
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const json = await res.json();
        this.stocks = json.stocks || [];
      } catch (e) {
        console.error('StockDetailView load error:', e);
        this.loadError = e?.message || '資料格式錯誤';
        this.stocks = [];
      } finally {
        this.loading = false;
      }
    },
    onSearchBlur() {
      setTimeout(() => {
        this.dropdownOpen = false;
      }, 150);
    },
    resetDynamicInputs() {
      this.customFairPrice = this.defaultFairPrice;
      this.trailPctInput = 10;
    },
    async loadChartHistory(code) {
      if (!code || typeof window === 'undefined') return;
      if (this.chartCache[code]) {
        this.chartPoints = this.chartCache[code];
        return;
      }
      this.chartLoading = true;
      try {
        const url = `${import.meta.env.BASE_URL}chart_history/${code}.csv`;
        const res = await fetch(url);
        if (!res.ok) {
          this.chartPoints = [];
          return;
        }
        const text = await res.text();
        const pts = this.parseChartCsv(text);
        this.chartCache[code] = pts;
        this.chartPoints = pts;
      } catch (e) {
        this.chartPoints = [];
      } finally {
        this.chartLoading = false;
      }
    },
    async loadChipHistory(code) {
      if (!code || typeof window === 'undefined') return;
      if (this.chipCache[code]) {
        this.chipRows = this.chipCache[code];
        return;
      }
      this.chipLoading = true;
      try {
        const url = `${import.meta.env.BASE_URL}chip_history/${code}.csv`;
        const res = await fetch(url);
        if (!res.ok) {
          this.chipRows = [];
          return;
        }
        const text = await res.text();
        const parsed = Papa.parse(text, { header: true, skipEmptyLines: true }).data || [];
        const numOrNull = (v) => (v !== undefined && v !== null && v !== '' && isFinite(parseFloat(v)) ? parseFloat(v) : null);
        const rows = parsed
          .map((r) => ({
            date: String(r.date || '').trim(),
            volume: numOrNull(r.volume_lots),
            trades: numOrNull(r.trades),
            avgLots: numOrNull(r.avg_lots),
            amountYi: numOrNull(r.amount_yi),
            foreign: numOrNull(r.foreign_lots),
            trust: numOrNull(r.trust_lots),
            dealer: numOrNull(r.dealer_lots),
            instTotal: numOrNull(r.inst_total_lots),
            marginChg: numOrNull(r.margin_chg),
            marginBal: numOrNull(r.margin_bal),
            shortChg: numOrNull(r.short_chg),
            shortBal: numOrNull(r.short_bal),
            shortRatio: numOrNull(r.short_margin_ratio)
          }))
          .filter((r) => r.date);
        this.chipCache[code] = rows;
        this.chipRows = rows;
      } catch (e) {
        this.chipRows = [];
      } finally {
        this.chipLoading = false;
      }
    },
    async loadChipSummary() {
      if (this.chipSummaryLoaded || typeof window === 'undefined') return;
      try {
        const res = await fetch(`${import.meta.env.BASE_URL}chip_history_summary.json`);
        if (res.ok) {
          const json = await res.json();
          this.chipSummaryMap = json.stocks || {};
        }
      } catch (e) {
        this.chipSummaryMap = {};
      } finally {
        this.chipSummaryLoaded = true;
      }
    },
    async loadThreeFactor() {
      if (this.threeFactorLoaded || typeof window === 'undefined') return;
      try {
        const res = await fetch(`${import.meta.env.BASE_URL}Stock_GVI_ThreeFactor.csv`);
        if (res.ok) {
          const text = (await res.text()).replace(/^\uFEFF/, '');
          const parsed = Papa.parse(text, { header: true, skipEmptyLines: true });
          const map = {};
          parsed.data.forEach((r) => {
            const code = String(r['證券代號'] || '').split('.')[0];
            if (code) map[code] = { ...r, code };
          });
          this.threeFactorMap = map;
        }
      } catch (e) {
        this.threeFactorMap = {};
      } finally {
        this.threeFactorLoaded = true;
      }
    },
    gviLink(page) {
      return `${import.meta.env.BASE_URL}${page}`;
    },
    gviNum(v, digits = 2) {
      if (v === undefined || v === null || v === '') return '-';
      const n = Number(v);
      return Number.isFinite(n) ? n.toFixed(digits) : '-';
    },
    gviPct(v) {
      if (v === undefined || v === null || v === '') return '-';
      const n = Number(v);
      return Number.isFinite(n) ? `${(n * 100).toFixed(2)}%` : '-';
    },
    showDim(dim) {
      return this.dimFilter === 'all' || this.dimFilter === dim;
    },
    resetExtraFilters() {
      this.onlyThreeUp = false;
      this.onlyTripleSignal = false;
      this.onlyFiveValue = false;
      this.onlyEmilyGood = false;
      this.onlyZuluStrong = false;
    },
    gradeTone(score) {
      return gradeOf(score).tone;
    },
    gradeLabel(score) {
      const g = gradeOf(score);
      return `${g.letter} · ${g.label}`;
    },
    chipSigned(v) {
      if (v === null || v === undefined) return '-';
      return (v > 0 ? '+' : '') + Number(v).toLocaleString('zh-TW');
    },
    chipNum(v, digits = 0) {
      if (v === null || v === undefined) return '-';
      return Number(v).toLocaleString('zh-TW', { minimumFractionDigits: digits, maximumFractionDigits: digits });
    },
    chipCls(v) {
      if (v > 0) return 'chip-up';
      if (v < 0) return 'chip-down';
      return '';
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
      this.pushRecent(this.selectedCode);
      this.dropdownOpen = false;
      this.searchQuery = '';
      this.$emit('select-stock', this.selectedCode);
      if (typeof window !== 'undefined') {
        this.$nextTick(() => this.scrollToTop());
      }
    },
    selectHighlighted() {
      const list = this.filteredStocks.slice(0, 20);
      if (!list.length) return;
      const idx = Math.min(Math.max(this.dropdownIndex, 0), list.length - 1);
      this.selectStock(list[idx].code);
    },
    moveDropdown(delta) {
      const n = Math.min(this.filteredStocks.length, 20);
      if (!n) return;
      this.dropdownOpen = true;
      this.dropdownIndex = (this.dropdownIndex + delta + n) % n;
      this.$nextTick(() => {
        const el = this.$refs.dropdown?.children[this.dropdownIndex];
        if (el && typeof el.scrollIntoView === 'function') el.scrollIntoView({ block: 'nearest' });
      });
    },
    stepStock(delta) {
      if (!this.visibleStocks.length) return;
      const next = (this.currentIndex + delta + this.visibleStocks.length) % this.visibleStocks.length;
      this.selectStock(this.visibleStocks[next].code);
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
    fmtDeltaPt(v) {
      if (v === null || v === undefined || v === '' || isNaN(Number(v))) return '-';
      const n = Number(v);
      const arrow = n > 0 ? '▲' : (n < 0 ? '▼' : '');
      return `${arrow}${n > 0 ? '+' : ''}${n.toFixed(2)}%`;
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
    },
    macdBadgeClass(tone) {
      if (tone === 'bull') return 'up-badge';
      if (tone === 'bear') return 'down-badge';
      if (tone === 'caution') return 'excl-warn-badge';
      return 'good-badge';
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

.dropdown-item.selected {
  box-shadow: inset 3px 0 0 var(--vp-c-brand-1, #2563eb);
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

.stock-select {
  padding: 9px 12px;
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg, #fff);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 13px;
  font-weight: 600;
  min-width: 190px;
  cursor: pointer;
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

.grid-2.single-col {
  grid-template-columns: 1fr;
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
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 10px;
}

@media (max-width: 640px) {
  .fin-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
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

/* 本益比河流圖 */
.river-section {
  margin-top: 20px;
  padding-top: 16px;
  border-top: 1px dashed var(--vp-c-divider, #cbd5e1);
}

.river-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 10px;
}

.river-svg {
  width: 100%;
  height: auto;
  display: block;
  background: var(--vp-c-bg-soft, #f8fafc);
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.svg-grid { stroke: var(--vp-c-divider, #e2e8f0); stroke-width: 1; }
.svg-axis { stroke: var(--vp-c-text-3, #94a3b8); stroke-width: 1; }
.svg-tick { fill: var(--vp-c-text-2, #64748b); font-size: 11px; }
.svg-close { fill: none; stroke: var(--vp-c-text-1, #0f172a); stroke-width: 2.2; }
.svg-wma60 { fill: none; stroke: #7c3aed; stroke-width: 1.8; opacity: 0.9; }
.svg-fair-line { stroke: #2563eb; stroke-width: 1.8; stroke-dasharray: 6 4; }
.svg-trail-line { stroke: #ea580c; stroke-width: 1.8; stroke-dasharray: 3 3; }
.svg-line-label { font-size: 11px; font-weight: 700; }
.fair-lbl { fill: #2563eb; }
.trail-lbl { fill: #ea580c; }

.river-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  margin-top: 10px;
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
}

.river-legend i {
  display: inline-block;
  width: 12px;
  height: 10px;
  border-radius: 2px;
  margin-right: 5px;
  vertical-align: middle;
}

.line-swatch { height: 3px !important; width: 16px !important; }
.close-sw { background: #0f172a; }
.wma60-sw { background: #7c3aed; }
.fair-sw { background: #2563eb; }
.trail-sw { background: #ea580c; }
.ma5-sw { background: #f59e0b; }
.ma20-sw { background: #2563eb; }
.kline-sw-up, .kline-sw-down { width: 12px; height: 10px; }
.kline-sw-up { background: #d92d20; }
.kline-sw-down { background: #12805c; }
.svg-ma5 { fill: none; stroke: #f59e0b; stroke-width: 1.6; }
.svg-ma20 { fill: none; stroke: #2563eb; stroke-width: 1.6; }
.kline-note { margin: 8px 0 0; font-size: 12px; color: var(--vp-c-text-2, #64748b); }
.chip-table-scroll { overflow-x: auto; }
.chip-table { width: 100%; border-collapse: collapse; font-size: 12px; font-variant-numeric: tabular-nums; }
.chip-table th, .chip-table td { border: 1px solid var(--vp-c-divider, #e2e8f0); padding: 4px 6px; text-align: right; white-space: nowrap; }
.chip-table th { text-align: center; font-weight: 700; background: var(--vp-c-bg-soft, #f8fafc); }
.chip-table .chip-date { text-align: left; }
.chip-up { color: #d92d20; }
.chip-down { color: #12805c; }

/* 動態出場試算面板 */
.dynamic-card {
  border-left: 4px solid #7c3aed;
}

.sim-controls {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
  gap: 14px;
  margin-bottom: 14px;
  padding: 14px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.sim-field {
  display: flex;
  flex-direction: column;
  gap: 6px;
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
  font-weight: 600;
}

.sim-input-row {
  display: flex;
  gap: 6px;
}

.sim-input {
  width: 100%;
  padding: 7px 10px;
  border-radius: 8px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg, #fff);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 14px;
  font-weight: 600;
}

.sim-reset-btn {
  padding: 6px 10px;
  border-radius: 8px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg, #fff);
  color: var(--vp-c-text-2, #475569);
  font-size: 12px;
  cursor: pointer;
  white-space: nowrap;
}

.sim-reset-btn:hover {
  border-color: #2563eb;
  color: #2563eb;
}

.sim-range {
  width: 100%;
  accent-color: #7c3aed;
  margin-top: 6px;
}

.dynamic-banner {
  padding: 14px 16px;
  border-radius: 10px;
  margin-bottom: 14px;
  border-left: 4px solid #64748b;
  background: var(--vp-c-bg-soft, #f8fafc);
}

.dynamic-banner.zone-undervalued { border-left-color: #10b981; background: rgba(16, 185, 129, 0.08); }
.dynamic-banner.zone-tracking_safe { border-left-color: #eab308; background: rgba(234, 179, 8, 0.09); }
.dynamic-banner.zone-trail_triggered { border-left-color: #f97316; background: rgba(249, 115, 22, 0.1); }
.dynamic-banner.zone-below_wma60 { border-left-color: #ef4444; background: rgba(239, 68, 68, 0.1); }

.banner-status {
  font-size: 15px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
  margin-bottom: 4px;
}

.banner-advice {
  font-size: 13px;
  color: var(--vp-c-text-2, #334155);
  line-height: 1.5;
}

.banner-cost-note {
  margin-top: 8px;
  padding-top: 8px;
  border-top: 1px dashed var(--vp-c-divider, #cbd5e1);
  font-size: 12px;
  font-weight: 600;
  color: var(--vp-c-text-1, #0f172a);
}

.dynamic-metrics-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
  gap: 10px;
}

.m-sub {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.bt-compare-table {
  margin-bottom: 12px !important;
}

/* 排除開關與優先買進快選列 */
.exclude-toggle {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 7px 12px;
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg-soft, #f8fafc);
  font-size: 12px;
  font-weight: 600;
  color: var(--vp-c-text-1, #0f172a);
  cursor: pointer;
  user-select: none;
}

.excl-count {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
  font-weight: 500;
}

.excl-warn-badge {
  background: rgba(239, 68, 68, 0.16);
  color: #b91c1c;
  border: 1px solid rgba(239, 68, 68, 0.35);
}

.quick-buy-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 12px 14px;
  border-radius: 12px;
  background: linear-gradient(90deg, rgba(239, 68, 68, 0.06), rgba(37, 99, 235, 0.05));
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.qb-label {
  font-size: 12px;
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
  white-space: nowrap;
}

.qb-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.qb-chip {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 5px 10px;
  border-radius: 999px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg, #ffffff);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 12px;
  cursor: pointer;
  transition: all 0.15s;
}

.qb-chip:hover {
  border-color: #2563eb;
  transform: translateY(-1px);
}

.qb-chip.qb-strong {
  border-color: #ef4444;
  background: rgba(239, 68, 68, 0.08);
}

.qb-chip.qb-strong .qb-tag {
  color: #dc2626;
  font-weight: 800;
}

.qb-chip .qb-tag {
  font-size: 11px;
  font-weight: 700;
  color: #2563eb;
}

.qb-chip .qb-code {
  font-weight: 700;
}

.qb-chip .qb-gvi {
  font-size: 11px;
  font-weight: 600;
  color: var(--vp-c-text-2, #475569);
  background: var(--vp-c-bg-soft, #f1f5f9);
  padding: 1px 6px;
  border-radius: 6px;
}

.qb-chip.qb-active .qb-gvi {
  background: rgba(255, 255, 255, 0.2);
  color: #ffffff;
}

.qb-chip.qb-active {
  background: #2563eb;
  border-color: #2563eb;
  color: #ffffff;
}

.qb-chip.qb-active .qb-tag {
  color: #fde047;
}

/* TDCC 近 2 個月趨勢圖 */
.tdcc-trend-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 8px;
}

.tdcc-sig-badge {
  font-size: 11px;
  font-weight: 700;
  padding: 2px 9px;
  border-radius: 999px;
}

.tdcc-delta-row {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  font-size: 12px;
  margin-bottom: 8px;
  color: var(--vp-c-text-2, #475569);
}

.tdcc-svg {
  width: 100%;
  height: auto;
  display: block;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 8px;
}

.tdcc-big-line { fill: none; stroke: #ef4444; stroke-width: 2.2; }
.tdcc-ret-line { fill: none; stroke: #64748b; stroke-width: 1.8; stroke-dasharray: 4 3; }
.tdcc-big-txt { fill: #dc2626 !important; font-weight: 600; }
.tdcc-ret-txt { fill: #64748b !important; }

.tdcc-legend {
  display: flex;
  gap: 14px;
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
  margin: 6px 0 10px;
}

.tdcc-hint-box {
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
  background: var(--vp-c-bg-soft, #f8fafc);
  border-left: 3px solid #3b82f6;
  padding: 8px 10px;
  border-radius: 6px;
  margin-bottom: 10px;
  line-height: 1.5;
}

.tdcc-table-scroll {
  max-height: 220px;
  overflow-y: auto;
}

/* 6 大獲利能力重點卡 */
.profit6-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 10px;
  margin-bottom: 14px;
}

@media (max-width: 900px) {
  .profit6-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 560px) {
  .profit6-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}

.profit6-card {
  padding: 12px 14px;
  border-radius: 10px;
  background: linear-gradient(135deg, rgba(37, 99, 235, 0.05), var(--vp-c-bg-soft, #f8fafc));
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-top: 3px solid #2563eb;
}

.p6-title {
  font-size: 12px;
  font-weight: 700;
  color: var(--vp-c-text-2, #475569);
}

.p6-val {
  font-size: 20px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
  margin: 4px 0;
}

.p6-desc {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
  line-height: 1.4;
}

/* 同業 PK 比較表 */
.pk-section {
  margin-top: 18px;
  padding-top: 16px;
  border-top: 1px dashed var(--vp-c-divider, #cbd5e1);
}

.pk-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px;
  margin-bottom: 12px;
}

.pk-picker {
  display: flex;
  align-items: center;
  gap: 8px;
}

.pk-picker-label {
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
  font-weight: 600;
}

.pk-select {
  padding: 6px 10px;
  border-radius: 8px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg, #fff);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 12px;
  font-weight: 600;
  min-width: 220px;
  cursor: pointer;
}

.pk-table-wrap {
  overflow-x: auto;
}

.pk-metric-col {
  text-align: left !important;
  width: 38%;
}

.pk-win {
  background: rgba(16, 185, 129, 0.12);
  font-weight: 700;
  color: #047857 !important;
}

.pk-trophy {
  margin-left: 4px;
  font-size: 12px;
}

/* 三率三升樣式 */
.three-up-toggle {
  border-color: rgba(234, 88, 12, 0.45);
}

.three-up-badge {
  background: linear-gradient(135deg, rgba(239, 68, 68, 0.16), rgba(245, 158, 11, 0.18));
  color: #c2410c;
  border: 1px solid rgba(234, 88, 12, 0.35);
}

.qb-3up {
  font-size: 10px;
  font-weight: 700;
  color: #c2410c;
  background: rgba(251, 146, 60, 0.18);
  padding: 1px 5px;
  border-radius: 6px;
}

.qb-chip.qb-active .qb-3up {
  background: rgba(255, 255, 255, 0.25);
  color: #fef08a;
}

.three-rates-box {
  margin-top: 16px;
  padding: 14px;
  border-radius: 10px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.tr-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 10px;
}

.tr-delta-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
  gap: 10px;
  margin-bottom: 12px;
}

.tr-delta-pill {
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 8px;
  padding: 9px 12px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.tr-delta-vals {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
}

.tr-sep {
  color: var(--vp-c-text-3, #94a3b8);
}

.latest-q-tag {
  margin-left: 6px;
  font-size: 10px;
  font-weight: 700;
  padding: 1px 5px;
  border-radius: 4px;
  background: rgba(37, 99, 235, 0.14);
  color: #2563eb;
}

/* 每月營收趨勢圖與明細表 */
.rev-badges {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}

.rev-svg {
  width: 100%;
  height: auto;
  display: block;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 10px;
}

.rev-yoy-line {
  fill: none;
  stroke: #ea580c;
  stroke-width: 2.2;
}

.rev-yoy-lbl {
  fill: #ea580c !important;
  font-weight: 600;
}

.rev-zero-line {
  stroke: #94a3b8;
  stroke-width: 1;
  stroke-dasharray: 4 3;
}

.rev-table-scroll {
  margin-top: 12px;
  max-height: 260px;
  overflow-y: auto;
}

/* 三線同出策略卡片與雷達列 */
.triple-sig-toggle {
  border-color: rgba(16, 185, 129, 0.5);
}

.triple-radar-bar {
  background: linear-gradient(90deg, rgba(16, 185, 129, 0.08), rgba(245, 158, 11, 0.06));
}

.triple-hit-badge {
  background: linear-gradient(135deg, rgba(16, 185, 129, 0.2), rgba(59, 130, 246, 0.18));
  color: #047857;
  border: 1px solid rgba(16, 185, 129, 0.45);
  font-weight: 700;
}

.qb-triple {
  font-size: 10px;
  font-weight: 700;
  color: #047857;
  background: rgba(16, 185, 129, 0.18);
  padding: 1px 5px;
  border-radius: 6px;
}

.qb-triple-hit {
  border-color: #10b981;
  background: rgba(16, 185, 129, 0.08);
}

.triple-card {
  border-left: 4px solid #10b981;
}

.triple-check-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
  gap: 10px;
  margin-bottom: 12px;
}

.triple-pill {
  padding: 11px 13px;
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  background: var(--vp-c-bg-soft, #f8fafc);
}

.triple-pill.tp-pass {
  border-color: rgba(16, 185, 129, 0.55);
  background: rgba(16, 185, 129, 0.08);
}

.tp-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 6px;
  margin-bottom: 4px;
}

.tp-name {
  font-size: 12px;
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
}

.tp-state {
  font-size: 11px;
  font-weight: 700;
  color: var(--vp-c-text-3, #64748b);
}

.triple-pill.tp-pass .tp-state {
  color: #059669;
}

.tp-val {
  font-size: 16px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
  margin: 2px 0;
}

.tp-desc {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.triple-bt-row {
  display: flex;
  flex-wrap: wrap;
  gap: 14px;
  padding: 10px 14px;
  border-radius: 8px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
}

.triple-bt-row b {
  color: var(--vp-c-text-1, #0f172a);
}

/* 河流圖 PE/PB 切換 & TDCC 比重/增減切換 */
.river-title-wrap {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px;
}

.mode-switch {
  display: inline-flex;
  background: var(--vp-c-bg-soft, #f1f5f9);
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  border-radius: 8px;
  padding: 2px;
  gap: 2px;
}

.ms-btn {
  padding: 3px 10px;
  border: none;
  border-radius: 6px;
  background: transparent;
  color: var(--vp-c-text-2, #475569);
  font-size: 11px;
  font-weight: 700;
  cursor: pointer;
}

.ms-btn.active {
  background: #2563eb;
  color: #ffffff;
}

.tdcc-table-mode-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 8px;
}

/* 杜邦分析拆解卡 */
.dupont-box {
  margin-top: 16px;
  padding: 14px;
  border-radius: 10px;
  background: linear-gradient(135deg, rgba(37, 99, 235, 0.05), rgba(16, 185, 129, 0.05));
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.dupont-formula {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
}

.dp-cell {
  flex: 1;
  min-width: 115px;
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 10px;
  padding: 10px 12px;
  text-align: center;
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.dp-cell.dp-result {
  border-color: #2563eb;
  background: rgba(37, 99, 235, 0.06);
}

.dp-lbl {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
  font-weight: 600;
}

.dp-val {
  font-size: 18px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.dp-hint {
  font-size: 10px;
  color: var(--vp-c-text-3, #94a3b8);
}

.dp-op {
  font-size: 20px;
  font-weight: 800;
  color: var(--vp-c-text-2, #64748b);
}

/* 癌爸型態：低檔盤整 × 試盤出量 × 爆量起漲 */
.base-breakout-strip {
  margin-top: 10px;
  padding: 10px 14px;
  border-radius: 9px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-left: 4px solid #64748b;
  background: var(--vp-c-bg-soft, #f8fafc);
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.base-breakout-strip.bb-breakout {
  border-left-color: #ef4444;
  background: rgba(239, 68, 68, 0.07);
}

.base-breakout-strip.bb-trial_vol {
  border-left-color: #2563eb;
  background: rgba(37, 99, 235, 0.06);
}

.base-breakout-strip.bb-consolidating {
  border-left-color: #f59e0b;
  background: rgba(245, 158, 11, 0.06);
}

.bb-left {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  font-size: 12px;
}

.bb-title {
  color: var(--vp-c-text-2, #475569);
  font-weight: 600;
}

.bb-status {
  color: var(--vp-c-text-1, #0f172a);
}

.bb-metrics {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
}

.bb-metrics b {
  color: var(--vp-c-text-1, #0f172a);
}

/* 價值五條件檢核 */
.fv-toggle {
  border-color: rgba(139, 92, 246, 0.5);
}

.fv5-badge {
  background: rgba(139, 92, 246, 0.18);
  color: #6d28d9;
  border: 1px solid rgba(139, 92, 246, 0.4);
  font-weight: 700;
}

.fv-card-box {
  margin-bottom: 14px;
  padding: 12px 14px;
  border-radius: 10px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-left: 4px solid #7c3aed;
}

.fv-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
  gap: 8px;
}

.fv-pill {
  background: var(--vp-c-bg, #fff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 8px;
  padding: 9px 11px;
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.fv-pill.fv-pass {
  border-color: rgba(124, 58, 237, 0.45);
  background: rgba(124, 58, 237, 0.05);
}

.fv-t {
  font-size: 11px;
  font-weight: 700;
  color: var(--vp-c-text-2, #475569);
}

.fv-v {
  font-size: 15px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.fv-sub {
  font-size: 10px;
  color: var(--vp-c-text-3, #64748b);
  line-height: 1.3;
}

/* 艾蜜莉 10 大企業體質檢核表 */
.emily-toggle {
  border-color: rgba(14, 165, 233, 0.5);
}

.emily-box {
  margin-top: 16px;
  padding: 14px;
  border-radius: 10px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-left: 4px solid #0284c7;
}

.emily-table td {
  font-size: 12px;
}

.em-std {
  text-align: left !important;
  color: var(--vp-c-text-3, #64748b);
}

.em-val {
  text-align: left !important;
  color: var(--vp-c-text-1, #0f172a);
  font-weight: 600;
}

.em-tag {
  display: inline-block;
  font-size: 11px;
  font-weight: 700;
  padding: 2px 8px;
  border-radius: 999px;
  white-space: nowrap;
}

.em-pass { background: rgba(16, 185, 129, 0.14); color: #059669; }
.em-fail { background: rgba(239, 68, 68, 0.12); color: #dc2626; }
.em-na   { background: var(--vp-c-bg-mute, #e2e8f0); color: #64748b; }

/* 祖魯法則樣式 */
.zulu-toggle {
  border-color: rgba(217, 119, 6, 0.5);
}

.zulu-box {
  margin-top: 16px;
  padding: 14px;
  border-radius: 10px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-left: 4px solid #d97706;
}

/* 📊 MACD 多空動能與轉折分析 */
.macd-card {
  border-left: 4px solid #2563eb;
}

.macd-banner {
  padding: 12px 14px;
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-left: 4px solid #64748b;
  background: var(--vp-c-bg-soft, #f8fafc);
  margin-bottom: 14px;
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.macd-banner.mtone-bull {
  border-left-color: #dc2626;
  background: rgba(220, 38, 38, 0.06);
}

.macd-banner.mtone-watch {
  border-left-color: #2563eb;
  background: rgba(37, 99, 235, 0.06);
}

.macd-banner.mtone-caution {
  border-left-color: #d97706;
  background: rgba(217, 119, 6, 0.08);
}

.macd-banner.mtone-bear {
  border-left-color: #059669;
  background: rgba(5, 150, 105, 0.07);
}

.macd-banner-head {
  font-size: 14px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.macd-banner-advice {
  font-size: 13px;
  color: var(--vp-c-text-2, #334155);
  line-height: 1.5;
}

.macd-banner-note {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
  margin-top: 2px;
}

.macd-core-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
  gap: 10px;
  margin-bottom: 14px;
}

.macd-pill,
.mc-item {
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-top: 3px solid #94a3b8;
  border-radius: 10px;
  padding: 11px 13px;
  display: flex;
  flex-direction: column;
  gap: 5px;
}

.macd-pill.mp-bull,
.mc-item.mp-bull {
  border-top-color: #dc2626;
}

.macd-pill.mp-watch,
.mc-item.mp-watch {
  border-top-color: #2563eb;
}

.macd-pill.mp-caution,
.mc-item.mp-caution {
  border-top-color: #d97706;
}

.macd-pill.mp-bear,
.mc-item.mp-bear {
  border-top-color: #059669;
}

.mp-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.mp-label {
  font-size: 11px;
  font-weight: 700;
  color: var(--vp-c-text-2, #475569);
}

.mp-num {
  font-size: 11px;
  color: var(--vp-c-text-2, #475569);
}

.mp-main {
  font-size: 14px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.mp-desc {
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
  line-height: 1.45;
}

.mp-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
  margin-top: 2px;
}

.mp-meta b {
  color: var(--vp-c-text-1, #0f172a);
}

.macd-mini-bars {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 5px;
  margin-top: 2px;
}

.mini-bars-lbl {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.mini-osc-chip {
  font-size: 10px;
  padding: 2px 6px;
  border-radius: 6px;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
}

.mini-osc-chip.osc-red {
  background: rgba(220, 38, 38, 0.1);
  color: #b91c1c;
}

.mini-osc-chip.osc-green {
  background: rgba(5, 150, 105, 0.12);
  color: #047857;
}

.macd-chart-wrap {
  margin-bottom: 14px;
}

.svg-panel-tag {
  fill: var(--vp-c-text-3, #64748b);
  font-size: 11px;
  font-weight: 700;
}

.svg-macd-ma20 {
  fill: none;
  stroke: #2563eb;
  stroke-width: 1.5;
  opacity: 0.9;
}

.svg-macd-ma60 {
  fill: none;
  stroke: #7c3aed;
  stroke-width: 1.5;
  opacity: 0.85;
}

.svg-resist-line {
  stroke: #ef4444;
  stroke-width: 1.2;
  stroke-dasharray: 4 3;
  opacity: 0.75;
}

.svg-support-line {
  stroke: #059669;
  stroke-width: 1.2;
  stroke-dasharray: 4 3;
  opacity: 0.75;
}

.resist-lbl {
  fill: #dc2626;
}

.support-lbl {
  fill: #059669;
}

.svg-zero-axis {
  stroke: var(--vp-c-text-2, #475569);
  stroke-width: 1.2;
  stroke-dasharray: 4 3;
}

.svg-zero-lbl {
  fill: var(--vp-c-text-2, #475569);
  font-size: 10px;
  font-weight: 700;
}

.svg-dif-line {
  fill: none;
  stroke: #f59e0b;
  stroke-width: 1.8;
}

.svg-macd-line {
  fill: none;
  stroke: #2563eb;
  stroke-width: 1.8;
}

.svg-cross-mark {
  font-size: 10px;
  font-weight: 800;
}

.ma20-sw { background: #2563eb; }
.dif-sw { background: #f59e0b; }
.macd-sw { background: #2563eb; }

.legend-hint {
  color: var(--vp-c-text-3, #94a3b8);
  font-size: 11px;
}

.macd-confirm-section {
  margin-bottom: 14px;
}

.macd-confirm-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(230px, 1fr));
  gap: 10px;
  margin-top: 8px;
}

.mc-title {
  font-size: 11px;
  font-weight: 700;
  color: var(--vp-c-text-2, #475569);
}

.mc-status {
  font-size: 13px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.mc-detail {
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
  line-height: 1.45;
}

.macd-mantra-box {
  padding: 12px 14px;
  border-radius: 10px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.mantra-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 8px;
  margin-top: 8px;
}

.mantra-pill {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 7px 10px;
  border-radius: 8px;
  font-size: 12px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  background: var(--vp-c-bg, #ffffff);
  color: var(--vp-c-text-3, #64748b);
}

.mantra-pill.mantra-active {
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
}

.mantra-pill.mact-bull {
  border-color: rgba(220, 38, 38, 0.45);
  background: rgba(220, 38, 38, 0.08);
}

.mantra-pill.mact-watch {
  border-color: rgba(37, 99, 235, 0.45);
  background: rgba(37, 99, 235, 0.08);
}

.mantra-pill.mact-caution {
  border-color: rgba(217, 119, 6, 0.5);
  background: rgba(217, 119, 6, 0.1);
}

.mantra-pill.mact-bear {
  border-color: rgba(5, 150, 105, 0.5);
  background: rgba(5, 150, 105, 0.1);
}

.mantra-dot {
  font-size: 10px;
}

.mantra-now {
  margin-left: auto;
  font-size: 10px;
  padding: 1px 6px;
  border-radius: 999px;
  background: rgba(15, 23, 42, 0.1);
  color: var(--vp-c-text-1, #0f172a);
  white-space: nowrap;
}

/* === 三面向評分總覽 === */
.score-card {
  border-left: 4px solid #7c3aed;
}

.score-top {
  display: grid;
  grid-template-columns: 210px 1fr;
  gap: 16px;
  margin-bottom: 16px;
}

.score-total-box {
  border-radius: 12px;
  padding: 14px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  background: var(--vp-c-bg-soft, #f8fafc);
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.score-total-label {
  font-size: 12px;
  font-weight: 700;
  color: var(--vp-c-text-2, #475569);
}

.score-total-value {
  font-size: 44px;
  font-weight: 800;
  line-height: 1.05;
}

.score-total-grade {
  font-size: 14px;
  font-weight: 800;
}

.score-total-verdict {
  font-size: 12px;
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
}

.score-total-text {
  font-size: 11px;
  line-height: 1.5;
  color: var(--vp-c-text-2, #64748b);
}

.score-dims {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px;
}

.score-dim-card {
  border-radius: 10px;
  padding: 10px 12px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  background: var(--vp-c-bg-soft, #f8fafc);
}

.sd-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 6px;
}

.sd-name {
  font-size: 13px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.sd-weight {
  font-size: 10px;
  color: var(--vp-c-text-3, #64748b);
  white-space: nowrap;
}

.sd-score-row {
  display: flex;
  align-items: baseline;
  gap: 8px;
  margin: 4px 0;
}

.sd-score {
  font-size: 28px;
  font-weight: 800;
  line-height: 1;
}

.sd-grade {
  font-size: 11px;
  font-weight: 700;
}

.score-bar {
  height: 6px;
  border-radius: 999px;
  background: rgba(148, 163, 184, 0.25);
  overflow: hidden;
}

.score-bar-fill {
  height: 100%;
  border-radius: 999px;
  background: currentColor;
}

.sd-desc {
  font-size: 10px;
  line-height: 1.4;
  color: var(--vp-c-text-3, #64748b);
  margin-top: 6px;
}

.score-breakdown-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px;
}

.score-bd-card {
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 10px;
  padding: 10px 12px;
}

.score-bd-title {
  font-size: 12px;
  font-weight: 800;
  margin-bottom: 8px;
  color: var(--vp-c-text-1, #0f172a);
}

.score-bd-row {
  margin-bottom: 9px;
}

.sbr-head {
  display: flex;
  justify-content: space-between;
  gap: 6px;
  font-size: 11px;
}

.sbr-label {
  color: var(--vp-c-text-2, #475569);
}

.sbr-score {
  font-weight: 800;
}

.sbr-bar-wrap {
  height: 4px;
  border-radius: 999px;
  background: rgba(148, 163, 184, 0.22);
  overflow: hidden;
  margin: 3px 0;
}

.sbr-bar {
  height: 100%;
  border-radius: 999px;
  background: currentColor;
}

.sbr-val {
  font-size: 10px;
  line-height: 1.4;
  color: var(--vp-c-text-3, #64748b);
  word-break: break-word;
}

.score-rank-wrap {
  margin-top: 14px;
}

.score-rank-title {
  font-size: 12px;
  font-weight: 800;
  margin-bottom: 6px;
  color: var(--vp-c-text-1, #0f172a);
}

.score-rank-table tbody tr {
  cursor: pointer;
}

.score-rank-table tbody tr:hover {
  background: rgba(124, 58, 237, 0.08);
}

.score-rank-table tbody tr.rk-current {
  background: rgba(124, 58, 237, 0.15);
  font-weight: 700;
}

.dim-tab-bar {
  position: sticky;
  top: 0;
  z-index: 20;
  background: var(--vp-c-bg, #ffffff);
  border-bottom: 1px solid var(--vp-c-divider, #e2e8f0);
  padding: 8px 2px;
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin: 4px 0 2px;
}

.dim-tab {
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg-soft, #f8fafc);
  color: var(--vp-c-text-2, #475569);
  border-radius: 999px;
  padding: 5px 12px;
  font-size: 12px;
  font-weight: 700;
  cursor: pointer;
}

.dim-tab.active {
  background: #7c3aed;
  border-color: #7c3aed;
  color: #ffffff;
}

.dim-tab-hint {
  margin-left: auto;
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.st-strong { color: #d92d20; }
.st-good { color: #ea580c; }
.st-ok { color: #ca8a04; }
.st-neutral { color: #64748b; }
.st-weak { color: #0d9488; }
.st-bad { color: #12805c; }

/* ====== 精簡單列搜尋 + 可收合篩選抽屜 ====== */
.top-control-wrap {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.filter-drawer-btn {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 8px 12px;
  border-radius: 8px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg-soft, #f8fafc);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 13px;
  font-weight: 700;
  cursor: pointer;
  white-space: nowrap;
  transition: all 0.15s ease;
}

.filter-drawer-btn:hover,
.filter-drawer-btn.active {
  border-color: #7c3aed;
  background: rgba(124, 58, 237, 0.08);
  color: #6d28d9;
}

.fd-count {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  min-width: 18px;
  height: 18px;
  padding: 0 5px;
  border-radius: 999px;
  background: #7c3aed;
  color: #fff;
  font-size: 11px;
  font-weight: 700;
}

.fd-caret {
  font-size: 10px;
  opacity: 0.7;
}

.active-filter-strip {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  padding: 6px 10px;
  border-radius: 8px;
  background: rgba(124, 58, 237, 0.06);
  border: 1px dashed rgba(124, 58, 237, 0.3);
  font-size: 12px;
}

.afs-lbl {
  color: var(--vp-c-text-2, #475569);
  font-weight: 600;
}

.afs-chip {
  padding: 2px 8px;
  border-radius: 999px;
  background: rgba(124, 58, 237, 0.14);
  color: #6d28d9;
  font-weight: 700;
  cursor: pointer;
}

.afs-chip:hover {
  background: rgba(124, 58, 237, 0.24);
}

.afs-reset {
  margin-left: auto;
  border: none;
  background: transparent;
  color: #dc2626;
  font-size: 12px;
  font-weight: 700;
  cursor: pointer;
  padding: 2px 6px;
}

.afs-reset:hover {
  text-decoration: underline;
}

.filter-drawer-panel {
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 12px 14px;
  border-radius: 12px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.fd-toggles {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}

/* ====== Hero 燈號邊框與徽章 ====== */
.hero-tone-go { border-left: 5px solid #059669; }
.hero-tone-good { border-left: 5px solid #16a34a; }
.hero-tone-wait { border-left: 5px solid #d97706; }
.hero-tone-caution { border-left: 5px solid #ea580c; }
.hero-tone-avoid { border-left: 5px solid #dc2626; }
.hero-tone-neutral { border-left: 5px solid #64748b; }

.stance-hero-badge,
.score-hero-badge {
  font-weight: 700;
}

.st-bg-strong { background: rgba(217, 45, 32, 0.12); color: #b91c1c; }
.st-bg-good { background: rgba(234, 88, 12, 0.12); color: #c2410c; }
.st-bg-ok { background: rgba(202, 138, 4, 0.14); color: #a16207; }
.st-bg-neutral { background: rgba(100, 116, 139, 0.12); color: #475569; }
.st-bg-weak { background: rgba(13, 148, 136, 0.12); color: #0f766e; }
.st-bg-bad { background: rgba(18, 128, 92, 0.12); color: #065f46; }

/* ====== 分頁列 ====== */
.dim-tab-list {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

/* ====== 4 問實戰決策儀表板 ====== */
.decision-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
}

.dec-card {
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 16px;
  border-radius: 12px;
  background: var(--vp-c-bg-soft, #f8fafc);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-top-width: 4px;
}

.dec-border-go { border-top-color: #059669; }
.dec-border-good { border-top-color: #16a34a; }
.dec-border-wait { border-top-color: #d97706; }
.dec-border-caution { border-top-color: #ea580c; }
.dec-border-avoid { border-top-color: #dc2626; }
.dec-border-neutral { border-top-color: #64748b; }

.dec-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  flex-wrap: wrap;
}

.dec-step {
  font-size: 13px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.dec-pill {
  font-size: 11px;
  font-weight: 700;
  padding: 2px 9px;
  border-radius: 999px;
  white-space: nowrap;
}

.dtone-go { background: rgba(5, 150, 105, 0.14); color: #047857; }
.dtone-good { background: rgba(22, 163, 74, 0.14); color: #15803d; }
.dtone-wait { background: rgba(217, 119, 6, 0.14); color: #b45309; }
.dtone-caution { background: rgba(234, 88, 12, 0.14); color: #c2410c; }
.dtone-avoid { background: rgba(220, 38, 38, 0.14); color: #b91c1c; }
.dtone-neutral { background: rgba(100, 116, 139, 0.14); color: #475569; }

.dec-headline {
  font-size: 15px;
  font-weight: 800;
  line-height: 1.4;
  color: var(--vp-c-text-1, #0f172a);
}

.dec-desc {
  margin: 0;
  font-size: 13px;
  line-height: 1.55;
  color: var(--vp-c-text-2, #475569);
}

.dec-conflict-note {
  padding: 7px 10px;
  border-radius: 8px;
  background: rgba(217, 119, 6, 0.1);
  border-left: 3px solid #d97706;
  font-size: 12px;
  color: var(--vp-c-text-1, #78350f);
  line-height: 1.45;
}

.dec-foot {
  margin-top: auto;
  padding-top: 8px;
  border-top: 1px dashed var(--vp-c-divider, #cbd5e1);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  flex-wrap: wrap;
}

.dec-meta {
  font-size: 11.5px;
  color: var(--vp-c-text-3, #64748b);
  line-height: 1.4;
}

.dec-jump-btn {
  border: 1px solid rgba(124, 58, 237, 0.35);
  background: rgba(124, 58, 237, 0.08);
  color: #6d28d9;
  border-radius: 6px;
  padding: 3px 9px;
  font-size: 11.5px;
  font-weight: 700;
  cursor: pointer;
  white-space: nowrap;
}

.dec-jump-btn:hover {
  background: rgba(124, 58, 237, 0.16);
}

/* ====== ② 風報比 KPI & 橫向關鍵價位尺 ====== */
.rr-kpi-row {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 8px;
}

.rr-kpi {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 8px 10px;
  border-radius: 8px;
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.rr-lbl {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.rr-val {
  font-size: 16px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.rr-sub {
  font-size: 11px;
  font-weight: 600;
  color: var(--vp-c-text-2, #475569);
}

.rr-ruler-box {
  padding: 20px 10px 22px;
}

.rr-track {
  position: relative;
  height: 6px;
  border-radius: 999px;
  background: linear-gradient(90deg, #10b981 0%, #94a3b8 48%, #f59e0b 75%, #ef4444 100%);
}

.rr-node {
  position: absolute;
  top: 50%;
  transform: translate(-50%, -50%);
  display: flex;
  flex-direction: column;
  align-items: center;
  white-space: nowrap;
}

.rr-node-dot {
  width: 12px;
  height: 12px;
  border-radius: 50%;
  border: 2px solid #fff;
  box-shadow: 0 1px 4px rgba(0, 0, 0, 0.25);
  background: #475569;
}

.rr-node-support .rr-node-dot { background: #059669; }
.rr-node-current .rr-node-dot { background: #7c3aed; width: 14px; height: 14px; }
.rr-node-resist .rr-node-dot { background: #ea580c; }
.rr-node-target .rr-node-dot { background: #dc2626; }

.rr-node-role {
  position: absolute;
  bottom: 14px;
  font-size: 10px;
  font-weight: 700;
  color: var(--vp-c-text-2, #475569);
}

.rr-node-price {
  position: absolute;
  top: 14px;
  font-size: 10.5px;
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
}

/* ====== ③ 紅旗掃描 ====== */
.suite-chips-row {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.suite-chip {
  font-size: 11.5px;
  padding: 3px 8px;
  border-radius: 6px;
}

.redflag-list {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.redflag-item {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  padding: 7px 9px;
  border-radius: 8px;
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  font-size: 12px;
}

.rf-high { border-left: 3px solid #dc2626; }
.rf-med { border-left: 3px solid #ea580c; }
.rf-low { border-left: 3px solid #d97706; }

.rf-body {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}

.rf-title {
  color: var(--vp-c-text-1, #0f172a);
  font-size: 12px;
}

.rf-detail {
  color: var(--vp-c-text-2, #475569);
  font-size: 11.5px;
  line-height: 1.4;
}

.redflag-clean {
  padding: 10px 12px;
  border-radius: 8px;
  background: rgba(5, 150, 105, 0.08);
  color: #065f46;
  font-size: 12.5px;
  font-weight: 600;
}

/* ====== ④ 籌碼同步率 ====== */
.chip-sync-pills {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px;
}

.cs-pill {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 8px 10px;
  border-radius: 8px;
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
}

.cs-lbl {
  font-size: 11px;
  color: var(--vp-c-text-3, #64748b);
}

.cs-val {
  font-size: 14px;
  font-weight: 800;
  color: var(--vp-c-text-1, #0f172a);
}

.cs-sub {
  font-size: 11px;
  color: var(--vp-c-text-2, #475569);
}

.op-profit-card {
  margin-top: 12px;
}

.rsi-card {
  margin-top: 12px;
}

.bt-card {
  margin-top: 12px;
}

.bt-controls {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  margin-bottom: 6px;
}

.bt-param {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
  color: var(--vp-c-text-2, #475569);
}

.bt-input {
  width: 68px;
  padding: 4px 8px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  border-radius: 6px;
  background: var(--vp-c-bg, #ffffff);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 13px;
}

.bt-input:focus {
  outline: 2px solid var(--vp-c-brand-1, #2563eb);
  outline-offset: -1px;
}

.bt-param-hint {
  font-size: 11.5px;
  color: var(--vp-c-text-3, #64748b);
}

.bt-strategy-desc {
  margin: 0 0 10px;
  font-size: 12.5px;
  color: var(--vp-c-text-2, #475569);
}

.bt-kpi-grid {
  margin-bottom: 10px;
}

.bt-equity-line {
  fill: none;
  stroke: #2563eb;
  stroke-width: 1.8;
}

.bt-buyhold-line {
  fill: none;
  stroke: #94a3b8;
  stroke-width: 1.3;
  stroke-dasharray: 5 3;
}

.bt-equity-sw {
  background: #2563eb;
}

.bt-buyhold-sw {
  background: #94a3b8;
}

.bt-dot {
  display: inline-block;
  width: 8px;
  height: 8px;
  border-radius: 50%;
  margin-right: 4px;
  vertical-align: middle;
}

.bt-dot-buy {
  background: #dc2626;
}

.bt-dot-sell {
  background: #059669;
}

.bt-bench-line {
  fill: none;
  stroke: #d97706;
  stroke-width: 1.3;
  stroke-dasharray: 2 3;
}

.bt-bench-sw {
  background: #d97706;
}

.bt-compare-box {
  margin-top: 14px;
}

.bt-compare-controls {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 8px;
}

.bt-compare-select {
  max-width: 240px;
}

.fav-rec-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  padding: 6px 2px;
}

.fr-label {
  font-size: 12px;
  font-weight: 700;
  color: var(--vp-c-text-2, #475569);
  margin-right: 2px;
}

.fr-chip {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 3px 10px;
  border-radius: 999px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg-soft, #f8fafc);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 12.5px;
  cursor: pointer;
}

.fr-chip:hover {
  background: var(--vp-c-bg-mute, #e2e8f0);
}

.fr-chip.active {
  border-color: var(--vp-c-brand-1, #2563eb);
  color: var(--vp-c-brand-1, #2563eb);
  font-weight: 700;
}

.fr-fav {
  border-color: rgba(217, 119, 6, 0.45);
  color: #b45309;
}

.fr-x {
  font-size: 10px;
  opacity: 0.65;
}

.fr-x:hover {
  opacity: 1;
}

.fav-toggle-btn {
  padding: 4px 12px;
  border-radius: 999px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg-soft, #f8fafc);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 12.5px;
  font-weight: 700;
  cursor: pointer;
}

.fav-toggle-btn:hover {
  background: var(--vp-c-bg-mute, #e2e8f0);
}

.fav-toggle-btn.active {
  border-color: rgba(217, 119, 6, 0.5);
  color: #b45309;
  background: rgba(217, 119, 6, 0.1);
}

.stale-badge {
  background: rgba(217, 119, 6, 0.12);
  color: #b45309;
  border: 1px solid rgba(217, 119, 6, 0.4);
}

.rsi-banner {
  padding: 10px 14px;
  border-radius: 8px;
  border-left: 4px solid #64748b;
  background: var(--vp-c-bg-soft, #f8fafc);
  margin-bottom: 10px;
}

.rsi-banner-head {
  font-weight: 700;
  font-size: 14px;
  color: var(--vp-c-text-1, #0f172a);
}

.rsi-banner-advice {
  margin-top: 4px;
  font-size: 13px;
  line-height: 1.6;
  color: var(--vp-c-text-2, #475569);
}

.rsi-banner.rtone-bull { border-left-color: #dc2626; background: rgba(220, 38, 38, 0.06); }
.rsi-banner.rtone-bear { border-left-color: #059669; background: rgba(5, 150, 105, 0.07); }
.rsi-banner.rtone-caution { border-left-color: #d97706; background: rgba(217, 119, 6, 0.08); }
.rsi-banner.rtone-watch { border-left-color: #2563eb; background: rgba(37, 99, 235, 0.06); }

.rsi-kv-grid {
  margin-bottom: 8px;
}

.rsi-kv-grid small {
  font-size: 12px;
}

.rsi-divergence-desc {
  margin: 0 0 8px;
  font-size: 13px;
  color: #d97706;
}

.rsi-zone-hi {
  fill: rgba(220, 38, 38, 0.08);
}

.rsi-zone-lo {
  fill: rgba(5, 150, 105, 0.08);
}

.rsi-line {
  fill: none;
  stroke: #7c3aed;
  stroke-width: 1.6;
}

.rsi-dot {
  fill: #7c3aed;
}

.rsi-line-70,
.rsi-line-30 {
  stroke: #94a3b8;
  stroke-width: 1;
  stroke-dasharray: 4 3;
}

.op-kpi-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
  gap: 10px;
  margin-top: 8px;
}

.op-kpi {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 8px 10px;
  border-radius: 8px;
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  font-size: 12px;
}

.op-kpi span {
  color: var(--vp-c-text-2, #475569);
}

.op-kpi b {
  font-size: 16px;
}

.op-quarters {
  margin-top: 12px;
}

.op-q-title {
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
  margin-bottom: 6px;
}

.op-q-legend {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 12px;
  font-size: 11px;
  color: var(--vp-c-text-2, #475569);
  margin-bottom: 6px;
}

.op-sw {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
  margin-right: 4px;
  vertical-align: middle;
}

.op-sw-core { background: #2563eb; }
.op-sw-gain { background: #f59e0b; }
.op-sw-loss { background: #d92d20; }

.op-q-core {
  background: #2563eb;
  border-radius: 5px 0 0 5px;
}

.op-q-gain {
  background: #f59e0b;
}

.op-q-loss {
  background: #d92d20;
}

.op-q-val {
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  line-height: 1.2;
}

.op-q-val small {
  font-size: 10px;
}

.op-q-row {
  display: grid;
  grid-template-columns: 64px 1fr 96px;
  align-items: center;
  gap: 8px;
  font-size: 12px;
  margin-bottom: 4px;
}

.op-q-track {
  position: relative;
  height: 10px;
  border-radius: 5px;
  background: var(--vp-c-divider, #e2e8f0);
  overflow: hidden;
}

.op-q-fill {
  position: absolute;
  top: 0;
  bottom: 0;
  height: 100%;
}

.gvi-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
  gap: 12px;
  margin-top: 10px;
}

.gvi-block {
  background: var(--vp-c-bg, #ffffff);
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  border-radius: 8px;
  padding: 10px 12px;
}

.gvi-block-head {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 6px;
}

.gvi-score {
  font-size: 18px;
}

.gvi-list {
  list-style: none;
  margin: 0;
  padding: 0;
  font-size: 12px;
}

.gvi-list li {
  display: flex;
  justify-content: space-between;
  gap: 8px;
  padding: 4px 0;
  border-bottom: 1px dashed var(--vp-c-divider, #e2e8f0);
}

.gvi-list li:last-child {
  border-bottom: none;
}

.gvi-list li span::before {
  display: inline-block;
  width: 16px;
  font-weight: 700;
}

.gvi-list li.pass span::before {
  content: '✔';
  color: #12805c;
}

.gvi-list li.fail span::before {
  content: '✘';
  color: #d92d20;
}

.gvi-list li.neutral span::before {
  content: '•';
  color: #94a3b8;
}

.gvi-links {
  display: flex;
  flex-wrap: wrap;
  gap: 12px;
  margin-top: 10px;
  font-size: 12px;
}

.chipsync-wrap {
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.chipsync-head {
  margin-bottom: 4px;
}

.chipsync-zero {
  stroke: #94a3b8;
  stroke-width: 1;
  stroke-dasharray: 4 3;
}

.chipsync-buy-line {
  fill: none;
  stroke: #d92d20;
  stroke-width: 1.9;
  stroke-linejoin: round;
  stroke-linecap: round;
}

.chipsync-sell-line {
  fill: none;
  stroke: #12805c;
  stroke-width: 1.9;
  stroke-linejoin: round;
  stroke-linecap: round;
}

.chipsync-big-line {
  fill: none;
  stroke: #7c3aed;
  stroke-width: 2.1;
  stroke-linejoin: round;
}

.chipsync-big-txt {
  fill: #7c3aed !important;
  font-weight: 600;
}

.chipsync-legend {
  flex-wrap: wrap;
  gap: 4px 12px;
  margin: 6px 0 0;
}

.chipsync-legend i.line-swatch {
  display: inline-block;
  vertical-align: middle;
  margin-right: 5px;
}

.chipsync-buy-sw { background: #d92d20; }
.chipsync-sell-sw { background: #12805c; }
.chipsync-big-sw { background: #7c3aed; }

.chipsync-note {
  margin: 4px 0 0;
  font-size: 11px;
  line-height: 1.4;
  color: var(--vp-c-text-3, #64748b);
}

.chipsync-empty {
  font-size: 12px;
  color: var(--vp-c-text-2, #475569);
  padding: 8px 10px;
  border-radius: 6px;
  background: var(--vp-c-bg, #ffffff);
  border: 1px dashed var(--vp-c-divider, #cbd5e1);
}

/* ====== 可點擊面向卡與折疊明細 ====== */
.clickable-dim {
  cursor: pointer;
  transition: transform 0.12s ease, box-shadow 0.12s ease;
}

.clickable-dim:hover {
  transform: translateY(-2px);
  box-shadow: 0 4px 12px rgba(15, 23, 42, 0.08);
}

.score-folds-row {
  display: flex;
  flex-direction: column;
  gap: 8px;
  margin-top: 12px;
}

.fold-panel {
  border-radius: 10px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  background: var(--vp-c-bg, #ffffff);
  overflow: hidden;
}

.fold-summary {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
  padding: 9px 12px;
  font-size: 13px;
  font-weight: 700;
  color: var(--vp-c-text-1, #0f172a);
  cursor: pointer;
  list-style: none;
}

.fold-summary:hover {
  background: var(--vp-c-bg-soft, #f8fafc);
}

.fold-hint {
  font-size: 11.5px;
  font-weight: 500;
  color: var(--vp-c-text-3, #64748b);
}

.fold-body {
  padding: 10px 12px 12px;
  border-top: 1px solid var(--vp-c-divider, #e2e8f0);
}

.fund-fold {
  margin-top: 12px;
}

.fund-fold > .fold-summary::before {
  content: '▸';
  margin-right: 6px;
  color: var(--vp-c-text-3, #64748b);
  transition: transform 0.15s;
}

.fund-fold[open] > .fold-summary::before {
  transform: rotate(90deg);
}

.fund-fold > .fold-summary > span:first-child {
  flex: 1;
}

.gvi-highlight {
  margin-bottom: 12px;
  padding: 10px 14px;
  border-radius: 8px;
  border-left: 4px solid #64748b;
  background: var(--vp-c-bg-soft, #f8fafc);
  font-size: 13px;
}

.gvi-highlight.ghl-good { border-left-color: #059669; background: rgba(5, 150, 105, 0.07); }
.gvi-highlight.ghl-watch { border-left-color: #d97706; background: rgba(217, 119, 6, 0.08); }
.gvi-highlight.ghl-warn { border-left-color: #dc2626; background: rgba(220, 38, 38, 0.06); }

.ghl-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.ghl-chip {
  padding: 3px 10px;
  border-radius: 999px;
  border: 1px solid var(--vp-c-divider, #e2e8f0);
  background: var(--vp-c-bg, #ffffff);
  color: var(--vp-c-text-1, #0f172a);
}

.ghl-chip b {
  color: var(--vp-c-brand-1, #2563eb);
}

.ghl-chip.ghl-yes {
  color: #059669;
  border-color: rgba(5, 150, 105, 0.4);
}

.ghl-chip.ghl-no {
  color: #dc2626;
  border-color: rgba(220, 38, 38, 0.4);
}

.ghl-warn {
  margin-top: 8px;
  color: #dc2626;
  font-weight: 600;
}

.ghl-failed {
  margin-top: 8px;
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  align-items: center;
  color: var(--vp-c-text-2, #475569);
}

.ghl-fail-tag {
  padding: 2px 8px;
  border-radius: 6px;
  background: rgba(220, 38, 38, 0.1);
  color: #dc2626;
  font-weight: 600;
}

.ghl-allpass {
  margin-top: 8px;
  color: #059669;
  font-weight: 600;
}

.quick-chart-card {
  margin-top: 0;
}

.back-top-btn {
  position: fixed;
  right: 18px;
  bottom: 22px;
  z-index: 30;
  padding: 8px 14px;
  border-radius: 999px;
  border: 1px solid var(--vp-c-divider, #cbd5e1);
  background: var(--vp-c-bg, #ffffff);
  color: var(--vp-c-text-1, #0f172a);
  font-size: 13px;
  font-weight: 700;
  cursor: pointer;
  box-shadow: 0 2px 10px rgba(0, 0, 0, 0.12);
}

.back-top-btn:hover {
  background: var(--vp-c-bg-soft, #f8fafc);
}

@media (max-width: 900px) {
  .score-top,
  .decision-grid,
  .rr-kpi-row,
  .chip-sync-pills {
    grid-template-columns: 1fr;
  }
  .score-dims,
  .score-breakdown-grid {
    grid-template-columns: 1fr;
  }
}

@media (max-width: 640px) {
  .hero-card {
    flex-direction: column;
    align-items: flex-start;
    gap: 10px;
  }

  .hero-right {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    gap: 10px;
    text-align: left;
  }

  .dim-tab-bar {
    flex-wrap: nowrap;
    overflow-x: auto;
    padding: 6px 2px;
  }

  .dim-tab-list {
    flex-wrap: nowrap;
    flex: none;
  }

  .dim-tab {
    white-space: nowrap;
  }

  .dim-tab-hint {
    display: none;
  }

  .back-top-btn {
    right: 12px;
    bottom: 16px;
  }
}
</style>
