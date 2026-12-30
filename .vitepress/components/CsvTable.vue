<template>
    <div class="table-wrapper">
        <!-- 載入狀態 -->
        <div v-if="loading" class="loading">Loading...</div>
        <div v-else-if="error" class="error">
            <strong>Error loading data: {{ csvFilePath }}</strong>
            <span class="error-detail">{{ error }}</span>
            <span class="error-hint">請確認檔案是否存在於 public/ 資料夾，並重新整理頁面。</span>
        </div>

        <template v-else>
            <div class="table-toolbar">
                <input v-model="searchQuery" type="search" class="table-search" placeholder="搜尋代號、名稱或任一欄位…" aria-label="搜尋表格" />
                <span class="table-count" role="status">{{ data.length === originalData.length ? `共 ${data.length} 筆` : `符合 ${data.length} / ${originalData.length} 筆` }}</span>
            </div>

            <!-- 單一表格結構 -->
            <div class="table-scroll-container">
            <table class="sticky-table">
                <thead>
                    <tr>
                        <th v-for="(header, index) in headers" :key="index" class="sortable" tabindex="0"
                            :class="{ 'sticky-col': index < fixedColumns, 'first-col': index === 0, sorted: sortIndex === index }"
                            :style="getStickyStyle(index, true)"
                            :aria-sort="sortIndex === index ? (sortDir === 'asc' ? 'ascending' : 'descending') : 'none'"
                            :title="`點擊依「${header}」排序`"
                            @click="sortBy(index)"
                            @keydown.enter.prevent="sortBy(index)"
                            @keydown.space.prevent="sortBy(index)">
                            <span class="th-label">{{ header }}</span>
                            <span class="sort-indicator">{{ sortIndex === index ? (sortDir === 'asc' ? '▲' : '▼') : '↕' }}</span>
                        </th>
                    </tr>
                </thead>
                <tbody>
                    <tr v-for="(row, rowIndex) in data" :key="rowIndex">
                        <td v-for="(cell, cellIndex) in row" :key="cellIndex" :class="{
                            numeric: isNumeric(cell),
                            'sticky-col': cellIndex < fixedColumns,
                            'first-col': cellIndex === 0
                        }" :style="getStickyStyle(cellIndex)">
                            <button v-if="isStockCell(row, cellIndex)" type="button" class="stock-link" :title="`查看 ${stockCodeOf(row)} 個股資訊（GoodInfo 本益比河流圖 / K線 / 持股分級）`" @click="openStockDetail(row)">{{ formatCell(cell, cellIndex) }}</button><template v-else>{{ formatCell(cell, cellIndex) }}</template>
                        </td>
                    </tr>
                </tbody>
            </table>
            </div>
        </template>

        <!-- 個股資訊 modal：GoodInfo 本益比河流圖 / K線 / 持股分級(周) + 本地持股結構快照
             GoodInfo 設定 X-Frame-Options: sameorigin，iframe 會被瀏覽器拒絕，故圖表連結改以新分頁開啟。 -->
        <div v-if="selectedStock" class="stock-modal-backdrop" @click.self="closeStockDetail">
            <div ref="modal" class="stock-modal" role="dialog" aria-modal="true" :aria-label="`${selectedStock.code} ${selectedStock.name} 個股資訊`">
                <div class="stock-modal-header">
                    <div class="stock-modal-title">{{ selectedStock.code }} {{ selectedStock.name }}</div>
                    <button ref="closeBtn" type="button" class="stock-modal-close" aria-label="關閉" @click="closeStockDetail">×</button>
                </div>
                <div class="stock-modal-tabs">
                    <button type="button" :class="{ active: chartTab === 'detail' }" @click="chartTab = 'detail'">📋 全方位健檢</button>
                    <button type="button" :class="{ active: chartTab === 'kline' }" @click="chartTab = 'kline'">本站 K 線圖</button>
                    <button type="button" :class="{ active: chartTab === 'river' }" @click="chartTab = 'river'">本站本益比河流圖</button>
                    <button type="button" :class="{ active: chartTab === 'local' }" @click="chartTab = 'local'">持股結構 / 基本面</button>
                </div>
                <div class="stock-modal-links">
                    <span class="stock-links-label">GoodInfo 原圖：</span>
                    <a class="stock-ext-link" :href="perUrl" target="_blank" rel="noopener noreferrer">河流圖 ↗</a>
                    <a class="stock-ext-link" :href="klineUrl" target="_blank" rel="noopener noreferrer">K 線 ↗</a>
                    <a class="stock-ext-link" :href="holderUrl" target="_blank" rel="noopener noreferrer">持股結構 · 大戶變化(周) ↗</a>
                </div>

                <div v-if="chartTab === 'detail'" class="stock-detail-modal-pane">
                    <StockDetailView :initialCode="selectedStock.code" :hideSelector="true" />
                </div>

                <div v-else-if="chartTab === 'kline'" class="stock-chart-wrap">
                    <div class="chart-range">
                        <button v-for="r in chartRanges" :key="r.value" type="button" :class="{ active: chartRange === r.value }" @click="chartRange = r.value">{{ r.label }}</button>
                        <button type="button" class="macd-toggle-btn" :class="{ active: showMacd }" @click="showMacd = !showMacd">MACD 副圖</button>
                    </div>
                    <div v-if="showMacd && macdSummary" class="kline-macd-strip" :class="'km-' + macdSummary.summary.tone">
                        <b>{{ macdSummary.summary.headline }}</b>
                        <span class="km-meta">DIF {{ macdSummary.dif }} · MACD {{ macdSummary.macd }} · OSC {{ macdSummary.osc }} · {{ macdSummary.histLabel }} · {{ macdSummary.zeroLabel }}</span>
                    </div>
                    <div v-if="chartLoading" class="chart-msg">載入本站 K 線資料中…</div>
                    <div v-else-if="chartError" class="chart-msg">{{ chartError }}</div>
                    <template v-else-if="klineView">
                        <svg class="chart-svg" :viewBox="showMacd && klineView.macd ? '0 0 920 516' : '0 0 920 400'" role="img" aria-label="本站 K 線圖">
                            <g v-for="(t, i) in klineView.yTicks" :key="'y' + i">
                                <line x1="60" x2="906" :y1="t.y" :y2="t.y" class="chart-grid" />
                                <text x="52" :y="t.y + 4" text-anchor="end" class="chart-tick">{{ t.label }}</text>
                            </g>
                            <g v-for="c in klineView.candles" :key="c.i">
                                <title>{{ c.title }}</title>
                                <line :x1="c.x" :x2="c.x" :y1="c.wickTop" :y2="c.wickBot" :stroke="c.up ? '#d92d20' : '#12805c'" stroke-width="1" />
                                <rect :x="c.rectX" :y="c.rectY" :width="c.w" :height="c.h" :fill="c.up ? '#d92d20' : '#12805c'" />
                                <rect :x="c.rectX" :y="c.volY" :width="c.w" :height="c.volH" :fill="c.up ? '#d92d20' : '#12805c'" opacity="0.55" />
                            </g>
                            <path :d="klineView.ma5Path" class="ma-line ma5" />
                            <path :d="klineView.ma20Path" class="ma-line ma20" />
                            <line x1="60" x2="906" y1="292" y2="292" class="chart-axis" />
                            <line x1="60" x2="906" y1="362" y2="362" class="chart-axis" />
                            <text x="52" y="312" text-anchor="end" class="chart-tick">量</text>
                            <g v-if="showMacd && klineView.macd">
                                <line x1="60" x2="906" :y1="klineView.macd.zeroY" :y2="klineView.macd.zeroY" class="macd-zero-axis" />
                                <text x="52" :y="klineView.macd.zeroY + 4" text-anchor="end" class="chart-tick">0</text>
                                <text x="52" y="388" text-anchor="end" class="chart-tick">MACD</text>
                                <rect
                                    v-for="b in klineView.macd.bars"
                                    :key="'km-' + b.i"
                                    :x="b.x"
                                    :y="b.y"
                                    :width="b.w"
                                    :height="b.h"
                                    :fill="b.fill"
                                >
                                    <title>{{ b.title }}</title>
                                </rect>
                                <path :d="klineView.macd.difPath" class="ma-line macd-dif" />
                                <path :d="klineView.macd.macdPath" class="ma-line macd-sig" />
                                <g v-for="cr in klineView.macd.crosses" :key="'kmc-' + cr.i">
                                    <title>{{ cr.title }}</title>
                                    <circle :cx="cr.cx" :cy="cr.cy" r="3.2" :fill="cr.type === 'golden' ? '#dc2626' : '#059669'" stroke="#fff" stroke-width="1" />
                                </g>
                                <line x1="60" x2="906" y1="486" y2="486" class="chart-axis" />
                            </g>
                            <text v-for="(t, i) in klineView.xTicks" :key="'x' + i" :x="t.x" :y="showMacd && klineView.macd ? 504 : 384" text-anchor="middle" class="chart-tick">{{ t.label }}</text>
                        </svg>
                        <p class="stock-note">近 3 年日 K（auto_adjust 還原權息，本站 SVG 繪製；紅漲綠跌，橘線 MA5、藍線 MA20；副圖 MACD(12,26,9) 橘線 DIF、藍線 MACD，深/淺紅綠柱區分動能放大與縮短，紅點金叉／綠點死叉）。</p>
                    </template>
                </div>

                <div v-else-if="chartTab === 'river'" class="stock-chart-wrap">
                    <div v-if="chartLoading" class="chart-msg">載入本站河流圖資料中…</div>
                    <div v-else-if="chartError" class="chart-msg">{{ chartError }}</div>
                    <template v-else-if="riverView && riverView.bands.length">
                        <svg class="chart-svg" viewBox="0 0 920 370" role="img" aria-label="本站本益比河流圖">
                            <g v-for="(t, i) in riverView.yTicks" :key="'ry' + i">
                                <line x1="60" x2="906" :y1="t.y" :y2="t.y" class="chart-grid" />
                                <text x="52" :y="t.y + 4" text-anchor="end" class="chart-tick">{{ t.label }}</text>
                            </g>
                            <path v-for="(b, i) in riverView.bands" :key="'rb' + i" :d="b.path" :fill="b.color" fill-opacity="0.72" stroke="none" />
                            <path :d="riverView.closePath" class="river-close" />
                            <line x1="60" x2="906" y1="336" y2="336" class="chart-axis" />
                            <text v-for="(t, i) in riverView.xTicks" :key="'rx' + i" :x="t.x" y="358" text-anchor="middle" class="chart-tick">{{ t.label }}</text>
                        </svg>
                        <div class="river-legend">
                            <span v-for="lg in riverView.legend" :key="lg.label"><i :style="{ background: lg.color }"></i>{{ lg.label }}</span>
                            <span v-if="riverView.latestPe">— 收盤價（最新 PE 約 {{ riverView.latestPe }}）</span>
                        </div>
                        <p class="stock-note">河道 = EPS_TTM（近 4 季 EPS 合計，yfinance）× PE 倍數，為本站估算、非 GoodInfo 原圖，口徑可能不同。EPS_TTM ≤ 0 的期間不繪河道，但收盤價線仍呈現。</p>
                    </template>
                    <div v-else class="chart-msg">此檔無 EPS_TTM &gt; 0 的期間可繪河流圖，請參考上方 GoodInfo 河流圖連結。</div>
                </div>

                <div v-else class="stock-local">
                    <template v-if="localTiers.length">
                        <h3>持股結構（本表資料快照）</h3>
                        <div v-for="tier in localTiers" :key="tier.label" class="tier-row">
                            <span class="tier-label">{{ tier.label }}</span>
                            <div class="tier-bar"><div class="tier-fill" :style="{ width: tier.barWidth + '%' }"></div></div>
                            <span class="tier-value">{{ tier.display }}</span>
                        </div>
                        <template v-if="directorHoldings.length">
                            <h3>董監持股（%）</h3>
                            <div v-for="d in directorHoldings" :key="d.label" class="tier-row">
                                <span class="tier-label">{{ d.label }}</span>
                                <span class="tier-value">{{ d.value }}</span>
                            </div>
                        </template>
                        <p class="stock-note">1000張以上為大戶級距、100張以下為散戶級距。本表僅為單一快照；過去幾周各分級股東人數與持股比例的變化，請點上方「持股結構 · 大戶變化(周)」（GoodInfo 股東持股分級_周統計）。</p>
                    </template>
                    <template v-else>
                        <h3>本列資料</h3>
                        <div v-for="f in localFacts" :key="f.label" class="tier-row">
                            <span class="tier-label">{{ f.label }}</span>
                            <span class="tier-value">{{ f.value }}</span>
                        </div>
                        <p class="stock-note">此表無集保持股分級欄位，無法顯示本地持股結構快照；大戶過去幾周的變化請點上方「持股結構 · 大戶變化(周)」。</p>
                    </template>
                </div>
            </div>
        </div>
    </div>
</template>

<script>
import Papa from 'papaparse';
import StockDetailView from './StockDetailView.vue';
import { analyzeMacd, buildAlignedMacdSubpanel } from '../utils/macd';

export default {
    components: {
        StockDetailView
    },
    props: {
        csvFilePath: {
            type: String,
            required: true
        },
        fixedColumns: {
            type: Number,
            default: 1
        }
    },
    data() {
        return {
            headers: [],
            data: [],
            originalData: [],
            loading: true,
            error: '',
            columnWidths: [],
            sortIndex: null,
            sortDir: 'asc',
            searchQuery: '',
            selectedStock: null,
            lastFocused: null,
            chartTab: 'detail',
            chartRange: 180,
            showMacd: true,
            chartRanges: [
                { label: '近3月', value: 90 },
                { label: '近6月', value: 180 },
                { label: '近1年', value: 365 },
                { label: '3年全部', value: 0 }
            ],
            chartRows: null,
            chartLoading: false,
            chartError: '',
            chartCache: {}
        };
    },
    mounted() {
        this.loadCsv();
        window.addEventListener('resize', this.calculateColumnWidths);
    },
    beforeUnmount() {
        window.removeEventListener('resize', this.calculateColumnWidths);
        window.removeEventListener('keydown', this.onModalKeydown);
    },
    watch: {
        searchQuery() {
            this.applySort();
        }
    },
    computed: {
        storageKey() {
            return `csvTable:sort:${this.csvFilePath}`;
        },
        stockCodeIndex() {
            return this.headers.indexOf('證券代號');
        },
        stockNameIndex() {
            const i = this.headers.indexOf('證券名稱');
            return i >= 0 ? i : this.headers.indexOf('名稱');
        },
        perUrl() {
            return this.selectedStock ? `https://goodinfo.tw/tw/ShowK_ChartFlow.asp?RPT_CAT=PER&STOCK_ID=${this.selectedStock.code}` : '';
        },
        klineUrl() {
            return this.selectedStock ? `https://goodinfo.tw/tw/ShowK_Chart.asp?STOCK_ID=${this.selectedStock.code}` : '';
        },
        holderUrl() {
            return this.selectedStock ? `https://goodinfo.tw/tw/EquityDistributionClassHis.asp?STOCK_ID=${this.selectedStock.code}&CHT_CAT=WEEK` : '';
        },
        localFacts() {
            if (!this.selectedStock) return [];
            return ['收盤價', '收盤', '本益比', '淨值比', 'ROE', 'ROE(%)', '殖利率', '殖利率(%)', 'GVI指標', '外資持股(%)', '本益比區間']
                .filter((col) => this.headers.includes(col))
                .map((col) => ({ label: col, value: String(this.selectedStock.row[this.headers.indexOf(col)] ?? '') }));
        },
        localTiers() {
            if (!this.selectedStock) return [];
            const tierCols = ['100張以下比例', '101-200張比例', '201-400張比例', '401-800張比例', '801-1000張比例', '1000張以上比例'];
            return tierCols
                .filter((col) => this.headers.includes(col))
                .map((col) => {
                    const idx = this.headers.indexOf(col);
                    const raw = this.selectedStock.row[idx];
                    const num = parseFloat(String(raw ?? '').replace(/,/g, ''));
                    const peopleIdx = this.headers.indexOf(col.replace('比例', '人數'));
                    const people = peopleIdx >= 0 ? this.selectedStock.row[peopleIdx] : '';
                    return {
                        label: col.replace(/比例$/, ''),
                        display: isNaN(num) ? String(raw ?? '') : `${num}%` + (people ? `（${people} 人）` : ''),
                        barWidth: isNaN(num) ? 0 : Math.max(0, Math.min(100, num))
                    };
                });
        },
        directorHoldings() {
            if (!this.selectedStock) return [];
            return ['前二月董監持股%', '前一月董監持股%', '本月董監持股%']
                .filter((col) => this.headers.includes(col))
                .map((col) => ({ label: col, value: String(this.selectedStock.row[this.headers.indexOf(col)] ?? '') }));
        },
        chartPoints() {
            if (!this.chartRows) return [];
            const num = (v) => { const n = parseFloat(String(v ?? '').replace(/,/g, '')); return isNaN(n) ? null : n; };
            return this.chartRows
                .map((r) => ({ date: String(r.date ?? ''), open: num(r.open), high: num(r.high), low: num(r.low), close: num(r.close), volume: num(r.volume), eps: num(r.eps_ttm) }))
                .filter((p) => p.close !== null && p.date);
        },
        klineView() {
            const pts = this.chartPoints;
            if (!pts.length) return null;
            const L = 60, R = 14, T = 14, priceBottom = 292, volTop = 306, volH = 56, W = 920;
            const range = this.chartRange === 0 ? pts.length : Math.min(this.chartRange, pts.length);
            const start = pts.length - range;
            const view = pts.slice(start);
            const prefix = [0];
            pts.forEach((p) => prefix.push(prefix[prefix.length - 1] + p.close));
            const maAt = (idx, win) => (idx + 1 < win ? null : (prefix[idx + 1] - prefix[idx + 1 - win]) / win);
            let min = Math.min(...view.map((p) => (p.low === null ? p.close : p.low)));
            let max = Math.max(...view.map((p) => (p.high === null ? p.close : p.high)));
            if (!isFinite(min) || !isFinite(max) || max <= min) { max = (min || 0) + 1; }
            const pad = (max - min) * 0.08;
            min = Math.max(0, min - pad);
            max += pad;
            const plotW = W - L - R;
            const step = plotW / view.length;
            const bodyW = Math.max(1, step * 0.65);
            const y = (v) => T + ((max - v) / (max - min)) * (priceBottom - T);
            const volMax = Math.max(...view.map((p) => p.volume || 0), 1);
            const dec = max >= 100 ? 0 : (max >= 10 ? 1 : 2);
            const fmt = (v) => (v === null ? '-' : Number(v).toFixed(2));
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
                    title: `${p.date} 開 ${fmt(p.open)} 高 ${fmt(p.high)} 低 ${fmt(p.low)} 收 ${fmt(p.close)}`
                };
            });
            const maPath = (win) => {
                let d = '';
                view.forEach((p, j) => {
                    const v = maAt(start + j, win);
                    if (v === null) return;
                    d += `${d ? 'L' : 'M'}${(L + step * (j + 0.5)).toFixed(1)},${y(v).toFixed(1)} `;
                });
                return d.trim();
            };
            const yTicks = [0, 1, 2, 3, 4].map((i) => { const v = min + ((max - min) * i) / 4; return { y: y(v), label: v.toFixed(dec) }; });
            const xIdx = [...new Set([0, Math.floor(range * 0.25), Math.floor(range * 0.5), Math.floor(range * 0.75), range - 1])];
            const xTicks = xIdx.map((j) => ({ x: Math.min(W - R - 16, Math.max(L + 16, L + step * (j + 0.5))), label: view[j].date.slice(0, 7) }));
            const macd = buildAlignedMacdSubpanel(pts, start, L, W, R, 376, 486);
            return { candles, ma5Path: maPath(5), ma20Path: maPath(20), yTicks, xTicks, macd };
        },
        macdSummary() {
            return analyzeMacd(this.chartPoints);
        },
        riverView() {
            const pts = this.chartPoints;
            if (!pts.length) return null;
            const L = 60, R = 14, T = 14, B = 336, W = 920;
            const sampled = pts.filter((p, i) => i % 5 === 0 || i === pts.length - 1);
            const multiples = [5, 10, 15, 20, 25, 30];
            const bandColors = ['#d9f0d3', '#a8ddb5', '#fbe38e', '#fdae61', '#d73027'];
            let maxY = 0;
            sampled.forEach((p) => {
                maxY = Math.max(maxY, p.close || 0);
                if (p.eps && p.eps > 0) maxY = Math.max(maxY, p.eps * 30);
            });
            if (!isFinite(maxY) || maxY <= 0) maxY = 1;
            maxY *= 1.08;
            const xAt = (i) => L + (W - L - R) * (sampled.length === 1 ? 0 : i / (sampled.length - 1));
            const y = (v) => T + ((maxY - v) / maxY) * (B - T);
            const bands = [];
            let seg = [];
            const flush = () => {
                if (seg.length >= 2) {
                    for (let k = 0; k < multiples.length - 1; k++) {
                        const top = seg.map((i) => `${xAt(i).toFixed(1)},${y(sampled[i].eps * multiples[k + 1]).toFixed(1)}`);
                        const bot = seg.slice().reverse().map((i) => `${xAt(i).toFixed(1)},${y(sampled[i].eps * multiples[k]).toFixed(1)}`);
                        bands.push({ path: `M${top.join('L')}L${bot.join('L')}Z`, color: bandColors[k] });
                    }
                }
                seg = [];
            };
            sampled.forEach((p, i) => { if (p.eps && p.eps > 0) seg.push(i); else flush(); });
            flush();
            const closePath = 'M' + sampled.map((p, i) => `${xAt(i).toFixed(1)},${y(p.close).toFixed(1)}`).join('L');
            const dec = maxY >= 100 ? 0 : (maxY >= 10 ? 1 : 2);
            const yTicks = [0, 1, 2, 3, 4].map((i) => { const v = (maxY * i) / 4; return { y: y(v), label: v.toFixed(dec) }; });
            const xIdx = [...new Set([0, Math.floor(sampled.length * 0.25), Math.floor(sampled.length * 0.5), Math.floor(sampled.length * 0.75), sampled.length - 1])];
            const xTicks = xIdx.map((j) => ({ x: Math.min(W - R - 16, Math.max(L + 16, xAt(j))), label: sampled[j].date.slice(0, 7) }));
            const legend = bandColors.map((color, k) => ({ color, label: `${multiples[k]}-${multiples[k + 1]}倍` }));
            const lastEps = [...sampled].reverse().find((p) => p.eps && p.eps > 0);
            const latestPe = lastEps ? (lastEps.close / lastEps.eps).toFixed(1) : '';
            return { bands, closePath, yTicks, xTicks, legend, latestPe };
        }
    },
    methods: {
        async loadCsv() {
            try {
                // import.meta.env.BASE_URL 由 VitePress config 的 base 自動決定
                // dev: '/'  production(GitHub Pages): '/StockVitePress/'
                const csvPath = `${import.meta.env.BASE_URL}${this.csvFilePath}`;
                const response = await fetch(csvPath);
                if (!response.ok) throw new Error(`HTTP ${response.status} ${response.statusText || ''}`.trim());

                const csvText = await response.text();
                // 以陣列列解析：header:true 會產生物件列，模板 v-for 第二參數變成
                // 欄位名稱字串而非索引，使 sticky 欄位判斷與排序全部失效。
                const parsed = Papa.parse(csvText, { header: false, skipEmptyLines: true });
                const rows = parsed.data;
                if (!rows.length) throw new Error('CSV is empty');
                this.headers = rows[0].map((h) => String(h ?? '').replace(/^\ufeff/, ''));
                const width = this.headers.length;
                this.originalData = rows.slice(1).map((row) => {
                    const padded = row.slice(0, width);
                    while (padded.length < width) padded.push('');
                    return padded;
                });
                this.restoreSortState();
                this.applySort();
            } catch (error) {
                console.error('Error loading CSV:', error);
                this.error = error?.message || '未知錯誤';
            } finally {
                this.loading = false;
            }
        },
        isNumeric(value) {
            return !isNaN(parseFloat(value)) && isFinite(value);
        },
        stockCodeOf(row) {
            if (!row || this.stockCodeIndex < 0) return '';
            // 部分 CSV 的代號帶 yfinance 後綴（如 3592.TW / 8109.TWO），GoodInfo STOCK_ID 需純數字代號
            return String(row[this.stockCodeIndex] ?? '').trim().replace(/\.[A-Za-z]+$/, '').replace(/\.0$/, '');
        },
        isStockCell(row, cellIndex) {
            if (cellIndex !== this.stockCodeIndex && cellIndex !== this.stockNameIndex) return false;
            return /^\d{4,6}$/.test(this.stockCodeOf(row));
        },
        openStockDetail(row) {
            const nameIdx = this.stockNameIndex;
            this.selectedStock = {
                code: this.stockCodeOf(row),
                name: nameIdx >= 0 ? String(row[nameIdx] ?? '').trim() : '',
                row: [...row]
            };
            this.chartTab = 'detail';
            this.chartRange = 180;
            this.lastFocused = document.activeElement;
            window.addEventListener('keydown', this.onModalKeydown);
            this.$nextTick(() => this.$refs.closeBtn?.focus());
            this.loadChart(this.selectedStock.code);
        },
        closeStockDetail() {
            this.selectedStock = null;
            window.removeEventListener('keydown', this.onModalKeydown);
            if (this.lastFocused && typeof this.lastFocused.focus === 'function') this.lastFocused.focus();
            this.lastFocused = null;
        },
        onModalKeydown(event) {
            if (event.key === 'Escape') {
                this.closeStockDetail();
                return;
            }
            if (event.key !== 'Tab' || !this.$refs.modal) return;
            const focusable = Array.from(this.$refs.modal.querySelectorAll('button:not([disabled]), a[href], input, select, textarea, [tabindex]:not([tabindex="-1"])'))
                .filter((el) => el.offsetParent !== null);
            if (!focusable.length) return;
            const first = focusable[0];
            const last = focusable[focusable.length - 1];
            if (event.shiftKey && document.activeElement === first) {
                event.preventDefault();
                last.focus();
            } else if (!event.shiftKey && document.activeElement === last) {
                event.preventDefault();
                first.focus();
            }
        },
        async loadChart(code) {
            if (this.chartCache[code]) {
                this.chartRows = this.chartCache[code];
                this.chartError = '';
                return;
            }
            this.chartLoading = true;
            this.chartError = '';
            this.chartRows = null;
            try {
                const url = `${import.meta.env.BASE_URL}chart_history/${code}.csv`;
                const response = await fetch(url);
                if (!response.ok) throw new Error(`chart data not found: ${code}`);
                const text = await response.text();
                const parsed = Papa.parse(text, { header: true, skipEmptyLines: true });
                this.chartCache[code] = parsed.data;
                if (this.selectedStock && this.selectedStock.code === code) {
                    this.chartRows = parsed.data;
                }
            } catch (error) {
                console.error('Error loading chart history:', error);
                if (this.selectedStock && this.selectedStock.code === code) {
                    this.chartError = `尚無本站 K 線資料（${code}），請參考上方 GoodInfo 連結。`;
                }
            } finally {
                this.chartLoading = false;
            }
        },
        sortBy(index) {
            if (this.sortIndex !== index) {
                this.sortIndex = index;
                this.sortDir = 'asc';
            } else if (this.sortDir === 'asc') {
                this.sortDir = 'desc';
            } else {
                this.sortIndex = null;
                this.sortDir = 'asc';
            }
            this.applySort();
        },
        applySort() {
            const query = this.searchQuery.trim().toLowerCase();
            const base = query
                ? this.originalData.filter((row) => row.some((cell) => String(cell ?? '').toLowerCase().includes(query)))
                : this.originalData;

            if (this.sortIndex === null) {
                this.data = [...base];
            } else {
                const colIndex = this.sortIndex;
                const dir = this.sortDir === 'asc' ? 1 : -1;
                const values = base
                    .map(row => this.parseSortValue(row[colIndex]))
                    .filter(value => value !== null);
                const isNumericColumn = values.length > 0
                    && values.every(value => typeof value === 'number');

                this.data = [...base].sort((a, b) => {
                    const av = this.parseSortValue(a[colIndex]);
                    const bv = this.parseSortValue(b[colIndex]);
                    // 空值一律排在最後
                    if (av === null && bv === null) return 0;
                    if (av === null) return 1;
                    if (bv === null) return -1;

                    if (isNumericColumn) return (av - bv) * dir;
                    return String(av).localeCompare(String(bv), 'zh-Hant', { numeric: true }) * dir;
                });
            }

            this.saveSortState();
            this.$nextTick(() => {
                this.calculateColumnWidths();
            });
        },
        saveSortState() {
            try {
                if (this.sortIndex === null) {
                    localStorage.removeItem(this.storageKey);
                } else {
                    localStorage.setItem(this.storageKey, JSON.stringify({ header: this.headers[this.sortIndex], dir: this.sortDir }));
                }
            } catch (e) {
                // 無痕模式或儲存空間不足時略過
            }
        },
        restoreSortState() {
            try {
                const saved = JSON.parse(localStorage.getItem(this.storageKey) || 'null');
                const idx = saved ? this.headers.indexOf(saved.header) : -1;
                if (idx >= 0) {
                    this.sortIndex = idx;
                    this.sortDir = saved.dir === 'desc' ? 'desc' : 'asc';
                }
            } catch (e) {
                // 忽略損毀的設定
            }
        },
        formatCell(cell, index) {
            const text = String(cell ?? '');
            if (index === this.stockCodeIndex) return text;
            const header = this.headers[index] || '';
            if (/代號|代碼|代码|年|月|日|期|季|時間|ID/i.test(header)) return text;
            const match = text.replace(/,/g, '').match(/^([+-]?)(\d{4,})(\.\d+)?$/);
            if (!match) return text;
            return match[1] + match[2].replace(/\B(?=(\d{3})+(?!\d))/g, ',') + (match[3] || '');
        },
        parseSortValue(raw) {
            if (raw === undefined || raw === null) return null;
            const text = String(raw).trim();
            if (!text || text === '-' || text === '—') return null;

            const cleaned = text.replace(/,/g, '');
            const match = cleaned.match(/^[+-]?\d+(?:\.\d+)?/);
            if (!match) return text;

            let value = parseFloat(match[0]);
            const unit = cleaned.slice(match[0].length);
            if (unit.startsWith('億')) value *= 1e8;
            else if (unit.startsWith('萬')) value *= 1e4;
            else if (unit.startsWith('千')) value *= 1e3;
            return value;
        },
        calculateColumnWidths() {
            const table = this.$el.querySelector('table');
            if (!table) return;

            // 計算前幾欄的寬度，用於計算 sticky 的 left 位置
            const firstRowCells = table.querySelectorAll('thead th');
            this.columnWidths = Array.from(firstRowCells).map(cell => cell.offsetWidth); // 用 offsetWidth 包含 border/padding
        },
        getStickyStyle(index, isHeader = false) {
            if (index >= this.fixedColumns) return {};

            // 計算 left 偏移量
            let left = 0;
            for (let i = 0; i < index; i++) {
                left += this.columnWidths[i] || 0;
            }

            const style = {
                left: `${left}px`,
                position: 'sticky',
            };

            // Z-Index 層級管理
            if (isHeader) {
                style.zIndex = 3; // 左上角 (Header + Sticky Col)
            } else {
                style.zIndex = 1; // Body 的 Sticky Col
            }

            return style;
        }
    }
};
</script>

<style scoped>
.table-wrapper {
    /* 確保外部容器有明確高度限制，這樣內部才能捲動 */
    height: calc(100vh - 160px);
    /* 維持表格緊湊列高 */
    line-height: 0;
    border: 1px solid var(--vp-c-divider);
    border-radius: 8px;
    overflow: hidden;
    background-color: var(--vp-c-bg);
    display: flex;
    flex-direction: column;
    margin-top: 0;

    /* 突破 VitePress 內容區域寬度限制，讓表格延伸到全寬 */
    width: 100%;
    max-width: none;
}

/* 當側邊欄隱藏時（小螢幕或無側邊欄頁面） */
@media (max-width: 959px) {
    .table-wrapper {
        width: 100%;
    }
}

.table-scroll-container {
    overflow: auto;
    flex: 1;
    width: 100%;
    height: 100%;
    position: relative;

    /* 美化捲軸 */
    scrollbar-width: thin;
    scrollbar-color: var(--vp-c-divider) var(--vp-c-bg-soft);
}

.table-scroll-container::-webkit-scrollbar {
    width: 12px;
    height: 12px;
}

.table-scroll-container::-webkit-scrollbar-track {
    background: var(--vp-c-bg-soft);
}

.table-scroll-container::-webkit-scrollbar-thumb {
    background: var(--vp-c-divider);
    border-radius: 6px;
    border: 2px solid var(--vp-c-bg-soft);
}

.table-scroll-container::-webkit-scrollbar-corner {
    background: var(--vp-c-bg-soft);
}

.sticky-table {
    border-collapse: separate;
    border-spacing: 0;
    min-width: 100%;
    width: max-content;
}

/* ----------- Header Sticky ----------- */
.sticky-table thead th {
    position: sticky !important;
    /* 強制生效 */
    top: 0 !important;
    z-index: 10;
    /* 提高 z-index */
    background-color: var(--vp-c-bg-soft);
    box-shadow: 0 1px 0 var(--vp-c-divider);
    border-bottom: none;
}

/* ----------- 欄位排序 ----------- */
.sticky-table thead th.sortable {
    cursor: pointer;
    user-select: none;
}

.sticky-table thead th.sortable:hover {
    background-color: var(--vp-c-bg-mute);
}

.sort-indicator {
    display: inline-block;
    width: 1em;
    margin-left: 4px;
    font-size: 0.75em;
    opacity: 0.35;
}

.sticky-table thead th.sorted .sort-indicator {
    opacity: 1;
    color: var(--vp-c-brand-1);
}

/* ----------- Column Sticky ----------- */
.sticky-col {
    position: sticky !important;
    /* 強制生效 */
    left: 0;
    /* JS 會覆蓋這個，但預設給 0 */
    z-index: 5;
    background-color: var(--vp-c-bg-soft);
    box-shadow: 1px 0 0 var(--vp-c-divider);
    border-right: none !important;
}

/* Header 和 Sticky Col 交界處 (左上角) */
.sticky-table thead th.sticky-col {
    z-index: 20 !important;
    /* 最高層級 */
    box-shadow: 1px 0 0 var(--vp-c-divider), 0 1px 0 var(--vp-c-divider);
}

/* 確保第一欄（若不是 sticky-col）也有基本樣式 */
.sticky-table th,
.sticky-table td {
    padding: 12px 16px;
    white-space: nowrap;
    border-right: 1px solid var(--vp-c-divider-light);
    border-bottom: 1px solid var(--vp-c-divider-light);
    box-sizing: border-box;
}

.sticky-table td {
    background-color: var(--vp-c-bg);
}

/* 固定欄在 tbody 裡的背景 */
.sticky-table tbody td.sticky-col {
    background-color: var(--vp-c-bg-soft);
}

.sticky-table tbody tr:hover td {
    background-color: var(--vp-c-bg-mute);
}

.sticky-table th:last-child,
.sticky-table td:last-child {
    border-right: none;
}

.sticky-table tbody tr:last-child td {
    border-bottom: none;
}

.numeric {
    text-align: right;
    font-variant-numeric: tabular-nums;
}

.stock-link {
    color: var(--vp-c-brand-1);
    cursor: pointer;
    font: inherit;
    line-height: normal;
    background: none;
    border: none;
    padding: 0;
    white-space: nowrap;
}

.stock-link:hover {
    text-decoration: underline;
}

.stock-modal-backdrop {
    position: fixed;
    inset: 0;
    z-index: 100;
    background: rgba(0, 0, 0, 0.55);
    display: flex;
    align-items: center;
    justify-content: center;
    line-height: normal;
}

.stock-modal {
    width: min(1100px, 94vw);
    max-height: 88vh;
    background: var(--vp-c-bg);
    border: 1px solid var(--vp-c-divider);
    border-radius: 12px;
    display: flex;
    flex-direction: column;
    overflow: hidden;
}

.stock-detail-modal-pane {
    padding: 16px;
    overflow-y: auto;
    flex: 1;
}

.stock-modal-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 12px 16px;
    border-bottom: 1px solid var(--vp-c-divider);
}

.stock-modal-title {
    font-size: 18px;
    font-weight: 700;
    color: var(--vp-c-text-1);
}

.stock-modal-close {
    font-size: 24px;
    line-height: 1;
    background: none;
    border: none;
    cursor: pointer;
    color: var(--vp-c-text-2);
    padding: 4px 8px;
}

.stock-modal-links {
    display: flex;
    gap: 8px;
    flex-wrap: wrap;
    padding: 12px 16px 4px;
}

.stock-ext-link {
    padding: 6px 14px;
    border-radius: 999px;
    border: 1px solid var(--vp-c-brand-1);
    background: var(--vp-c-brand-1);
    color: #fff;
    font-size: 14px;
    font-weight: 600;
    text-decoration: none;
}

.stock-ext-link:hover {
    opacity: 0.88;
    text-decoration: none;
}

.stock-modal-tabs {
    display: flex;
    gap: 8px;
    flex-wrap: wrap;
    padding: 12px 16px 0;
}

.stock-modal-tabs button {
    padding: 6px 14px;
    border-radius: 999px;
    border: 1px solid var(--vp-c-divider);
    background: var(--vp-c-bg-soft);
    color: var(--vp-c-text-1);
    cursor: pointer;
    font-size: 14px;
}

.stock-modal-tabs button.active {
    background: var(--vp-c-brand-1);
    color: #fff;
    border-color: var(--vp-c-brand-1);
}

.stock-links-label {
    font-size: 13px;
    color: var(--vp-c-text-2);
    align-self: center;
}

.stock-chart-wrap {
    padding: 10px 16px 12px;
    overflow: auto;
}

.chart-range {
    display: flex;
    gap: 6px;
    flex-wrap: wrap;
    margin-bottom: 8px;
}

.chart-range button {
    padding: 3px 10px;
    border-radius: 999px;
    border: 1px solid var(--vp-c-divider);
    background: var(--vp-c-bg-soft);
    color: var(--vp-c-text-2);
    cursor: pointer;
    font-size: 12px;
}

.chart-range button.active {
    background: var(--vp-c-bg-mute);
    color: var(--vp-c-text-1);
    font-weight: 600;
}

.chart-msg {
    padding: 36px 0;
    text-align: center;
    color: var(--vp-c-text-2);
    font-size: 14px;
}

.chart-svg {
    width: 100%;
    height: auto;
    display: block;
}

.chart-grid {
    stroke: var(--vp-c-divider-light);
    stroke-width: 1;
}

.chart-axis {
    stroke: var(--vp-c-divider);
    stroke-width: 1;
}

.chart-tick {
    fill: var(--vp-c-text-2);
    font-size: 11px;
}

.ma-line {
    fill: none;
    stroke-width: 1.3;
}

.ma5 {
    stroke: #f08c00;
}

.ma20 {
    stroke: #1971c2;
}

.macd-dif {
    stroke: #f59e0b;
    stroke-width: 1.5;
}

.macd-sig {
    stroke: #2563eb;
    stroke-width: 1.5;
}

.macd-zero-axis {
    stroke: var(--vp-c-text-2);
    stroke-width: 1;
    stroke-dasharray: 4 3;
}

.macd-toggle-btn {
    margin-left: auto;
}

.kline-macd-strip {
    display: flex;
    flex-direction: column;
    gap: 2px;
    padding: 8px 12px;
    margin-bottom: 8px;
    border-radius: 8px;
    font-size: 12px;
    background: var(--vp-c-bg-soft);
    border: 1px solid var(--vp-c-divider);
    border-left: 4px solid #64748b;
    color: var(--vp-c-text-1);
}

.kline-macd-strip.km-bull {
    border-left-color: #dc2626;
    background: rgba(220, 38, 38, 0.06);
}

.kline-macd-strip.km-watch {
    border-left-color: #2563eb;
    background: rgba(37, 99, 235, 0.06);
}

.kline-macd-strip.km-caution {
    border-left-color: #d97706;
    background: rgba(217, 119, 6, 0.08);
}

.kline-macd-strip.km-bear {
    border-left-color: #059669;
    background: rgba(5, 150, 105, 0.07);
}

.km-meta {
    font-size: 11px;
    color: var(--vp-c-text-2);
}

.river-close {
    fill: none;
    stroke: var(--vp-c-text-1, #111827);
    stroke-width: 1.6;
}

.river-legend {
    display: flex;
    gap: 14px;
    flex-wrap: wrap;
    align-items: center;
    margin-top: 8px;
    font-size: 12px;
    color: var(--vp-c-text-2);
}

.river-legend i {
    display: inline-block;
    width: 14px;
    height: 10px;
    margin-right: 4px;
    border-radius: 2px;
    vertical-align: middle;
}

.stock-local {
    padding: 4px 20px 16px;
    overflow: auto;
}

.stock-local h3 {
    margin: 16px 0 8px;
    font-size: 16px;
    color: var(--vp-c-text-1);
}

.tier-row {
    display: flex;
    align-items: center;
    gap: 12px;
    padding: 6px 0;
    border-bottom: 1px solid var(--vp-c-divider-light);
}

.tier-label {
    width: 150px;
    flex: none;
    color: var(--vp-c-text-1);
}

.tier-bar {
    flex: 1;
    height: 14px;
    background: var(--vp-c-bg-mute);
    border-radius: 7px;
    overflow: hidden;
}

.tier-fill {
    height: 100%;
    background: var(--vp-c-brand-1);
}

.tier-value {
    min-width: 130px;
    text-align: right;
    font-variant-numeric: tabular-nums;
    color: var(--vp-c-text-1);
}

.stock-note {
    margin-top: 16px;
    font-size: 13px;
    color: var(--vp-c-text-2);
}

.loading,
.error {
    padding: 20px;
    text-align: center;
    color: var(--vp-c-text-2);
    height: 100%;
    display: flex;
    align-items: center;
    justify-content: center;
}

.error {
    flex-direction: column;
    gap: 6px;
    color: var(--vp-c-danger-1);
    line-height: normal;
}

.error-detail,
.error-hint {
    font-size: 13px;
    color: var(--vp-c-text-2);
}

.table-toolbar {
    display: flex;
    align-items: center;
    gap: 12px;
    flex-wrap: wrap;
    padding: 8px 12px;
    background: var(--vp-c-bg-soft);
    border-bottom: 1px solid var(--vp-c-divider);
    line-height: normal;
}

.table-search {
    flex: 1;
    min-width: 180px;
    max-width: 360px;
    padding: 6px 10px;
    border: 1px solid var(--vp-c-divider);
    border-radius: 6px;
    background: var(--vp-c-bg);
    color: var(--vp-c-text-1);
    font-size: 14px;
}

.table-search:focus {
    outline: 2px solid var(--vp-c-brand-1);
    outline-offset: -1px;
}

.table-count {
    margin-left: auto;
    font-size: 13px;
    color: var(--vp-c-text-2);
    white-space: nowrap;
    font-variant-numeric: tabular-nums;
}

.sticky-table thead th:focus-visible {
    outline: 2px solid var(--vp-c-brand-1);
    outline-offset: -2px;
}

.stock-modal-close:focus-visible,
.stock-modal-tabs button:focus-visible,
.chart-range button:focus-visible,
.stock-link:focus-visible {
    outline: 2px solid var(--vp-c-brand-1);
    outline-offset: 2px;
}

@media (max-width: 640px) {
    .table-wrapper {
        height: calc(100vh - 210px);
    }

    .sticky-table th,
    .sticky-table td {
        padding: 8px 10px;
        font-size: 13px;
    }

    .table-count {
        margin-left: 0;
    }

    .stock-modal {
        width: 100vw;
        height: 100vh;
        max-height: 100vh;
        border-radius: 0;
    }

    .stock-modal-title {
        font-size: 16px;
    }

    .stock-modal-tabs button {
        font-size: 13px;
        padding: 5px 10px;
    }

    .tier-label {
        width: 96px;
    }

    .tier-value {
        min-width: 90px;
    }
}
</style>

<!-- 非 scoped 樣式：打破 VitePress 內容區域寬度限制 -->
<style>
/* 展開所有 VitePress 內容容器至全寬 */
.VPDoc .container,
.VPDoc .content,
.VPDoc .content-container,
.vp-doc,
.vp-doc .container,
.VPContent {
  max-width: 100% !important;
  width: 100% !important;
}

.vp-doc {
  padding-left: 24px !important;
  padding-right: 24px !important;
}

/* 消除 h1 之後的間距 */
.vp-doc h1 + div .table-wrapper,
.vp-doc h1 + p .table-wrapper {
  margin-top: 0 !important;
}

/* 含表格的頁面：隱藏右側大綱並移除右側留白，讓表格延伸到視窗最右緣 */
@media (min-width: 960px) {
  .VPDoc:has(.table-wrapper) .aside {
    display: none !important;
  }

  .VPDoc:has(.table-wrapper),
  .VPDoc:has(.table-wrapper) .content,
  .vp-doc:has(.table-wrapper) {
    padding-right: 0 !important;
  }
}
</style>