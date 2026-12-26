---
aside: false
pageClass: wide-detail-page
---

<script setup>
import StockDetailView from '/.vitepress/components/StockDetailView.vue';
</script>

# 🔍 個股全方位健檢總覽

> 參考 **彙整清單_整理版** 的完整檢視邏輯，將單一檔股票的 **公司基本資料、本益比 6 級距與河流圖、動態出場試算、MACD 多空動能與轉折訊號、價量多週期均線 (1/5/20/60MA)、TDCC 集保大戶籌碼、獲利與現金流財報、近 5 年股利政策、近 3 年回測對比** 濃縮在同一寬版畫面。

<StockDetailView />

<style>
.wide-detail-page .VPDoc {
  padding: 24px 24px 64px !important;
}

.wide-detail-page .VPDoc .container,
.wide-detail-page .VPDoc .content,
.wide-detail-page .VPDoc .content-container {
  max-width: 100% !important;
  width: 100% !important;
}

.wide-detail-page .VPDoc .content {
  padding: 0 12px !important;
}

@media (min-width: 960px) {
  .wide-detail-page .VPDoc.has-aside .content-container {
    max-width: 100% !important;
  }
}
</style>
