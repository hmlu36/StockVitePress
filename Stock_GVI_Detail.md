---
aside: false
pageClass: wide-detail-page
---

<script setup>
import StockDetailView from '/.vitepress/components/StockDetailView.vue';
</script>

# 🔍 個股全方位健檢與實戰決策

> 以 **「4 問實戰決策儀表板」** 為核心（**① 操作定調 × ② 風報比與關鍵價位尺 × ③ 財報紅旗掃描 × ④ 土洋大戶籌碼同步率**），第一屏快速掌握買賣依據；需要深究時再切換分頁展開河流圖、K 線 MACD、集保籌碼與完整財報檢核。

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
