---
aside: false
pageClass: wide-detail-page
---

<script setup>
import StockRadarWall from '/.vitepress/components/StockRadarWall.vue';
</script>

<StockRadarWall />

<style>
.wide-detail-page .VPDoc {
  padding: 20px 20px 64px !important;
}

.wide-detail-page .VPDoc .container,
.wide-detail-page .VPDoc .content,
.wide-detail-page .VPDoc .content-container {
  max-width: 100% !important;
  width: 100% !important;
}

.wide-detail-page .VPDoc .content {
  padding: 0 8px !important;
}

@media (min-width: 960px) {
  .wide-detail-page .VPDoc.has-aside .content-container {
    max-width: 100% !important;
  }
}
</style>
