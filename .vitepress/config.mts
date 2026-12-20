import { defineConfig } from 'vitepress'

const isProduction = process.env.NODE_ENV === 'production';
const BASE_URL = isProduction ? '/StockVitePress/' : '';

// https://vitepress.dev/reference/site-config
export default defineConfig({
  base: `${BASE_URL}`,
  title: "Stock VitePress",
  description: "use vitepress display stock info",
  themeConfig: {
    // https://vitepress.dev/reference/default-theme-config
    nav: [
      { text: 'Home', link: '/' },
      { text: '🎯 選股卡片牆', link: '/Stock_GVI_Radar' },
      { text: '🔍 個股全方位健檢', link: '/Stock_GVI_Detail' },
      { text: 'GVI 回測儀表板', link: '/Stock_GVI_Backtest' }
    ],

    sidebar: [
      {
        text: '選股與回測分析',
        items: [
          { text: '🎯 選股探測卡片牆', link: '/Stock_GVI_Radar' },
          { text: '🔍 個股全方位健檢', link: '/Stock_GVI_Detail' },
          { text: '📈 GVI 回測與買賣時機', link: '/Stock_GVI_Backtest' },
          { text: '📑 GVI + 三因子原始清單', link: '/Stock_GVI_ThreeFactor' },
          { text: '📊 篩選基本資料', link: '/basic_stock_info' },
          { text: '🏛️ 三大法人', link: '/institutionI_investors' }
        ]
      }
    ],

    socialLinks: [
      { icon: 'github', link: 'https://github.com/vuejs/vitepress' }
    ]
  }
})
