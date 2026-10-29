# Global colors

`colors.json` 是前端共用色卡。修改顏色後重新建置前端。

- `primary`：城市綠色，步驟選取、按鈕、連結、AI 決策強調。
- `slate`／`gray`：文字、邊框、停用狀態的暖灰色階。
- `surface`：頁面、面板、地圖、卡片及輸入欄背景。
- `red`、`amber`、`green` 等：錯誤、警告及成功的語意色階。
- `slice`：既有四種 slice 的識別色。
- `map`：Canvas 背景、UE 識別色與共用建築材質。

使用方式：

```tsx
// React / Tailwind
<button className="bg-primary-600 text-white hover:bg-primary-700">儲存</button>

// SVG / Canvas
import { colors } from './colors'
context.fillStyle = colors.map.background
```

```css
/* main.tsx 在 React 掛載前安裝全部色卡變數 */
.card { background: var(--color-surface-card); color: var(--color-primary-900); }
```

Tailwind 設定直接讀取同一份 JSON；一般 CSS 使用 `--color-{分類}-{色階}`。新增產品元件應引用色卡，避免另外寫死紫色或藍色主題。城市立體模型各零件的局部明暗仍由各 painter 定義，不受操作元件的主色取代。
