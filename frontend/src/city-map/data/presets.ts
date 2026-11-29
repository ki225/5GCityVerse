import { CityMap, DataCenter, Gnb, Landscape } from '../domain/model'
import { parseCityCatalog, type CityAccessCatalog } from '../../onprem/services/city/cityCatalog'

/** Render declarations only: never fabricate NF/UE/transport/readiness. */
export function createCityPreset(raw: CityAccessCatalog) {
  const catalog = parseCityCatalog(raw), b = catalog.coordinates.bounds
  const width = b.xMax-b.xMin, height = b.yMax-b.yMin, glyph = Math.min(width,height)/35
  const map = new CityMap({ width, height, minX: b.xMin, minY: b.yMin })
  map.batch(() => {
    map.add(new Landscape('road', { id: 'display-axis:x', label: '圖面座標軸（非基礎設施）', x: (b.xMin+b.xMax)/2,
      y: (b.yMin+b.yMax)/2, width, depth: glyph/8, height: 0 }))
    map.add(new Landscape('road', { id: 'display-axis:y', label: '圖面座標軸（非基礎設施）', x: (b.xMin+b.xMax)/2,
      y: (b.yMin+b.yMax)/2, width: glyph/8, depth: height, height: 0 }))
    for (const site of catalog.sites) map.add(new DataCenter(site.tier, {
      id: site.siteId, label: site.siteId, ...site.position, width: glyph, depth: glyph, height: glyph*.7,
      details: { 類型: site.tier, 狀態: '宣告設施；NF / Pod / Ready 尚未觀測', 單位: 'm', 配置版本: catalog.configRevision },
    }))
    for (const gnb of catalog.gnbs) map.add(new Gnb({ id: gnb.cellId, label: gnb.cellId, ...gnb.position,
      width: glyph*.25, depth: glyph*.25, height: glyph, details: { 狀態: '宣告 gNB；native 接入尚未觀測', 單位: 'm' } }))
  })
  return { map }
}
