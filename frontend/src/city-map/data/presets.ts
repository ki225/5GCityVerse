import { siteNames } from '../../i18n/terms'
import { CityMap, DataCenter, Gnb } from '../domain/model'
import { parseCityCatalog, type CityAccessCatalog } from '../../onprem/services/city/cityCatalog'

/** Render declarations only: never fabricate NF/UE/transport/readiness. */
export function createCityPreset(raw: CityAccessCatalog) {
  const catalog = parseCityCatalog(raw), b = catalog.coordinates.bounds
  const width = b.xMax-b.xMin, height = b.yMax-b.yMin, glyph = Math.min(width,height)/35
  const map = new CityMap({ width, height, minX: b.xMin, minY: b.yMin })
  map.batch(() => {
    for (const site of catalog.sites) map.add(new DataCenter(site.tier, {
      id: site.siteId, label: site.siteId, ...site.position, width: glyph, depth: glyph, height: glyph*.7,
      details: { 類型: siteNames[site.tier] },
    }))
    for (const gnb of catalog.gnbs) map.add(new Gnb({ id: gnb.cellId, label: gnb.cellId, ...gnb.position,
      width: glyph*.25, depth: glyph*.25, height: glyph }))
  })
  return { map }
}
