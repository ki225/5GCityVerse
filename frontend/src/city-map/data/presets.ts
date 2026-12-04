import { siteNames } from '../../i18n/terms'
import { CityMap, DataCenter, Gnb } from '../domain/model'
import { parseCityCatalog, type CityAccessCatalog } from '../../onprem/services/city/cityCatalog'

/** Render declarations only: never fabricate NF/UE/transport/readiness. */
export function createCityPreset(raw: CityAccessCatalog) {
  const catalog = parseCityCatalog(raw), b = catalog.coordinates.bounds
  const width = b.xMax-b.xMin, height = b.yMax-b.yMin, glyph = Math.min(width,height)/35
  // Hierarchy by size: central > distributed > edge; a gNB is a slim tower drawn in screen pixels.
  const span = { central: 3.2, distributed: 2.4, edge: 1.7 } as const, rise = { central: 1.9, distributed: 1.5, edge: 1.1 } as const
  const map = new CityMap({ width, height, minX: b.xMin, minY: b.yMin })
  map.batch(() => {
    for (const site of catalog.sites) map.add(new DataCenter(site.tier, {
      id: site.siteId, label: site.siteId, ...site.position, width: glyph*span[site.tier], depth: glyph*span[site.tier], height: glyph*rise[site.tier],
      details: { 類型: siteNames[site.tier] },
    }))
    for (const gnb of catalog.gnbs) map.add(new Gnb({ id: gnb.cellId, label: gnb.cellId, ...gnb.position,
      width: glyph*.7, depth: glyph*.7, height: glyph*2.4 }))
  })
  return { map }
}
