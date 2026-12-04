import { Landscape, type CityObject, type ObjectConfig } from '../domain/model'

// Only the faint street grid is kept as a spatial reference. Buildings, landmarks, trees and water are no longer drawn,
// so nothing on the map except the network (sites, gNBs, UEs) can block a click or a UE placement.
function createStreets() {
  const items: CityObject[] = []
  const config = (id: string, x: number, y: number, width: number, depth: number): ObjectConfig => ({ id, label: id, x, y, width, depth, height: 0 })
  items.push(new Landscape('road', config('road-ew', 12, 12, 24, .7)))
  items.push(new Landscape('road', config('road-ns', 12, 12, .7, 24)))
  for (const n of [3, 9, 15, 21]) {
    items.push(new Landscape('road', config(`road-x-${n}`, n, 12, .35, 24)))
    items.push(new Landscape('road', config(`road-y-${n}`, 12, n, 24, .35)))
  }
  return items
}

export const streets = createStreets()
