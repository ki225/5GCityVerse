import { Landscape, type ObjectConfig } from '../domain/model'
import { sceneryNames } from '../../i18n/terms'

// Geographic reference only. These objects never enter the network graph or spatial index.
function createStreets() {
  const items: Landscape[] = []
  const config = (id: string, label: string, x: number, y: number, width: number, depth: number): ObjectConfig =>
    ({ id, label, x, y, width, depth, height: 0 })
  items.push(new Landscape('road', config('road-ew', sceneryNames.avenue, 12, 12, 24, .7)))
  items.push(new Landscape('road', config('road-ns', sceneryNames.avenue, 12, 12, .7, 24)))
  for (const n of [3, 9, 15, 21]) {
    items.push(new Landscape('road', config(`road-x-${n}`, sceneryNames.street, n, 12, .35, 24)))
    items.push(new Landscape('road', config(`road-y-${n}`, sceneryNames.street, 12, n, 24, .35)))
  }
  items.push(new Landscape('water', config('port-water', sceneryNames.harbor, 1, 19.5, 2, 7)))
  return items.sort((a, b) => a.position.x + a.position.y - b.position.x - b.position.y)
}

export const streets = createStreets()
