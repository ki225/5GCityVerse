import { Building, Landscape, type CityObject, type ObjectConfig } from '../domain/model'
import { CityLandmark } from '../domain/landmarks'
import { sceneryNames } from '../../i18n/terms'

// These objects belong only to the illustrator. They never enter the network graph or spatial index.
function createScenery() {
  const items: CityObject[] = []
  const config = (id: string, label: string, x: number, y: number, width: number, depth: number, height: number): ObjectConfig =>
    ({ id, label, x, y, width, depth, height })
  items.push(new Landscape('road', config('road-ew', sceneryNames.avenue, 12, 12, 24, .7, 0)))
  items.push(new Landscape('road', config('road-ns', sceneryNames.avenue, 12, 12, .7, 24, 0)))
  for (const n of [3, 9, 15, 21]) {
    items.push(new Landscape('road', config(`road-x-${n}`, sceneryNames.street, n, 12, .35, 24, 0)))
    items.push(new Landscape('road', config(`road-y-${n}`, sceneryNames.street, 12, n, 24, .35, 0)))
  }
  items.push(new Landscape('water', config('port-water', sceneryNames.harbor, 1, 19.5, 2, 7, 0)))
  for (let i = 0; i < 16; i++) {
    items.push(new Building('house', config(`home-${i}`, `${sceneryNames.home} ${i + 1}`, 2.2 + (i % 4) * 2.3, 2.2 + Math.floor(i / 4) * 2.2, .9, .75, .65)))
  }
  items.push(new Building('hospital', config('hospital', sceneryNames.hospital, 4.2, 10.2, 2.4, 1.8, 1.05)))
  items.push(new Building('school', config('school', sceneryNames.school, 9.7, 4.4, 2.2, 1.6, .85)))
  items.push(new Building('arena', config('arena', sceneryNames.arena, 18.5, 4.5, 4.3, 3.3, .8)))
  for (let i = 0; i < 6; i++) items.push(new Building('shop', config(`shop-${i}`, `${sceneryNames.shop} ${i + 1}`, 14.2 + (i % 3) * 3, 8.3 + Math.floor(i / 3) * 1.9, 1, .8, 1.25 + (i % 3) * .5)))
  for (let i = 0; i < 4; i++) items.push(new Building(i % 2 ? 'warehouse' : 'factory', config(`factory-${i}`, i % 2 ? sceneryNames.warehouse : sceneryNames.factory, 4.5 + (i % 2) * 5, 15.5 + Math.floor(i / 2) * 5, 2.4, 1.6, .9)))
  items.push(new Building('station', config('station', sceneryNames.station, 19, 19.5, 3.4, 2, 1)))
  items.push(new CityLandmark('railway', config('railway', sceneryNames.rail, 19, 21, 9, .55, .04)))
  items.push(new CityLandmark('train', config('train', sceneryNames.train, 18.6, 21, 3.8, .38, .35)))
  items.push(new CityLandmark('ship', config('cargo-ship', sceneryNames.ship, 1, 18.6, 1.6, .7, .5)))
  items.push(new CityLandmark('crane', config('port-crane', sceneryNames.crane, 2.7, 19.5, 1.2, .9, 1.7)))
  for (let i = 0; i < 5; i++) items.push(new Building('shop', config(`office-${i}`, sceneryNames.office, 14.2 + (i % 3) * 3.1, 14.2 + Math.floor(i / 3) * 2.4, .9, .8, 1 + (i % 2) * .5)))
  for (let i = 0; i < 42; i++) {
    const x = .8 + ((i * 7) % 23), y = .8 + ((i * 11) % 23)
    if (Math.abs(x - 12) < 1 || Math.abs(y - 12) < 1) continue
    items.push(new Landscape('tree', config(`tree-${i}`, sceneryNames.tree, x, y, .28, .28, .4)))
  }
  return items.sort((a, b) => a.position.x + a.position.y - b.position.x - b.position.y)
}

const objects = createScenery()
const ground = (object: CityObject) => ['road', 'water', 'landmark:railway'].includes(object.kind)
export const streets = objects.filter(ground)
export const skyline = objects.filter(object => !ground(object))

/** True when a world point (metres) lies on the drawn water (the harbour). The illustration covers the city in a 24x24 grid;
 *  this inverts that mapping, so a UE is never placed where the map shows water. */
export function waterAt(world: { x: number; y: number }, dimensions: { width: number; height: number; minX: number; minY: number }) {
  const unit = Math.min(dimensions.width, dimensions.height) / 24
  if (!(unit > 0)) return false
  const x = (world.x - (dimensions.minX + (dimensions.width - unit * 24) / 2)) / unit
  const y = (world.y - (dimensions.minY + (dimensions.height - unit * 24) / 2)) / unit
  return objects.some(object => object.kind === 'water' && x >= object.bounds.x && x <= object.bounds.x + object.bounds.width
    && y >= object.bounds.y && y <= object.bounds.y + object.bounds.height)
}
