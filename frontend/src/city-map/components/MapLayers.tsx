import type { CityMapRenderer } from '../rendering/renderer'
import { FloatingDetails, PulseValue } from './CityMotion'
import type { ReactNode } from 'react'
import { siteNames, terms } from '../../i18n/terms'
import { statusMeta } from '../../theme/status'

const symbols = {
  zoomIn: <path d="M4 10h12M10 4v12"/>,
  zoomOut: <path d="M4 10h12"/>,
  resetView: <path d="M4 8a6 6 0 1 1 0 5M4 3v5h5"/>,
  links: <><circle cx="5" cy="15" r="2.5"/><circle cx="15" cy="5" r="2.5"/><path d="m7 13 6-6"/></>,
  status: <path d="M1 11h4l3-7 4 13 3-8 1 2h3"/>,
  labels: <><path d="M3 6V4h14v2M10 4v12m-3 0h6"/></>,
  unbound: <path d="m8 13-2 2a2.8 2.8 0 0 1-4-4l3-3m7-1 2-2a2.8 2.8 0 0 1 4 4l-3 3M7 2v3M2 6h3m8 12v-3m5-1h-3"/>,
  ue: <><rect x="5.5" y="2" width="9" height="16" rx="2"/><path d="M9 15h2"/></>,
  gnb: <><path d="m7 18 3-10 3 10m-5-3h4M5 4a7 7 0 0 0 0 9m10-9a7 7 0 0 1 0 9"/><circle cx="10" cy="7" r="1.5"/></>,
  central: <><path d="M6 9a3.5 3.5 0 0 1 6.6-1.4A2.8 2.8 0 0 1 14 13H6.5A2.3 2.3 0 0 1 6 9z"/><rect x="3" y="14" width="14" height="4" rx="1"/></>,
  distributed: <><rect x="4" y="10" width="12" height="7" rx="1"/><rect x="6.5" y="4" width="7" height="6" rx="1"/></>,
  edge: <><rect x="5" y="9" width="10" height="8" rx="1"/><path d="M10 9V5m-3 0a4 4 0 0 1 6 0"/></>,

  legend: <><path d="M7 5h10M7 10h10M7 15h10M3 5h.1M3 10h.1M3 15h.1"/></>,
} satisfies Record<string, ReactNode>

function Icon({ name }: { name: keyof typeof symbols }) {
  return <svg width="18" height="18" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.6"
    strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">{symbols[name]}</svg>
}

interface LayerSwitch {
  visible: boolean
  setVisible: (visible: boolean) => void
}

export function MapLayers({ links, status, labels, unbound, renderer, children }: {
  children?:ReactNode; renderer: CityMapRenderer | null; links: LayerSwitch; status: LayerSwitch; labels: LayerSwitch; unbound: boolean
}) {
  const layers = { links, status, labels }
  return <div className="map-layers" role="group" aria-label={terms.mapLayers}>
    {(['zoomIn','zoomOut','resetView'] as const).map(name =>
      <button key={name} type="button" aria-label={terms[name]} data-tip={terms[name]}
        onClick={()=>name==='resetView' ? renderer?.resetView() : renderer?.zoomBy(name==='zoomIn'?1.2:1/1.2)}><Icon name={name}/></button>)}
    {children}
    {unbound && <span className="map-binding" role="img" tabIndex={0} aria-label={terms.unbound}
      style={{ color: statusMeta.unknown.color }} data-tip={terms.unbound}><Icon name="unbound"/></span>}
    {(['links', 'status', 'labels'] as const).map(name =>
      <button type="button" key={name} aria-label={terms[name]} aria-pressed={layers[name].visible}
        data-tip={terms[name]} onClick={() => layers[name].setVisible(!layers[name].visible)}><Icon name={name}/></button>)}
  </div>
}

export function MapLegend({ total, unlocated }: { total?: number; unlocated?: number }) {
  return <FloatingDetails className="map-legend" summary={<><Icon name="legend"/><span>{terms.legend}</span><span><PulseValue value={total}>{terms.ue} {total ?? '—'}</PulseValue></span><span>{terms.unlocated} {unlocated ?? '—'}</span></>}>
    <div className="map-legend-key">
      <div className="map-legend-status">{Object.entries(statusMeta).map(([key, meta]) =>
        <span key={key}><i data-status={key} style={{ color: meta.color }}/>{meta.label}</span>)}</div>
      <div>{(['ue', 'gnb'] as const).map(name =>
        <span key={name}><Icon name={name}/>{terms[name]}</span>)}</div>
      <div className="map-legend-tiers">{(['central', 'distributed', 'edge'] as const).map(tier =>
        <span key={tier} data-tier={tier}><Icon name={tier}/>{siteNames[tier]}</span>)}</div>
      <div><span><i className="map-link-sample"/>{terms.connected}</span><span><i className="map-link-sample expected"/>{terms.expected}</span></div>
      <div><span><i className="map-link-sample air"/>無線(空中)</span><span><i className="map-link-sample wired"/>有線回程</span></div>
    </div>
  </FloatingDetails>
}
