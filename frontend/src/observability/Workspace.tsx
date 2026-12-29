import { lazy, Suspense, useEffect, useState, type ComponentType, type MouseEvent } from 'react';
import './workspace.css';
import { workspaceRequest } from '../services/intent/cityDemandWorkspace';
import { sessionHeaders } from '../services/browserSession';

const VIEW_LABELS = { overview: '總覽', events: '事件', journal: '回合紀錄', logs: '日誌', metrics: '指標', experiments: '實驗歷史' } as const;
const RANGE_LABELS = { '15m': '最近 15 分鐘', '1h': '最近 1 小時', '24h': '最近 24 小時', all: '全部' } as const;
const DEFAULT_RANGE = '1h';

export type ObservabilityView = keyof typeof VIEW_LABELS;
export type ObservabilityRange = keyof typeof RANGE_LABELS;
export type ObservabilityFilters = { roundId: string; range: ObservabilityRange };
export type ObservabilityViewProps = { filters: ObservabilityFilters };
export type AppRoute = { view: ObservabilityView | null; filters: ObservabilityFilters };
export type Navigate = (href: string) => void;

const VIEWS: Record<ObservabilityView, ComponentType<ObservabilityViewProps>> = {
    overview: lazy(() => import('./Dashboard').then(m => ({ default: m.Overview }))),
    events: lazy(() => import('./Events')),
    journal: lazy(() => import('../city-map/components/scenario/EventsPanel')),
    logs: lazy(() => import('./Logs')),
    metrics: lazy(() => import('./Dashboard').then(m => ({ default: m.Metrics }))),
    experiments: lazy(() => import('./Experiments')),
};

const has = (object: object, key: string) => Object.prototype.hasOwnProperty.call(object, key);

function readRoute(): AppRoute {
    const path = window.location.pathname.replace(/\/+$/, '');
    const query = new URLSearchParams(window.location.search);
    const range = query.get('range') ?? '';
    const section = /^\/observability(?:\/([^/]+))?$/.exec(path);
    const name = section ? section[1] ?? 'overview' : '';
    const view = path === '/experiments' ? 'experiments'
        : !section ? null
        : name !== 'experiments' && has(VIEW_LABELS, name) ? name as ObservabilityView : 'overview';
    return {
        view,
        filters: {
            roundId: query.get('roundId') ?? '',
            range: has(RANGE_LABELS, range) ? range as ObservabilityRange : DEFAULT_RANGE,
        },
    };
}

function hrefFor(view: ObservabilityView | null, { roundId, range }: ObservabilityFilters): string {
    const path = view === null ? '/' : view === 'experiments' ? '/experiments' : `/observability/${view}`;
    const query = new URLSearchParams();
    if (roundId) query.set('roundId', roundId);
    if (range !== DEFAULT_RANGE) query.set('range', range);
    const search = query.toString();
    return search ? `${path}?${search}` : path;
}

export function useAppRoute(): [AppRoute, Navigate] {
    const [route, setRoute] = useState(readRoute);
    useEffect(() => {
        const sync = () => setRoute(readRoute());
        window.addEventListener('popstate', sync);
        return () => window.removeEventListener('popstate', sync);
    }, []);
    const navigate: Navigate = (href) => {
        window.history.pushState(window.history.state, '', href);
        setRoute(readRoute());
    };
    return [route, navigate];
}

const navIcons = {
    city: 'M3 20V8h6v12m0 0V4h7v16m0-10h5v10M2 20h20M12 8h1m-1 4h1m-1 4h1',
    monitor: 'M2 12h5l3-8 4 16 3-8h5',
    experiments: 'M3 11a9 9 0 1 1 2.6 7.4M3 5v6h6m3-4v5l3 2',
    overview: 'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z',
    events: 'M6 3v4m0 4v3m0 4v3M12 9h9M12 16h6M4 9a2 2 0 1 0 4 0 2 2 0 1 0-4 0M4 16a2 2 0 1 0 4 0 2 2 0 1 0-4 0',
    logs: 'M4 3h16v18H4zM8 8h8M8 12h8m-8 4h5',
    journal: 'M4 3h16v18H4zM9 3v18m3-13h5m-5 4h5',
    metrics: 'M3 3v18h18M7 16l5-6 3 3 6-8',
};
type LinkProps = { href: string; current: boolean; navigate: Navigate; children: string; icon: keyof typeof navIcons };

function RouteLink({ href, current, navigate, children, icon }: LinkProps) {
    function follow(event: MouseEvent) {
        if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
        event.preventDefault();
        if (href !== window.location.pathname + window.location.search) navigate(href);
    }
    return <a href={href} aria-current={current ? 'page' : undefined} onClick={follow}>
        <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={navIcons[icon]}/></svg>
        {children}
    </a>;
}

export function TopNavigation({ route: { view, filters }, navigate }: { route: AppRoute; navigate: Navigate }) {
    const observing = view !== null && view !== 'experiments';
    return <nav className="obs-topnav" aria-label="主要導覽">
        <span className="obs-brand"><svg viewBox="0 0 28 28" width="26" height="26" aria-hidden="true">
            <rect x="1" y="1" width="26" height="26" rx="7" fill="var(--color-primary-600)"/>
            <path d="M7 20v-6m5 6V9m5 11V6m5 14V11" stroke="white" strokeWidth="2.5"/>
        </svg>5GCityVerse</span>
        <RouteLink icon="city" href={hrefFor(null, filters)} current={view === null} navigate={navigate}>城市模擬</RouteLink>
        <RouteLink icon="monitor" href={hrefFor('overview', filters)} current={observing} navigate={navigate}>系統觀測</RouteLink>
        <RouteLink icon="experiments" href={hrefFor('experiments', filters)} current={view === 'experiments'} navigate={navigate}>實驗歷史</RouteLink>
    </nav>;
}

export function ObservabilityWorkspace({ view, filters, navigate }: {
    view: ObservabilityView;
    filters: ObservabilityFilters;
    navigate: Navigate;
}) {
    const View = VIEWS[view];
    type RecentRun = { roundId: string; startedAt: number; participants: number; demands: number };
    const [runs, setRuns] = useState<RecentRun[]>([]);
    useEffect(() => {
        if (view === 'journal') return;
        const controller = new AbortController();
        workspaceRequest('/api/observability/experiments?limit=30', { signal: controller.signal, headers: sessionHeaders() })
            .then(data => {
                const rows = (data as { items: RecentRun[] }).items;
                if (Array.isArray(rows)) setRuns(rows);
            }).catch(() => { if (!controller.signal.aborted) setRuns([]); });
        return () => controller.abort();
    }, [view]);
    const apply = (next: Partial<ObservabilityFilters>) => {
        const target = new URL(hrefFor(view, { ...filters, ...next }), window.location.origin);
        for (const [key, value] of new URLSearchParams(window.location.search)) {
            if (!['range', 'roundId', 'at', 'before'].includes(key)) target.searchParams.append(key, value);
        }
        const href = target.pathname + target.search;
        if (href !== window.location.pathname + window.location.search) navigate(href);
    };
    return <div className="obs-workspace">
        {view !== 'experiments' && <nav className="obs-sidebar" aria-label="系統觀測">
            {(['overview', 'events', 'journal', 'logs', 'metrics'] as const).map((item) =>
                <RouteLink key={item} icon={item} href={hrefFor(item, filters)} current={view === item} navigate={navigate}>{VIEW_LABELS[item]}</RouteLink>)}
        </nav>}
        <main className="obs-main" key={view}>
            <header className="obs-header">
                <h1>{VIEW_LABELS[view]}</h1>
                {view !== 'journal' && <form className="obs-filters" onSubmit={(event) => {
                    event.preventDefault();
                    apply({ roundId: String(new FormData(event.currentTarget).get('roundId') ?? '').trim() });
                }}>
                    <label>回合 ID<input type="search" list="recent-rounds" key={filters.roundId} name="roundId" defaultValue={filters.roundId} placeholder={view === 'overview' || view === 'metrics' ? '最新回合' : '全部回合'} autoComplete="off" spellCheck={false}/></label>
                    <datalist id="recent-rounds">{runs.map(run => <option key={run.roundId} value={run.roundId}
                        label={`${new Date(run.startedAt * 1000).toLocaleString('zh-TW', {hour12:false})} · ${run.participants} UE · ${run.demands} 項需求`}/>)}</datalist>
                    <label>時間範圍<select value={filters.range} onChange={(event) => apply({ range: event.target.value as ObservabilityRange })}>
                        {Object.entries(RANGE_LABELS).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
                    </select></label>
                    <button type="submit">套用</button>
                </form>}
            </header>
            <Suspense fallback={<p className="obs-empty" role="status">載入中…</p>}>
                <View key={JSON.stringify([view, filters])} filters={filters}/>
            </Suspense>
        </main>
    </div>;
}
