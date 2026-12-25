import { lazy, Suspense, useEffect, useState, type ComponentType, type MouseEvent } from 'react';
import './workspace.css';
import { workspaceRequest } from '../services/intent/cityDemandWorkspace';
import { sessionHeaders } from '../services/browserSession';

const VIEW_LABELS = { overview: '總覽', events: '事件', logs: '日誌', metrics: '指標', experiments: '實驗歷史' } as const;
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

type LinkProps = { href: string; current: boolean; navigate: Navigate; children: string };

function RouteLink({ href, current, navigate, children }: LinkProps) {
    function follow(event: MouseEvent) {
        if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
        event.preventDefault();
        if (href !== window.location.pathname + window.location.search) navigate(href);
    }
    return <a href={href} aria-current={current ? 'page' : undefined} onClick={follow}>{children}</a>;
}

export function TopNavigation({ route: { view, filters }, navigate }: { route: AppRoute; navigate: Navigate }) {
    const observing = view !== null && view !== 'experiments';
    return <nav className="obs-topnav" aria-label="主要導覽">
        <span className="obs-brand"><svg viewBox="0 0 28 28" width="26" height="26" aria-hidden="true">
            <rect x="1" y="1" width="26" height="26" rx="7" fill="var(--color-primary-600)"/>
            <path d="M7 20v-6m5 6V9m5 11V6m5 14V11" stroke="white" strokeWidth="2.5"/>
        </svg>5GCityVerse</span>
        <RouteLink href={hrefFor(null, filters)} current={view === null} navigate={navigate}>城市模擬</RouteLink>
        <RouteLink href={hrefFor('overview', filters)} current={observing} navigate={navigate}>系統觀測</RouteLink>
        <RouteLink href={hrefFor('experiments', filters)} current={view === 'experiments'} navigate={navigate}>實驗歷史</RouteLink>
    </nav>;
}

export function ObservabilityWorkspace({ view, filters, navigate }: {
    view: ObservabilityView;
    filters: ObservabilityFilters;
    navigate: Navigate;
}) {
    const View = VIEWS[view];
    const [runs, setRuns] = useState<string[]>([]);
    useEffect(() => {
        const controller = new AbortController();
        workspaceRequest('/api/observability/experiments?limit=30', { signal: controller.signal, headers: sessionHeaders() })
            .then(data => {
                const rows = (data as { items: { roundId: string }[] }).items;
                if (Array.isArray(rows)) setRuns(rows.map(r => r.roundId));
            }).catch(() => setRuns([]));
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
            {(['overview', 'events', 'logs', 'metrics'] as const).map((item) =>
                <RouteLink key={item} href={hrefFor(item, filters)} current={view === item} navigate={navigate}>{VIEW_LABELS[item]}</RouteLink>)}
        </nav>}
        <main className="obs-main">
            <header className="obs-header">
                <h1>{VIEW_LABELS[view]}</h1>
                <form className="obs-filters" onSubmit={(event) => {
                    event.preventDefault();
                    apply({ roundId: String(new FormData(event.currentTarget).get('roundId') ?? '').trim() });
                }}>
                    <label>回合 ID<input list="recent-rounds" key={filters.roundId} name="roundId" defaultValue={filters.roundId} placeholder={view === 'overview' || view === 'metrics' ? '最新回合' : '全部回合'} autoComplete="off" spellCheck={false}/></label>
                    <datalist id="recent-rounds">{runs.map(id => <option key={id} value={id}/>)}</datalist>
                    <label>時間範圍<select value={filters.range} onChange={(event) => apply({ range: event.target.value as ObservabilityRange })}>
                        {Object.entries(RANGE_LABELS).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
                    </select></label>
                    <button type="submit">套用</button>
                </form>
            </header>
            <Suspense fallback={<p className="obs-empty">載入中…</p>}>
                <View key={JSON.stringify([view, filters])} filters={filters}/>
            </Suspense>
        </main>
    </div>;
}
