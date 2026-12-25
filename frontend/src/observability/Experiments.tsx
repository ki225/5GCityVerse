import { useEffect, useState, type MouseEvent, type ReactNode } from 'react';
import { sessionHeaders } from '../services/browserSession';
import { WorkspaceError, workspaceRequest } from '../services/intent/cityDemandWorkspace';
import type { ObservabilityViewProps } from './Workspace';
import './experiments.css';

type Row = {
    id: number;
    roundId: string;
    startedAt: number;
    observedAt: number;
    stage: string;
    participants: number;
    demands: number;
    decisions: number;
    met: number | null;
    evaluated: number | null;
    totalCost: number | null;
    configRevision: string;
};
type Page = { items: Row[]; next: number | null };
type Site = { id: string; tier: string; position: number[]; usedNfPods: number | null; maxNfPods: number | null };
type Route = { ueId: string; gnb: string | null; upf: string | null; site: string | null; applicationSite: string | null };
type Frame = { at: number; stage: string; sites: Site[]; cells: { id: string; position: number[] }[]; routes: Route[] };
type Detail = {
    round: Row;
    digest: string;
    scenarioRevision: string;
    cleanup: string | null;
    demands: { id: string; ueId: string; serviceId: string; state: string; gnb: string | null; upf: string | null }[];
    decisions: { operation: string; at: string; action: string | null; phase: string; deployment: string | null; outcome: string | null; rollback: string | null }[];
    frames: { at: number; stage: string; sequence: number }[];
};

const time = (at: number) => new Date(at * 1000).toLocaleString('zh-TW', { hour12: false });
const value = (item: string | number | null) => item === null ? '—' : item.toLocaleString('zh-TW');
const met = (row: Row) => row.met === null || row.evaluated === null ? '—' : `${row.met} / ${row.evaluated}`;

function message(error: unknown) {
    if (error instanceof WorkspaceError) return `實驗歷史服務無法使用（HTTP ${error.status}）`;
    return error instanceof Error && error.name !== 'AbortError' ? error.message : '要求逾時';
}

function useExperiments<T>(query: string, valid: (data: T) => boolean) {
    const [reload, setReload] = useState(0);
    const [result, setResult] = useState<{ query: string; data: T }>();
    const [error, setError] = useState('');

    useEffect(() => {
        const controller = new AbortController();
        setError('');
        void (async () => {
            try {
                const data = await workspaceRequest(`/api/observability/experiments?${query}`, { headers: sessionHeaders(), signal: controller.signal }) as T;
                if (!valid(data)) throw new Error('回應格式錯誤');
                if (!controller.signal.aborted) setResult({ query, data });
            } catch (failure) {
                if (!controller.signal.aborted) setError(message(failure));
            }
        })();
        return () => controller.abort();
    }, [query, reload]);

    return { data: result?.query === query ? result.data : undefined, error, refresh: () => setReload((count) => count + 1) };
}

function follow(event: MouseEvent<HTMLAnchorElement>) {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    window.history.pushState(window.history.state, '', event.currentTarget.getAttribute('href'));
    window.dispatchEvent(new PopStateEvent('popstate', { state: window.history.state }));
}

function Link({ href, children }: { href: string; children: ReactNode }) {
    return <a href={href} onClick={follow}>{children}</a>;
}

function Status({ loaded, error, refresh }: { loaded: boolean; error: string; refresh: () => void }) {
    return <>
        {error && <p className="obs-exp-error" role="alert">載入失敗：{error}{loaded && '（顯示的是先前資料）'}</p>}
        {!loaded && !error && <p className="obs-empty">載入中…</p>}
        <div className="obs-exp-bar"><button type="button" onClick={refresh}>重新整理</button></div>
    </>;
}

function Table({ label, columns, rows }: { label: string; columns: string[]; rows: { key: string | number; cells: ReactNode[] }[] }) {
    return <div className="obs-exp-scroll" role="region" aria-label={label} tabIndex={0}>
        <table>
            <thead><tr>{columns.map((column) => <th key={column} scope="col">{column}</th>)}</tr></thead>
            <tbody>{rows.map((row) => <tr key={row.key}>{row.cells.map((cell, index) => <td key={columns[index]}>{cell}</td>)}</tr>)}</tbody>
        </table>
    </div>;
}

function Topology({ frame }: { frame: Frame }) {
    const placed = <T extends { position: number[] }>(items: T[]) =>
        items.filter((item) => Number.isFinite(item.position?.[0]) && Number.isFinite(item.position?.[1]));
    const sites = placed(frame.sites);
    const cells = placed(frame.cells);
    const all = [...sites, ...cells];
    if (!all.length) return <p className="obs-empty">此影格沒有可繪製的位置資料。</p>;

    const xs = all.map((item) => item.position[0]);
    const ys = all.map((item) => item.position[1]);
    const left = Math.min(...xs);
    const top = Math.min(...ys);
    const width = Math.max(...xs) - left;
    const height = Math.max(...ys) - top;
    const scale = Math.min(680 / (width || 1), 340 / (height || 1));
    const point = ({ position }: { position: number[] }) => [
        400 + (position[0] - left - width / 2) * scale,
        230 + (position[1] - top - height / 2) * scale,
    ];
    const links = new Map<string, { from: number[]; to: number[]; application: boolean }>();
    for (const route of frame.routes) {
        const cell = cells.find((item) => item.id === route.gnb);
        const site = sites.find((item) => item.id === route.site);
        const application = sites.find((item) => item.id === route.applicationSite);
        if (cell && site) links.set(JSON.stringify([cell.id, site.id]), { from: point(cell), to: point(site), application: false });
        if (site && application && site !== application)
            links.set(JSON.stringify([site.id, application.id, true]), { from: point(site), to: point(application), application: true });
    }

    return <figure className="obs-exp-map">
        <svg viewBox="0 0 800 460" role="img" aria-label={`${time(frame.at)} 的歷史拓樸：${sites.length} 個站點、${cells.length} 個基地台；詳細內容見下方表格`}>
            {[...links].map(([key, { from, to, application }]) =>
                <line key={key} className={application ? 'obs-exp-application' : 'obs-exp-access'} x1={from[0]} y1={from[1]} x2={to[0]} y2={to[1]}/>)}
            {sites.map((site) => {
                const [x, y] = point(site);
                return <g key={site.id}>
                    <title>{`站點 ${site.id}（${site.tier}）`}</title>
                    <rect className="obs-exp-site" x={x - 11} y={y - 11} width={22} height={22} rx={4}/>
                    <text x={x} y={y - 17}>{site.id}</text>
                </g>;
            })}
            {cells.map((cell) => {
                const [x, y] = point(cell);
                return <g key={cell.id}>
                    <title>{`基地台 ${cell.id}`}</title>
                    <circle className="obs-exp-cell" cx={x} cy={y} r={7}/>
                    <text x={x} y={y + 22}>{cell.id}</text>
                </g>;
            })}
        </svg>
        <figcaption>方形：站點 · 圓形：基地台 · 實線：基地台至 UPF 站點 · 虛線：UPF 站點至應用站點</figcaption>
    </figure>;
}

function History({ frames, roundId }: { frames: Detail['frames']; roundId: string }) {
    const [selected, setSelected] = useState<number>();
    const ordered = [...frames].sort((a, b) => a.at - b.at);
    const index = selected ?? ordered.length - 1;
    const frame = ordered[index];
    if (!frame) return <p className="obs-empty">此回合未保存拓撲快照。</p>;

    return <>
        <label className="obs-exp-frame">快照
            <select value={index} onChange={(event) => setSelected(Number(event.target.value))}>
                {ordered.map((item, position) => <option key={position} value={position}>{position + 1}. {time(item.at)} · {item.stage}</option>)}
            </select>
        </label>
        <FrameView roundId={roundId} sequence={frame.sequence}/>
    </>;
}

function FrameView({ roundId, sequence }: { roundId: string; sequence: number }) {
    const query = new URLSearchParams({ roundId, frame: String(sequence) });
    const { data: frame, error, refresh } = useExperiments<Frame>(query.toString(),
        f => !!f && [f.sites, f.cells, f.routes].every(Array.isArray));
    if (!frame) return <Status loaded={false} error={error} refresh={refresh}/>;
    return <>
        <Topology frame={frame}/>
        <h3>站點</h3>
        <Table label="站點" columns={['站點', '層級', 'NF Pod（使用／上限）']} rows={frame.sites.map((site) => ({
            key: site.id, cells: [site.id, site.tier, `${value(site.usedNfPods)} / ${value(site.maxNfPods)}`],
        }))}/>
        <h3>路由</h3>
        {!frame.routes.length ? <p className="obs-empty">此影格沒有路由。</p>
            : <Table label="路由" columns={['UE', '基地台', 'UPF', 'UPF 站點', '應用站點']} rows={frame.routes.map((route, position) => ({
                key: position,
                cells: [route.ueId, value(route.gnb), value(route.upf), value(route.site), value(route.applicationSite)],
            }))}/>}
    </>;
}

function Round({ roundId, range }: ObservabilityViewProps['filters']) {
    const { data, error, refresh } = useExperiments<Detail>(new URLSearchParams({ roundId }).toString(),
        (detail) => !!detail?.round && [detail.demands, detail.decisions, detail.frames].every(Array.isArray)
            && detail.frames.every((frame) => Number.isSafeInteger(frame.sequence)));
    const scope = new URLSearchParams({ roundId, range: 'all' });

    return <section className="obs-exp">
        <nav className="obs-exp-bar" aria-label="回合相關頁面">
            <Link href={`/experiments?${new URLSearchParams({ range })}`}>← 回到實驗清單</Link>
            <Link href={`/observability/events?${scope}`}>事件</Link>
            <Link href={`/observability/metrics?${scope}`}>指標</Link>
            <Link href={`/observability/logs?${scope}`}>日誌</Link>
        </nav>
        <Status loaded={!!data} error={error} refresh={refresh}/>
        {data && <>
            <h2>回合 {data.round.roundId}</h2>
            <dl className="obs-exp-summary">{[
                ['開始時間', time(data.round.startedAt)],
                ['最後觀測', time(data.round.observedAt)],
                ['階段', data.round.stage],
                ['參與者', value(data.round.participants)],
                ['需求', value(data.round.demands)],
                ['決策', value(data.round.decisions)],
                ['達標／已評估', met(data.round)],
                ['總成本', value(data.round.totalCost)],
                ['設定版本', data.round.configRevision],
                ['情境版本', data.scenarioRevision],
                ['摘要雜湊', data.digest],
                ['清理狀態', value(data.cleanup)],
            ].map(([label, text]) => <div key={label}><dt>{label}</dt><dd>{text}</dd></div>)}</dl>

            <h2>歷史拓撲</h2>
            <History frames={data.frames} roundId={roundId}/>

            <h2>需求</h2>
            {!data.demands.length ? <p className="obs-empty">此回合沒有需求。</p>
                : <Table label="需求" columns={['需求', 'UE', '服務', '狀態', '基地台', 'UPF']} rows={data.demands.map((demand) => ({
                    key: demand.id,
                    cells: [demand.id, demand.ueId, demand.serviceId, demand.state, value(demand.gnb), value(demand.upf)],
                }))}/>}

            <h2>行動紀錄</h2>
            {!data.decisions.length ? <p className="obs-empty">此回合沒有行動紀錄。</p>
                : <Table label="行動紀錄" columns={['時間', '操作', '行動', '階段', '部署', '結果', '回復']}
                    rows={[...data.decisions].sort((a, b) => Date.parse(a.at) - Date.parse(b.at)).map((decision, position) => ({
                        key: position,
                        cells: [
                            time(Date.parse(decision.at) / 1000),
                            <Link href={`/observability/events?${new URLSearchParams({ operation: decision.operation, roundId, range: 'all' })}`}>{decision.operation}</Link>,
                            value(decision.action), decision.phase, value(decision.deployment), value(decision.outcome), value(decision.rollback),
                        ],
                    }))}/>}
        </>}
    </section>;
}

function List({ range }: ObservabilityViewProps['filters']) {
    const [cursors, setCursors] = useState<number[]>([]);
    const before = cursors[cursors.length - 1];
    const params = new URLSearchParams({ range, limit: '30' });
    if (before !== undefined) params.set('before', String(before));
    const { data, error, refresh } = useExperiments<Page>(params.toString(),
        (page) => Array.isArray(page?.items) && (page.next === null || Number.isSafeInteger(page.next)));

    return <section className="obs-exp">
        <Status loaded={!!data} error={error} refresh={refresh}/>
        {data && (!data.items.length ? <p className="obs-empty">此時間範圍沒有實驗紀錄。</p>
            : <Table label="實驗清單" columns={['開始時間', '回合', '階段', '參與者', '需求', '決策', '達標／已評估', '總成本', '設定版本']}
                rows={data.items.map((row) => ({
                    key: row.id,
                    cells: [
                        time(row.startedAt),
                        <Link href={`/experiments?${new URLSearchParams({ roundId: row.roundId, range })}`}>{row.roundId}</Link>,
                        row.stage, value(row.participants), value(row.demands), value(row.decisions), met(row), value(row.totalCost), row.configRevision,
                    ],
                }))}/>)}
        <div className="obs-exp-bar">
            <button type="button" disabled={!cursors.length} onClick={() => setCursors(cursors.slice(0, -1))}>← 較新</button>
            <button type="button" disabled={data?.next == null} onClick={() => setCursors([...cursors, data!.next!])}>較舊 →</button>
            <span>第 {cursors.length + 1} 頁</span>
        </div>
    </section>;
}

export default function Experiments({ filters }: ObservabilityViewProps) {
    const View = filters.roundId ? Round : List;
    return <View key={JSON.stringify(filters)} {...filters}/>;
}
