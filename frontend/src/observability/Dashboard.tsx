import { adaptivePoll } from '../services/pollingPolicy';
import { useEffect, useState, type MouseEvent, type ReactNode } from 'react';
import { api } from '../services/apiPaths';
import { sessionHeaders } from '../services/browserSession';
import { WorkspaceError, workspaceRequest } from '../services/intent/cityDemandWorkspace';
import type { ObservabilityViewProps } from './Workspace';
import { word } from './words';
import './dashboard.css';

type Value = number | null;
type Point = { at: number; ul: Value; dl: Value; rtt: Value; p95: Value; loss: Value; jitter: Value };
type Site = { id: string; tier: string; usedNfPods: number; maxNfPods: number; cost: Value; cpuM: Value; memoryMiB: Value; restarts: Value };
type EventRow = { id: number; at: number; source: string; kind: string; level: string; resource: string | null; ueId: string | null };
type Data = {
    roundId: string | null;
    historical: boolean;
    observedAt: number;
    stage: string;
    registered: Value;
    participants: number;
    sessions: number;
    met: number;
    evaluated: number;
    totalCost: Value;
    sites: Site[];
    demands: { id: string; ueId: string }[];
    series: Point[];
    events: EventRow[];
};
type Metric = Exclude<keyof Point, 'at'>;
type Chart = { title: string; unit: string; lines: [Metric, string][] };
type Href = (view: 'events' | 'logs', at: number) => string;

const THROUGHPUT: Chart = { title: '每項需求平均接收吞吐量', unit: 'Mbps', lines: [['ul', '上行'], ['dl', '下行']] };
const LATENCY: Chart = { title: '延遲', unit: 'ms', lines: [['rtt', '平均 RTT'], ['p95', '平均視窗 P95']] };
const LOSS: Chart = { title: '平均封包遺失率', unit: '%', lines: [['loss', '遺失率']] };
const JITTER: Chart = { title: '抖動', unit: 'ms', lines: [['jitter', '抖動']] };

const LEVELS: Record<string, string> = { info: '資訊', warning: '警告', error: '錯誤' };
const SOURCES: Record<string, string> = {
    scenario: '情境', ue: 'UE', session: '連線階段', traffic: '流量', nf: '網路功能', ai: 'AI',
    system: '系統', kubernetes: 'Kubernetes', bootstrap: '啟動程序', qos: 'QoS', user: '使用者', api: 'API',
};

const number = (value: Value, unit = '') => value === null ? '—' : `${value.toLocaleString('zh-TW', { maximumFractionDigits: 2 })}${unit}`;
const time = (at: number) => new Date(at * 1000).toLocaleString('zh-TW', { hour12: false });
const shortTime = (at: number) => new Date(at * 1000).toLocaleString('zh-TW', { month: 'numeric', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });

function message(error: unknown) {
    if (error instanceof WorkspaceError) return `指標服務無法使用（HTTP ${error.status}）`;
    return error instanceof Error && error.name !== 'AbortError' ? error.message : '要求逾時';
}

async function fetchData(query: string, signal: AbortSignal): Promise<Data> {
    const data = await workspaceRequest(`/api/observability/metrics?${query}`, { headers: sessionHeaders(), signal }) as Data;
    if (![data?.sites, data?.demands, data?.series, data?.events].every(Array.isArray) || !Number.isFinite(data.observedAt)
        || data.series.some((point) => !Number.isFinite(point.at)) || data.events.some((row) => !Number.isFinite(row.at)))
        throw new Error('回應格式錯誤');
    return data;
}

function useDashboard({ roundId, range }: ObservabilityViewProps['filters'], demandId: string) {
    const params = new URLSearchParams({ range });
    if (roundId) params.set('roundId', roundId);
    if (demandId) params.set('demandId', demandId);
    const query = params.toString();
    const [result, setResult] = useState<{ query: string; data: Data }>();
    const [failure, setFailure] = useState<{ query: string; text: string }>();

    useEffect(() => {
        const controller = new AbortController();
        const load = async () => {
            try {
                const data = await fetchData(query, controller.signal);
                if (controller.signal.aborted) return;
                setResult({ query, data });
                setFailure(undefined);
            } catch (error) {
                if (controller.signal.aborted) return;
                setFailure({ query, text: message(error) });
            }
        };
        const stopPolling = adaptivePoll(load, 5000);
        return () => {
            controller.abort();
            stopPolling?.();
        };
    }, [query]);

    const data = result?.query === query ? result.data : undefined;
    const error = failure?.query === query ? failure.text : '';
    const href: Href = (view, at) => {
        const target = new URLSearchParams({ range, at: String(at) });
        const round = data?.roundId ?? roundId;
        if (round) target.set('roundId', round);
        return `/observability/${view}?${target}`;
    };
    return { data, error, href, demands: result?.data.demands ?? [] };
}

function follow(event: MouseEvent<Element>) {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    window.history.pushState(window.history.state, '', event.currentTarget.getAttribute('href'));
    window.dispatchEvent(new PopStateEvent('popstate', { state: window.history.state }));
}

function Status({ data, error }: { data?: Data; error: string }) {
    return <>
        {error && <p className="obs-dash-error" role="alert">指標載入失敗：{error}{data && '（顯示的是先前資料）'}，每 5 秒重試</p>}
        {data ? <p className="obs-dash-status">
            <span className="obs-dash-badge">{data.historical ? '歷史回合' : '目前回合'}</span>
            <span>資料時間 {time(data.observedAt)}</span>
            <span>每 5 秒更新</span>
            <span className="obs-dash-round">回合 {data.roundId ?? '—'}</span>
        </p> : !error && <p className="obs-empty" role="status">載入中…</p>}
    </>;
}

function Card({ title, children }: { title: string; children: ReactNode }) {
    return <section className="obs-dash-card"><h2>{title}</h2>{children}</section>;
}

function LineChart({ chart: { title, unit, lines }, data, href }: { chart: Chart; data: Data; href?: Href }) {
    const { series } = data;
    const values = series.flatMap((point) => lines.map(([key]) => point[key])).filter((value): value is number => value !== null);
    if (!values.length) return <Card title={`${title}（${unit}）`}><p className="obs-dash-none">此時間範圍沒有量測資料。</p></Card>;
    const start = series[0].at;
    const end = series[series.length - 1].at;
    const top = Math.max(...values) || 1;
    const x = (at: number) => end === start ? 300 : (at - start) / (end - start) * 600;
    const y = (value: number) => 155 - value / top * 150;
    const path = (key: Metric) => series.reduce((d, point, index) => {
        const value = point[key];
        if (value === null) return d;
        const joined = index > 0 && series[index - 1][key] !== null;
        return `${d}${joined ? 'L' : 'M'}${x(point.at)} ${y(value)}h0`;
    }, '');
    const latest = lines.map(([key, label]) => `${label} ${number(series[series.length - 1][key], ` ${unit}`)}`).join('、');
    return <Card title={`${title}（${unit}）`}>
        <ul className="obs-dash-legend">{lines.map(([key, label], index) =>
            <li key={key} data-line={index}>{label} <strong>{number(series[series.length - 1][key])}</strong></li>)}</ul>
        <div className="obs-dash-plot">
            <div className="obs-dash-y" aria-hidden="true"><span>{number(top)}</span><span>{number(top / 2)}</span><span>0</span></div>
            <svg viewBox="0 0 600 160" preserveAspectRatio="none" role="group" aria-label={`${title}，最新值：${latest}`}>
                {[5, 80, 155].map((line) => <line key={line} className="obs-dash-grid" x1="0" x2="600" y1={line} y2={line}/>)}
                {href && data.events.filter((row) => row.at >= start && row.at <= end).map((row) =>
                    <a key={row.id} href={href('events', row.at)} onClick={follow} tabIndex={-1} aria-hidden="true">
                        <title>{`${time(row.at)} ${row.kind}`}</title>
                        <line className="obs-dash-hit" x1={x(row.at)} x2={x(row.at)} y1="0" y2="160"/>
                        <line className="obs-dash-marker" data-level={row.level} x1={x(row.at)} x2={x(row.at)} y1="0" y2="160"/>
                    </a>)}
                {lines.map(([key], index) => <path key={key} className="obs-dash-line" data-line={index} d={path(key)}/>)}
            </svg>
        </div>
        <div className="obs-dash-x">
            <span>{shortTime(start)}</span>
            {end !== start && <><span>{shortTime((start + end) / 2)}</span><span>{shortTime(end)}</span></>}
        </div>
    </Card>;
}

function Table({ label, columns, children, className = '' }: { label: string; columns: string[]; children: ReactNode; className?: string }) {
    return <div className={`obs-dash-scroll ${className}`} role="region" aria-label={label} tabIndex={0}>
        <table>
            <thead><tr>{columns.map((column) => <th key={column} scope="col">{column}</th>)}</tr></thead>
            <tbody>{children}</tbody>
        </table>
    </div>;
}

function Sites({ title, sites }: { title: string; sites: Site[] }) {
    return <Card title={title}>
        {!sites.length ? <p className="obs-dash-none">沒有站點資料。</p>
            : <Table className="obs-dash-sites" label={title} columns={['站點', '層級', 'NF Pod 使用量', 'CPU', '記憶體', '重啟次數', '成本']}>
                {sites.map((site) => <tr key={site.id}>
                    <th scope="row">{site.id}</th>
                    <td>{{central:'中央',distributed:'分散式',edge:'邊緣'}[site.tier] ?? site.tier}</td>
                    <td><meter min={0} max={site.maxNfPods || 1} value={site.usedNfPods} aria-hidden="true"/> {site.usedNfPods} / {site.maxNfPods}</td>
                    <td>{number(site.cpuM, ' m')}</td>
                    <td>{number(site.memoryMiB, ' MiB')}</td>
                    <td>{number(site.restarts)}</td>
                    <td>{number(site.cost)}</td>
                </tr>)}
            </Table>}
    </Card>;
}

function Recent({ title, events, href }: { title: string; events: EventRow[]; href: Href }) {
    return <Card title={title}>
        {!events.length ? <p className="obs-dash-none">此時間範圍沒有事件。</p>
            : <Table label={title} columns={['時間', '層級', '來源', '類型', '對象', '查看']}>
                {events.map((row) => <tr key={row.id}>
                    <td><time dateTime={new Date(row.at * 1000).toISOString()}>{time(row.at)}</time></td>
                    <td><span className="obs-dash-level" data-level={row.level}>{LEVELS[row.level] ?? row.level}</span></td>
                    <td>{SOURCES[row.source] ?? row.source}</td>
                    <td>{row.kind}</td>
                    <td>{[row.ueId, row.resource].filter(Boolean).join(' · ') || '—'}</td>
                    <td className="obs-dash-links">
                        <a href={href('events', row.at)} onClick={follow} aria-label={`查看 ${time(row.at)} 的事件`}>事件</a>
                        <a href={href('logs', row.at)} onClick={follow} aria-label={`查看 ${time(row.at)} 的日誌`}>日誌</a>
                    </td>
                </tr>)}
            </Table>}
    </Card>;
}

export function Overview({ filters }: ObservabilityViewProps) {
    const { data, error, href } = useDashboard(filters, '');
    return <div className="obs-dash">
        <Status data={data} error={error}/>
        {data && <>
            <dl className="obs-dash-kpis">
                {([
                    ['階段', data.stage ? word(data.stage) : '—'],
                    ['達標 / 已評估', `${number(data.met)} / ${number(data.evaluated)}`],
                    ['已註冊', number(data.registered)],
                    ['參與數', number(data.participants)],
                    ['PDU 工作階段', number(data.sessions)],
                    ['總成本（非金額）', number(data.totalCost)],
                ] as const).map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}
            </dl>
            <div className="obs-dash-charts">
                <LineChart chart={THROUGHPUT} data={data} href={href}/>
                <LineChart chart={LATENCY} data={data} href={href}/>
            </div>
            <Sites title="NF 站點使用量" sites={data.sites}/>
            <Recent title="近期事件" events={data.events.slice(0, 8)} href={href}/>
        </>}
    </div>;
}

type GatewaySnapshot = {
    callsReceived: number; callsFinished: number; attemptsStarted: number; attemptsFinished: number;
    ledgerWritten: number; ledgerDropped: number; ledgerPending: number;
    exportEnabled: boolean; spansExported: number; spansFailed: number; spansDropped: number; spansPending: number;
};

function GatewayMetrics() {
    const [snapshot, setSnapshot] = useState<GatewaySnapshot | null>();
    const [refresh, setRefresh] = useState(0);
    useEffect(() => {
        const controller = new AbortController();
        workspaceRequest(api.metrics, { signal: controller.signal, headers: sessionHeaders() })
            .then(payload => {
                const data = (payload as { agentGateway?: GatewaySnapshot })?.agentGateway;
                if (!data || typeof data.exportEnabled !== 'boolean' ||
                    ![data.callsReceived, data.callsFinished, data.attemptsStarted, data.attemptsFinished,
                      data.ledgerWritten, data.ledgerPending, data.ledgerDropped, data.spansExported, data.spansPending,
                      data.spansFailed, data.spansDropped].every(value => Number.isSafeInteger(value) && value >= 0))
                    throw new Error('Invalid gateway metrics');
                if (!controller.signal.aborted) setSnapshot(data);
            }).catch(() => { if (!controller.signal.aborted) setSnapshot(null); });
        return () => controller.abort();
    }, [refresh]);
    return <Card title="Agent Gateway · OpenTelemetry">
        <div className="obs-filters">後端啟動後累計（全部回合）
            <button type="button" disabled={snapshot === undefined}
                onClick={() => { setSnapshot(undefined); setRefresh(n => n + 1); }}>更新指標</button>
        </div>
        {snapshot ? <dl className="obs-dash-kpis">
            <div><dt>調用完成 / 收到</dt><dd>{snapshot.callsFinished} / {snapshot.callsReceived}</dd></div>
            <div><dt>下游完成 / 發送</dt><dd>{snapshot.attemptsFinished} / {snapshot.attemptsStarted}</dd></div>
            <div><dt>已寫入 / 待寫 / 丟棄</dt><dd>{snapshot.ledgerWritten} / {snapshot.ledgerPending} / {snapshot.ledgerDropped}</dd></div>
            <div><dt>Span 匯出 / 待送</dt><dd>{snapshot.exportEnabled ? `${snapshot.spansExported} / ${snapshot.spansPending}` : '未啟用'}</dd></div>
            <div><dt>Span 失敗 / 丟棄</dt><dd>{snapshot.spansFailed} / {snapshot.spansDropped}</dd></div>
        </dl> : <p role="status">{snapshot === null ? '暫無 Gateway 指標' : '讀取中…'}</p>}
    </Card>;
}

export function Metrics({ filters }: ObservabilityViewProps) {
    const [demandId, setDemandId] = useState(() => new URLSearchParams(window.location.search).get('demandId') ?? '');
    const { data, error, href, demands } = useDashboard(filters, demandId);

    function select(next: string) {
        const url = new URL(window.location.href);
        if (next) url.searchParams.set('demandId', next);
        else url.searchParams.delete('demandId');
        window.history.replaceState(window.history.state, '', url);
        setDemandId(next);
    }

    return <div className="obs-dash">
        <GatewayMetrics/>
        <div className="obs-filters">
            <label>需求<select value={demandId} onChange={(event) => select(event.target.value)}>
                <option value="">全部需求</option>
                {demandId && !demands.some((demand) => demand.id === demandId) && <option value={demandId}>{demandId}</option>}
                {demands.map((demand) => <option key={demand.id} value={demand.id} title={demand.id}>{demand.ueId} · {demand.id.slice(0,8)}</option>)}
            </select></label>
        </div>
        <Status data={data} error={error}/>
        {data && <>
            <div className="obs-dash-charts">
                {[THROUGHPUT, LATENCY, LOSS, JITTER].map((chart) => <LineChart key={chart.title} chart={chart} data={data} href={href}/>)}
            </div>
            <Sites title="站點資源" sites={data.sites}/>
            <Recent title="事件標記" events={data.events} href={href}/>
        </>}
    </div>;
}
