import { useEffect, useState, type MouseEvent, type ReactNode } from 'react';
import { sessionHeaders } from '../services/browserSession';
import { WorkspaceError, workspaceRequest } from '../services/intent/cityDemandWorkspace';
import { parseManagementReport } from '../services/intent/managementReport';
import { Adjustments, Decisions, NfRestore, noDecisionText, QosPolicyReport, stopText } from '../components/LearningLab/ExperimentManagement';
import { actionLabels, serviceName, trafficName } from '../i18n/terms';
import { SERVICE_PROFILES } from '../domain/scenarios';
import type { ObservabilityViewProps } from './Workspace';
import { word } from './words';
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
type Detail = {
    round: Row;
    managementReport?: unknown;
    digest: string;
    scenarioRevision: string;
    cleanup: string | null;
    demands: { id: string; ueId: string; serviceId: string; profileId?: string | null; state: string; gnb: string | null; upf: string | null }[];
    decisions: { operation: string; at: string; action: string | null; phase: string; deployment: string | null; outcome: string | null; rollback: string | null }[];
};

const time = (at: number) => new Date(at * 1000).toLocaleString('zh-TW', { hour12: false });
const value = (item: string | number | null) => item === null ? '—' : item.toLocaleString('zh-TW');
const met = (row: Row) => row.met === null || row.evaluated === null ? '—' : `${row.met} / ${row.evaluated}`;
const shortId = (id: string) => id.length > 12 ? `…${id.slice(-8)}` : id;
// 服務名稱優先取真實 profile 目錄；UE 只顯示末三碼，完整 ID 收在技術資訊。
const ueName = (id: string) => {
    const digits = /\d+$/.exec(id)?.[0];
    return `UE ${digits ? digits.slice(-3).padStart(3, '0') : shortId(id)}`;
};
const demandLabel = (demand: Detail['demands'][number], index: number) =>
    `${demand.profileId ? trafficName('', '', index, demand.profileId)
        : SERVICE_PROFILES.find((profile) => profile.id === demand.serviceId)?.name ?? serviceName(demand.serviceId, index)} · ${ueName(demand.ueId)} / #${String(index + 1).padStart(2, '0')}`;
const roundName = (demands: Detail['demands']) => !demands.length ? '沒有需求'
    : demandLabel(demands[0], 0) + (demands.length > 1 ? ` 等 ${demands.length} 項需求` : '');
const allNames = (demands: Detail['demands']) => demands.map(demandLabel).join('、');
const detailValid = (detail: Detail) => !!detail?.round && [detail.demands, detail.decisions].every(Array.isArray);

function CopyId({ id, label }: { id: string; label: string }) {
    const [note, setNote] = useState('');
    const copy = () => Promise.resolve().then(() => navigator.clipboard.writeText(id))
        .then(() => setNote('已複製'), () => setNote('無法複製，請手動選取'));
    return <span className="obs-exp-id"><code>{id}</code><button type="button" onClick={copy} aria-label={`複製${label}`}>複製</button><span role="status">{note}</span></span>;
}

function RoundName({ row, range }: { row: Row; range: string }) {
    const name = `${value(row.participants)} 個 UE · ${value(row.demands)} 項需求，${time(row.startedAt)}`;
    return <a className="obs-exp-name" href={`/experiments?${new URLSearchParams({ roundId: row.roundId, range })}`} onClick={follow}
        title={`${name}（回合 ${row.roundId}）`}>
        <span className="obs-exp-clip">{name}</span>
        <small>{shortId(row.roundId)}</small>
    </a>;
}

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

function Table({ label, columns, rows, className = '' }: { label: string; columns: string[]; rows: { key: string | number; cells: ReactNode[] }[]; className?: string }) {
    return <div className={`obs-exp-scroll ${className}`} role="region" aria-label={label} tabIndex={0}>
        <table>
            <thead><tr>{columns.map((column) => <th key={column} scope="col">{column}</th>)}</tr></thead>
            <tbody>{rows.map((row) => <tr key={row.key}>{row.cells.map((cell, index) => <td key={columns[index]} data-label={columns[index]}>{cell}</td>)}</tr>)}</tbody>
        </table>
    </div>;
}

function Round({ roundId, range }: ObservabilityViewProps['filters']) {
    const { data, error, refresh } = useExperiments<Detail>(new URLSearchParams({ roundId }).toString(), detailValid);
    const scope = new URLSearchParams({ roundId, range: 'all' });
    const report = parseManagementReport(data?.managementReport);
    const demandName = (id: string) => {
        const index = data?.demands.findIndex((demand) => demand.id === id) ?? -1;
        return data && index >= 0 ? demandLabel(data.demands[index], index) : id;
    };

    return <section className="obs-exp">
        <nav className="obs-exp-bar" aria-label="回合相關頁面">
            <Link href={`/experiments?${new URLSearchParams({ range })}`}>← 回到實驗清單</Link>
            <Link href={`/observability/events?${scope}`}>事件</Link>
            <Link href={`/observability/metrics?${scope}`}>指標</Link>
            <Link href={`/observability/logs?${scope}`}>日誌</Link>
        </nav>
        <Status loaded={!!data} error={error} refresh={refresh}/>
        {data && <>
            <h2 className="obs-exp-name" tabIndex={0} title={allNames(data.demands)}>
                <span className="obs-exp-clip">{roundName(data.demands)}</span>
            </h2>
            <dl className="obs-exp-summary">{[
                ['階段', word(data.round.stage)],
                ['達標／已評估', met(data.round)],
                ['清理狀態', word(data.cleanup)],
                ['開始時間', time(data.round.startedAt)],
                ['最後觀測', time(data.round.observedAt)],
                ['參與者', value(data.round.participants)],
                ['需求', value(data.round.demands)],
                ['代理決策（不含 PCF 政策）', value(data.round.decisions)],
                ['總成本（正規化指標，非金額）', value(data.round.totalCost)],
            ].map(([label, text]) => <div key={label}><dt>{label}</dt><dd>{text}</dd></div>)}</dl>
            {data.cleanup === 'blocked' && <p className="obs-exp-error" role="alert">待處理異常：資源清理受阻，尚未驗證釋放。</p>}

            <details>
                <summary>技術資訊（完整識別碼與版本）</summary>
                <dl className="obs-exp-summary">{[
                    ['回合 ID', data.round.roundId],
                    ['設定版本', data.round.configRevision],
                    ['情境版本', data.scenarioRevision],
                    ['摘要雜湊', data.digest],
                    ...data.demands.flatMap((demand, index) => [
                        [`需求 ${index + 1} ID`, demand.id],
                        [`需求 ${index + 1} UE`, demand.ueId],
                        [`需求 ${index + 1} 服務代碼`, demand.serviceId],
                    ]),
                    ...data.decisions.map((decision, index) => [`操作 ${index + 1} ID`, decision.operation]),
                ].map(([label, id]) => <div key={label}><dt>{label}</dt><dd>{id ? <CopyId id={id} label={String(label)}/> : '—'}</dd></div>)}</dl>
            </details>

            <h2>需求</h2>
            {!data.demands.length ? <p className="obs-empty">此回合沒有需求。</p>
                : <Table label="需求" columns={['需求名稱／編號','回合內狀態', '基地台', 'UPF']} rows={data.demands.map((demand, index) => ({
                    key: demand.id,
                    cells: [
                        <span className="obs-exp-name" tabIndex={0} title={`${demandLabel(demand, index)}（需求 ${demand.id}）`}>
                            <span className="obs-exp-clip">{demandLabel(demand, index)}</span>
                        </span>,
                        word(demand.state), value(demand.gnb), value(demand.upf),
                    ],
                }))}/>}

            {data.managementReport != null && <section>
                <h2>實驗管理紀錄</h2>
                {report?.roundId === roundId ? <>
                    <div className="obs-decision">
                        <Decisions report={report} duration={`回合觀測 ${Math.max(0, Math.round(data.round.observedAt - data.round.startedAt))} 秒`} rows={report.decisions} ids={data.demands.map((demand) => demand.id)} empty={noDecisionText(report)} name={demandName}/>
                        <div className="space-y-3">
                            {/* 本機顯示策略（非 3GPP）：僅已結束回合呈現停止原因與最終評估；兩者分開列，不推論因果或整輪成功。 */}
                            {(data.round.stage === 'completed' || data.round.stage === 'failed') && <>
                                {report.stopReason && <p>{stopText(report)}</p>}
                                <p>{!report.final ? '沒有最終評估，無法判定結果。'
                                    : `最終評估：${report.final.status === 'met' ? '達標' : report.final.status === 'violated' ? '未達標' : '無法判定'}`}</p>
                                {report.decisions.length > 0 && <p>決策理由與前後比較各自依其量測窗口，可能與最終評估不同。</p>}
                            </>}
                            <Adjustments report={report} name={demandName}/>
                            <NfRestore report={report}/>
                            {report.qosPolicy && <details><summary>PCF 技術紀錄與量測細節</summary><QosPolicyReport report={report} name={demandName}/></details>}
                            {report.qosPolicyInvalid && <QosPolicyReport report={report}/>}
                        </div>
                    </div>
                </> : <p role="alert">無法核對此回合的管理紀錄。</p>}
            </section>}
            <h2>行動紀錄</h2>
            {!data.decisions.length ? <p className="obs-empty">{report?.roundId === roundId && report.qosPolicy
                ? '此回合沒有代理行動紀錄；PCF 政策的套用與撤銷請見上方實驗管理紀錄。' : '此回合沒有行動紀錄。'}</p>
                : <Table label="行動紀錄" columns={['時間', '操作', '行動', '階段', '部署', '結果', '回復']}
                    rows={[...data.decisions].sort((a, b) => Date.parse(a.at) - Date.parse(b.at)).map((decision, position) => ({
                        key: position,
                        cells: [
                            time(Date.parse(decision.at) / 1000),
                            <a href={`/observability/events?${new URLSearchParams({ operation: decision.operation, roundId, range: 'all' })}`}
                                onClick={follow} title={decision.operation}>查看事件 #{String(position + 1).padStart(2, '0')}</a>,
                            decision.action === null ? '—' : actionLabels[decision.action] ?? `其他（${decision.action}）`,
                            word(decision.phase), value(decision.deployment), word(decision.outcome), word(decision.rollback),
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
        {data && (!data.items.length ? <p className="obs-empty">此時間範圍沒有實驗紀錄，可放寬時間範圍。</p>
            : <Table className="obs-exp-list" label="實驗清單" columns={['實驗', '階段', '達標／已評估', '代理決策', '總成本（非金額）']}
                rows={data.items.map((row) => ({
                    key: row.id,
                    cells: [
                        <RoundName row={row} range={range}/>,
                        word(row.stage), met(row), value(row.decisions), value(row.totalCost),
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
