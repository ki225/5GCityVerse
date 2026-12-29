import { adaptivePoll } from '../services/pollingPolicy';
import { Fragment, useEffect, useRef, useState, type FormEvent, type MouseEvent } from 'react';
import { sessionHeaders } from '../services/browserSession';
import { apiBaseUrl } from '../services/runtimeConfig';
import type { ObservabilityViewProps } from './Workspace';
import './events.css';

type EventRow = {
    id: number;
    at: number;
    roundId: string | null;
    level: string;
    source: string;
    kind: string;
    ueId: string | null;
    resource: string | null;
    site: string | null;
    operation: string | null;
    detail: Record<string, unknown>;
};
type Page = { items: EventRow[]; next: number | null };

const FIELDS = { q: '關鍵字', source: '來源', level: '層級', ueId: 'UE ID', site: '站點', resource: '資源', operation: '操作' } as const;
type Field = keyof typeof FIELDS;
const FIELD_NAMES = Object.keys(FIELDS) as Field[];
const LEVELS: Record<string, string> = { info: '資訊', warning: '警告', error: '錯誤' };
const SOURCES: Record<string, string> = {
    scenario: '情境', ue: 'UE', session: '連線階段', traffic: '流量', nf: '網路功能', ai: 'AI',
    system: '系統', kubernetes: 'Kubernetes', bootstrap: '啟動程序', qos: 'QoS', user: '使用者', api: 'API',
};
const OPTIONS: Partial<Record<Field, Record<string, string>>> = { source: SOURCES, level: LEVELS };
const COLUMNS = ['id', 'at', 'roundId', 'level', 'source', 'kind', 'ueId', 'resource', 'site', 'operation', 'detail'] as const;

const text = (value: unknown) => typeof value === 'string' ? value : JSON.stringify(value);
const time = (at: number) => new Date(at * 1000).toLocaleString('zh-TW', { hour12: false }) + '.' + String(Math.floor(at * 1000) % 1000).padStart(3, '0');
const message = (error: unknown) => error instanceof Error ? error.message : String(error);

async function fetchPage(query: string, signal: AbortSignal): Promise<Page> {
    const request = new AbortController();
    const cancel = () => request.abort();
    signal.addEventListener('abort', cancel);
    if (signal.aborted) cancel();
    const timeout = window.setTimeout(() => request.abort(new Error('要求逾時')), 15000);
    try {
        const response = await fetch(`${apiBaseUrl()}/api/observability/events?${query}`, {
            headers: sessionHeaders(),
            signal: request.signal,
        });
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const page = await response.json() as Page;
        if (!Array.isArray(page?.items) || (page.next !== null && !Number.isSafeInteger(page.next))
            || page.items.some(r => !Number.isSafeInteger(r.id) || !Number.isFinite(r.at) || !r.detail || typeof r.detail !== 'object'))
            throw new Error('回應格式錯誤');
        return page;
    } finally {
        window.clearTimeout(timeout);
        signal.removeEventListener('abort', cancel);
    }
}

function csvCell(value: unknown) {
    let cell = value === null || value === undefined ? '' : text(value);
    if (typeof value === 'string' && /^[\s]*[=+\-@]|^[\t\r\n]/.test(cell)) cell = `'${cell}`;
    return `"${cell.replace(/"/g, '""')}"`;
}

function download(name: string, type: string, content: string) {
    const url = URL.createObjectURL(new Blob([content], { type }));
    const link = document.createElement('a');
    link.href = url;
    link.download = name;
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function openLogs(event: MouseEvent<HTMLAnchorElement>) {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    window.history.pushState(window.history.state, '', event.currentTarget.href);
    window.dispatchEvent(new PopStateEvent('popstate', { state: window.history.state }));
}

export default function Events({ filters: { roundId, range } }: ObservabilityViewProps) {
    const [applied, setApplied] = useState(() => {
        const url = new URLSearchParams(window.location.search);
        return Object.fromEntries(FIELD_NAMES.map((name) => [name, url.get(name) ?? ''])) as Record<Field, string>;
    });
    const [cleared, setCleared] = useState(0);
    const [cursors, setCursors] = useState<number[]>([]);
    const [paused, setPaused] = useState(false);
    const [reload, setReload] = useState(0);
    const [result, setResult] = useState<Page & { query: string }>();
    const [error, setError] = useState('');
    const [open, setOpen] = useState<number | null>(null);
    const [exported, setExported] = useState<number | null>(null);
    const [exportError, setExportError] = useState('');
    const exporter = useRef<AbortController>();

    const at = Number(new URLSearchParams(window.location.search).get('at'));
    const base = new URLSearchParams({ range, limit: '100' });
    if (Number.isFinite(at) && at > 0) base.set('at', String(at));
    if (roundId) base.set('roundId', roundId);
    for (const name of FIELD_NAMES) if (applied[name]) base.set(name, applied[name]);
    const before = cursors[cursors.length - 1];
    const paged = new URLSearchParams(base);
    if (before !== undefined) paged.set('before', String(before));
    const query = paged.toString();
    const page = result?.query === query ? result : undefined;
    const live = !paused && before === undefined;

    useEffect(() => {
        const controller = new AbortController();
        setError('');
        const load = async () => {
            try {
                const next = await fetchPage(query, controller.signal);
                if (controller.signal.aborted) return;
                setResult({ ...next, query });
                setError('');
            } catch (failure) {
                if (controller.signal.aborted) return;
                setError(message(failure));
            }
        };
        const stopPolling = live ? adaptivePoll(load, 3000) : undefined;
        if (!live) void load();
        return () => {
            controller.abort();
            stopPolling?.();
        };
    }, [query, live, reload]);

    useEffect(() => () => exporter.current?.abort(), []);

    function apply(event: FormEvent<HTMLFormElement>) {
        event.preventDefault();
        const form = new FormData(event.currentTarget);
        update(Object.fromEntries(FIELD_NAMES.map((name) => [name, String(form.get(name) ?? '').trim()])) as Record<Field, string>);
    }

    function update(next: Record<Field, string>) {
        const url = new URL(window.location.href);
        for (const name of FIELD_NAMES) {
            if (next[name]) url.searchParams.set(name, next[name]);
            else url.searchParams.delete(name);
        }
        window.history.replaceState(window.history.state, '', url);
        exporter.current?.abort();
        setApplied(next);
        setCursors([]);
        setOpen(null);
        setExportError('');
    }

    async function exportAll(format: 'json' | 'csv') {
        const controller = new AbortController();
        exporter.current = controller;
        setExportError('');
        setExported(0);
        try {
            const params = new URLSearchParams(base);
            const rows: EventRow[] = [];
            let cursor: number | null = null;
            do {
                if (cursor !== null) params.set('before', String(cursor));
                const next: Page = await fetchPage(params.toString(), controller.signal);
                if (next.next !== null && (next.next === cursor || next.items[next.items.length - 1]?.id !== next.next))
                    throw new Error('分頁游標未前進');
                rows.push(...next.items);
                cursor = next.next;
                setExported(rows.length);
            } while (cursor !== null);
            if (controller.signal.aborted) return;
            if (format === 'json') download('events.json', 'application/json', JSON.stringify(rows, null, 2));
            else download('events.csv', 'text/csv;charset=utf-8', '\uFEFF' + [
                COLUMNS.join(','),
                ...rows.map((row) => COLUMNS.map((column) => csvCell(row[column])).join(',')),
            ].join('\r\n'));
        } catch (failure) {
            if (!controller.signal.aborted) setExportError(message(failure));
        } finally {
            setExported(null);
        }
    }

    function logsHref(row: EventRow) {
        const params = new URLSearchParams({ range, at: String(row.at) });
        const round = row.roundId ?? roundId;
        if (round) params.set('roundId', round);
        return `/observability/logs?${params}`;
    }

    return <section className="obs-ev">
        {base.has('at') && <div className="obs-ev-bar">顯示 {time(at)} 前後 60 秒
            <a href={window.location.href.replace(/([?&])at=[^&]*/, '$1')} onClick={openLogs}>清除時間定位</a></div>}
        <form key={cleared} className="obs-filters" onSubmit={apply}>
            {FIELD_NAMES.slice(0,3).map((name) => <label key={name}>{FIELDS[name]}
                {OPTIONS[name]
                    ? <select name={name} defaultValue={applied[name]}>
                        <option value="">全部</option>
                        {Object.entries(OPTIONS[name]!).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
                    </select>
                    : <input name={name} defaultValue={applied[name]} autoComplete="off" spellCheck={false}/>}
            </label>)}
            <details className="obs-ev-extra" open={FIELD_NAMES.slice(3).some(name=>Boolean(applied[name]))}>
                <summary>更多條件</summary>
                <div>{FIELD_NAMES.slice(3).map(name => <label key={name}>{FIELDS[name]}
                    <input name={name} defaultValue={applied[name]} autoComplete="off" spellCheck={false}/>
                </label>)}</div>
            </details>
            <button type="submit">篩選</button>
            {FIELD_NAMES.some((name) => applied[name]) && <button type="button" className="obs-filter-clear"
                onClick={() => { setCleared(cleared + 1); update(Object.fromEntries(FIELD_NAMES.map((name) => [name, ''])) as Record<Field, string>); }}>清除篩選</button>}
        </form>

        <div className="obs-ev-bar">
            <button type="button" aria-pressed={paused} onClick={() => setPaused(!paused)}>{paused ? '繼續更新' : '暫停更新'}</button>
            <button type="button" onClick={() => setReload(reload + 1)}>重新整理</button>
            <span>{before !== undefined ? '歷史頁面（不自動更新）' : paused ? '已暫停' : '每 3 秒更新'}</span>
            <span className="obs-ev-spacer"/>
            {exported !== null && <>
                <span role="status">匯出中，已讀取 {exported} 筆</span>
                <button type="button" onClick={() => exporter.current?.abort()}>取消匯出</button>
            </>}
            <button type="button" disabled={exported !== null} onClick={() => void exportAll('json')}>匯出 JSON</button>
            <button type="button" disabled={exported !== null} onClick={() => void exportAll('csv')}>匯出 CSV</button>
        </div>

        {error && <p className="obs-ev-error" role="alert">事件載入失敗：{error}{page && '（顯示的是先前資料）'}</p>}
        {exportError && <p className="obs-ev-error" role="alert">匯出失敗：{exportError}</p>}

        {!page ? !error && <p className="obs-empty">載入中…</p>
            : !page.items.length ? <p className="obs-empty">沒有符合條件的事件，可調整篩選或時間範圍。</p>
            : <div className="obs-ev-scroll">
                <table>
                    <thead><tr>{['時間', '層級', '來源', '類型', '對象', '摘要'].map((label) => <th key={label} scope="col">{label}</th>)}</tr></thead>
                    <tbody>{page.items.map((row) => {
                        const change = 'before' in row.detail || 'after' in row.detail
                            ? `${row.detail.before ?? '—'} → ${row.detail.after ?? '—'}`
                            : row.detail.summary ?? row.detail.outcome ?? row.detail.code ?? row.detail.action ?? row.detail.demandId;
                        const expanded = open === row.id;
                        return <Fragment key={row.id}>
                            <tr>
                                <td><button type="button" className="obs-ev-toggle" aria-expanded={expanded} onClick={() => setOpen(expanded ? null : row.id)}>{expanded ? '▾' : '▸'} {time(row.at)}</button></td>
                                <td><span className="obs-ev-level" data-level={row.level}>{LEVELS[row.level] ?? row.level}</span></td>
                                <td>{SOURCES[row.source] ?? row.source}</td>
                                <td>{row.kind}</td>
                                <td>{[row.ueId, row.site, row.resource, row.operation].filter(Boolean).join(' · ') || '—'}</td>
                                <td className="obs-ev-summary">{change === undefined ? '—' : text(change)}</td>
                            </tr>
                            {expanded && <tr className="obs-ev-detail"><td colSpan={6}>
                                <p>事件 #{row.id} · 回合 {row.roundId ?? '—'} · <a href={logsHref(row)} onClick={openLogs}>查看前後 60 秒日誌</a>
                                    {row.roundId && <> · <a href={'/experiments?' + new URLSearchParams({roundId:row.roundId})} onClick={openLogs}>實驗詳情</a></>}
                                </p>
                                {change !== undefined && <><h2>變更／摘要</h2><pre>{typeof change === 'string' ? change : JSON.stringify(change, null, 2)}</pre></>}
                                <h2>詳細資料</h2>
                                <pre>{JSON.stringify(row.detail, null, 2)}</pre>
                            </td></tr>}
                        </Fragment>;
                    })}</tbody>
                </table>
            </div>}

        <div className="obs-ev-bar">
            <button type="button" disabled={!cursors.length} onClick={() => setCursors(cursors.slice(0, -1))}>← 較新</button>
            <button type="button" disabled={page?.next == null} onClick={() => setCursors([...cursors, page!.next!])}>較舊 →</button>
            <span>第 {cursors.length + 1} 頁</span>
        </div>
    </section>;
}
