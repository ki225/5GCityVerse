import { adaptivePoll } from '../services/pollingPolicy';
import { useEffect, useRef, useState } from 'react';
import { sessionHeaders } from '../services/browserSession';
import { WorkspaceError, workspaceRequest } from '../services/intent/cityDemandWorkspace';
import type { ObservabilityViewProps } from './Workspace';
import './logs.css';

type LogRow = {
    id: number;
    at: number;
    source: string;
    level: string;
    text: string;
    roundId: string | null;
    previous: boolean;
};
type Page = { items: LogRow[]; next: number | null; sources: string[]; collector: string };

const LEVELS: Record<string, string> = { info: '資訊', warning: '警告', error: '錯誤', debug: '除錯' };

const time = (at: number) => new Date(at * 1000).toLocaleString('zh-TW', { hour12: false });

function message(error: unknown) {
    if (error instanceof WorkspaceError) return `日誌服務無法使用（HTTP ${error.status}）`;
    return error instanceof Error && error.name !== 'AbortError' ? error.message : '要求逾時';
}

async function fetchPage(query: string, signal: AbortSignal): Promise<Page> {
    const page = await workspaceRequest(`/api/observability/logs?${query}`, { headers: sessionHeaders(), signal }) as Page;
    if (!Array.isArray(page?.items) || !Array.isArray(page.sources) || typeof page.collector !== 'string'
        || (page.next !== null && !Number.isSafeInteger(page.next))
        || page.items.some((r) => !Number.isSafeInteger(r.id) || !Number.isFinite(r.at) || typeof r.text !== 'string'))
        throw new Error('回應格式錯誤');
    return page;
}

function highlight(line: string, keyword: string) {
    if (!keyword) return line;
    const pattern = new RegExp(`(${keyword.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')})`, 'gi');
    return line.split(pattern).map((part, index) => index % 2 ? <mark key={index}>{part}</mark> : part);
}

export default function Logs({ filters: { roundId, range } }: ObservabilityViewProps) {
    const url = new URLSearchParams(window.location.search);
    const sources = url.getAll('source').filter(Boolean);
    const level = url.get('level') ?? '';
    const keyword = url.get('q') ?? '';
    const rawAt = url.get('at') ?? '';
    const at = Number(rawAt) > 0 && Number.isFinite(Number(rawAt)) ? rawAt : '';

    const base = new URLSearchParams({ range, limit: '200' });
    if (roundId) base.set('roundId', roundId);
    if (at) base.set('at', at);
    for (const source of sources) base.append('source', source);
    if (level) base.set('level', level);
    if (keyword) base.set('q', keyword);
    const filterKey = base.toString();

    const [history, setHistory] = useState<{ key: string; cursors: number[] }>({ key: filterKey, cursors: [] });
    const [paused, setPaused] = useState(false);
    const [follow, setFollow] = useState(true);
    const [reload, setReload] = useState(0);
    const [result, setResult] = useState<Page & { query: string }>();
    const [error, setError] = useState('');
    const [exported, setExported] = useState<number | null>(null);
    const [exportError, setExportError] = useState('');
    const exporter = useRef<AbortController>();
    const screen = useRef<HTMLDivElement>(null);

    const cursors = history.key === filterKey ? history.cursors : [];
    const before = cursors[cursors.length - 1];
    const paged = new URLSearchParams(base);
    if (before !== undefined) paged.set('before', String(before));
    const query = paged.toString();
    const page = result?.query === query ? result : undefined;
    const live = before === undefined;

    useEffect(() => {
        if (paused) return;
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
        const stopPolling = live ? adaptivePoll(load, 2000) : undefined;
        if (!live) void load();
        return () => {
            controller.abort();
            stopPolling?.();
        };
    }, [query, live, paused, reload]);

    useEffect(() => {
        if (follow && screen.current) screen.current.scrollTop = screen.current.scrollHeight;
    }, [follow, page]);

    useEffect(() => () => exporter.current?.abort(), []);

    function change(name: 'source' | 'level' | 'q' | 'at' | 'clear', values: string[]) {
        const next = new URL(window.location.href);
        for (const key of name === 'clear' ? ['source','level','q'] : [name]) next.searchParams.delete(key);
        for (const value of values) if (value) next.searchParams.append(name, value);
        window.history.replaceState(window.history.state, '', next);
        exporter.current?.abort();
        setHistory({ key: '', cursors: [] });
        setPaused(false);
        setFollow(true);
        setError('');
        setExportError('');
        setReload((count) => count + 1);
    }

    function turn(next: number[]) {
        setHistory({ key: filterKey, cursors: next });
        setPaused(false);
        setFollow(true);
    }

    async function exportAll() {
        const controller = new AbortController();
        exporter.current = controller;
        setExportError('');
        setExported(0);
        try {
            const params = new URLSearchParams(base);
            const rows: LogRow[] = [];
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
            const content = rows.reverse().map((row) =>
                `${new Date(row.at * 1000).toISOString()} ${row.level.toUpperCase()} [${row.source}]${row.roundId ? ` [${row.roundId}]` : ''}${row.previous ? ' [previous]' : ''} ${row.text}`);
            const href = URL.createObjectURL(new Blob([content.join('\n')], { type: 'text/plain;charset=utf-8' }));
            const link = document.createElement('a');
            link.href = href;
            link.download = 'logs.txt';
            link.click();
            window.setTimeout(() => URL.revokeObjectURL(href), 1000);
        } catch (failure) {
            if (!controller.signal.aborted) setExportError(message(failure));
        } finally {
            setExported(null);
        }
    }

    const choices = [...new Set([...(result?.sources ?? []), ...sources])];

    return <section className="obs-log">
        <details className="obs-log-choices">
          <summary>日誌來源 · {sources.length ? `已選 ${sources.length} 項` : '全部'}</summary>
          <div className="obs-log-bar" role="group" aria-label="日誌來源">
            <button type="button" aria-pressed={!sources.length} onClick={() => change('source', [])}>全部來源</button>
            {choices.map((source) => <button type="button" key={source} aria-pressed={sources.includes(source)}
                onClick={() => change('source', sources.includes(source) ? sources.filter((item) => item !== source) : [...sources, source])}>{source}</button>)}
          </div>
        </details>

        <form className="obs-filters" onSubmit={(event) => {
            event.preventDefault();
            change('q', [String(new FormData(event.currentTarget).get('q') ?? '').trim()]);
        }}>
            <label>關鍵字<input key={keyword} name="q" defaultValue={keyword} autoComplete="off" spellCheck={false}/></label>
            <label>層級<select value={level} onChange={(event) => change('level', [event.target.value])}>
                <option value="">全部</option>
                {Object.entries(LEVELS).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
            </select></label>
            <button type="submit">搜尋</button>
            {(sources.length > 0 || level || keyword) && <button type="button" className="obs-filter-clear"
                onClick={() => change('clear', [])}>清除篩選</button>}
        </form>

        {at && <div className="obs-log-bar">
            <span>顯示 {time(Number(at))} 前後 60 秒</span>
            <button type="button" onClick={() => change('at', [])}>清除時間定位</button>
        </div>}

        <div className="obs-log-bar">
            <button type="button" disabled={!live} aria-pressed={paused} onClick={() => setPaused(!paused)}>{paused ? '繼續更新' : '暫停更新'}</button>
            <button type="button" aria-pressed={follow} onClick={() => setFollow(!follow)}>跟隨最新</button>
            <span>{!live ? '歷史頁面（不自動更新）' : paused ? '已暫停' : error ? '更新中斷，重試中' : '每 2 秒更新'}</span>
            {result && <span>收集器 {result.collector}</span>}
            <span>最多保留 7 天或 10 萬行{roundId && ' · 依回合起訖時間篩選'}</span>
            <span className="obs-log-spacer"/>
            {exported !== null && <>
                <span role="status">下載準備中，已讀取 {exported} 行</span>
                <button type="button" onClick={() => exporter.current?.abort()}>取消下載</button>
            </>}
            <button type="button" disabled={exported !== null} onClick={() => void exportAll()}>下載日誌</button>
        </div>

        {error && <div className="obs-log-error" role="alert">
            <span>日誌載入失敗：{error}{page && '（顯示的是先前資料）'}</span>
            {!live && <button type="button" onClick={() => setReload(reload + 1)}>重試</button>}
        </div>}
        {exportError && <div className="obs-log-error" role="alert">下載失敗：{exportError}</div>}

        <div className="obs-log-screen" ref={screen} role="log" aria-live="off" aria-label="日誌內容" tabIndex={0}
            onScroll={(event) => {
                const { scrollHeight, scrollTop, clientHeight } = event.currentTarget;
                setFollow(scrollHeight - scrollTop - clientHeight < 8);
            }}>
            {!page ? <p>{error ? '目前無法取得日誌。' : paused ? '已暫停。' : '載入中…'}</p>
                : !page.items.length ? <p>沒有符合條件的日誌，可調整篩選或時間範圍。</p>
                : [...page.items].reverse().map((row) => <div className="obs-log-line" data-level={row.level} key={row.id}>
                    <time dateTime={new Date(row.at * 1000).toISOString()}>{time(row.at)}</time>
                    <span className="obs-log-level">{LEVELS[row.level] ?? row.level}</span>
                    <details className="obs-log-source"><summary>{row.source}</summary>
                        {row.roundId && <span>回合 {row.roundId}</span>}
                    </details>
                    <span className="obs-log-text">
                        {row.previous && <span className="obs-log-previous">前次容器</span>}
                        {highlight(row.text, keyword)}
                    </span>
                </div>)}
        </div>

        <div className="obs-log-bar">
            <button type="button" disabled={live} onClick={() => turn(cursors.slice(0, -1))}>← 較新</button>
            <button type="button" disabled={page?.next == null} onClick={() => turn([...cursors, page!.next!])}>較舊 →</button>
            <span>第 {cursors.length + 1} 頁</span>
            {!live && <button type="button" onClick={() => turn([])}>回到即時</button>}
        </div>
    </section>;
}
