const GRAFANA = String(import.meta.env.VITE_GRAFANA_URL ?? '').replace(/\/+$/, '');

type Traced = { at: number; traceId?: string | null; spanId?: string | null };

// W3C ids only: lowercase hex of exact length, not all zeros.
const hexId = (value: unknown, length: number) =>
    typeof value === 'string' && value.length === length && /^[0-9a-f]*[1-9a-f][0-9a-f]*$/.test(value) ? value : '';

export function correlation(row: Traced) {
    const traceId = hexId(row.traceId, 32);
    const spanId = hexId(row.spanId, 16);
    return traceId ? `trace_id=${traceId}${spanId ? ` span_id=${spanId}` : ''}` : '';
}

export function traceLink(row: Traced) {
    const traceId = hexId(row.traceId, 32);
    if (!traceId) return null;
    if (!/^https?:\/\//.test(GRAFANA)) return <span className="obs-trace">{correlation(row)}</span>;
    const panes = { trace: {
        datasource: 'tempo',
        queries: [{ refId: 'A', datasource: { type: 'tempo', uid: 'tempo' }, queryType: 'traceql', query: traceId }],
        range: { from: String(Math.floor((row.at - 3600) * 1000)), to: String(Math.ceil((row.at + 3600) * 1000)) },
    } };
    const params = new URLSearchParams({ schemaVersion: '1', orgId: '1', panes: JSON.stringify(panes) });
    return <a className="obs-trace" href={`${GRAFANA}/explore?${params}`} target="_blank" rel="noreferrer"
        title={correlation(row)}>追蹤 {traceId.slice(0, 8)}</a>;
}
