import { definitionOnlyWithoutExecution, definitionRequirements } from '../../../components/LearningLab/FormalIntentProgress';
import { useEffect, useRef, useState } from 'react';
import { IntentReport, OperationDetails } from './IntentReport';
import { intentEvidence, nextEvidenceDeadline } from './intentPresentation';
import { useFormalIntent } from '../../../city-map/context/FormalIntentContext';
import { MAX_INTENT_PAGE_OFFSET, getServiceIntent, getIntentMembers, getIntentOperationDetail, listServiceIntents, type OperationDetailView, type ServiceIntentView, } from '../../../services/intent/intents';
import { DrawerContent } from '../../../city-map/components/scenario/EventLogDrawer'
import { terms } from '../../../i18n/terms';
import { operationStatus, statusMeta } from '../../../theme/status';
export function intentStateLabel(value: string): string {
    return statusMeta[operationStatus(value)].label;
}
export function IntentWorkspace() {
    const formal = useFormalIntent();
    const [items, setItems] = useState<ServiceIntentView[]>([]);
    const [selectedId, setSelectedId] = useState('');
    const [lookupId, setLookupId] = useState('');
    const [listOffset, setListOffset] = useState(0);
    const [memberOffset, setMemberOffset] = useState(0);
    const [memberPage, setMemberPage] = useState<{
        items: unknown[];
        total: number;
        rejected: unknown[];
    } | null>(null);
    const [selected, setSelected] = useState<ServiceIntentView | null>(null);
    const [evidenceNow, setEvidenceNow] = useState(() => Date.now() / 1000);
    const [operationId, setOperationId] = useState('');
    const [operationDetail, setOperationDetail] = useState<OperationDetailView | null>(null);
    const [operationError, setOperationError] = useState('');
    const [operationPending, setOperationPending] = useState(false);
    const operationRequest = useRef<AbortController | null>(null);
    const operationEpoch = useRef(0);
    const operationScope = useRef(selectedId);
    operationScope.current = selectedId;
    const [error, setError] = useState('');
    const queryKey = `${selectedId}\u0000${listOffset}\u0000${memberOffset}`;
    const currentQuery = useRef(queryKey);
    currentQuery.current = queryKey;
    useEffect(() => {
        operationEpoch.current += 1;
        operationRequest.current?.abort();
        operationRequest.current = null;
        setOperationId('');
        setOperationDetail(null);
        setOperationError('');
        setOperationPending(false);
        return () => { operationEpoch.current += 1; operationRequest.current?.abort(); operationRequest.current = null; };
    }, [selectedId]);
    useEffect(() => {
        let stopped = false;
        let timer: ReturnType<typeof setTimeout> | undefined;
        const update = () => {
            if (stopped)
                return;
            clearTimeout(timer);
            const now = Date.now() / 1000;
            setEvidenceNow(now);
            const deadline = nextEvidenceDeadline(selected, now);
            if (deadline !== null)
                timer = setTimeout(update, Math.max(1, Math.min(2147483647, Math.ceil((deadline - now) * 1000) + 1)));
        };
        const visibility = () => { if (document.visibilityState === 'visible')
            update(); };
        update();
        if (typeof document !== 'undefined')
            document.addEventListener('visibilitychange', visibility);
        return () => {
            stopped = true;
            clearTimeout(timer);
            if (typeof document !== 'undefined')
                document.removeEventListener('visibilitychange', visibility);
        };
    }, [selected]);
    useEffect(() => {
        const controller = new AbortController();
        let timer: ReturnType<typeof setTimeout> | undefined;
        const refresh = async () => {
            try {
                const listing = await listServiceIntents(controller.signal, listOffset);
                const detail = selectedId ? await getServiceIntent(selectedId, controller.signal) : null;
                const members = selectedId ? await getIntentMembers(selectedId, controller.signal, memberOffset) : null;
                if (!controller.signal.aborted && currentQuery.current === queryKey) {
                    setItems(listing.items);
                    setSelected(detail);
                    setMemberPage(members);
                    setError('');
                }
            }
            catch (failure) {
                if (!controller.signal.aborted && currentQuery.current === queryKey) {
                    setSelected(null);
                    setMemberPage(null);
                    console.warn('intent-workspace', failure);
                    setError(terms.failed);
                }
            }
            finally {
                if (!controller.signal.aborted && currentQuery.current === queryKey)
                    timer = setTimeout(refresh, 5000);
            }
        };
        void refresh();
        return () => { controller.abort(); clearTimeout(timer); };
    }, [selectedId, listOffset, memberOffset, queryKey]);
    async function readExactOperation() {
        if (!selected)
            return;
        const id = operationId.trim().toLowerCase(), intentId = selected.intent_id;
        const epoch = ++operationEpoch.current;
        operationRequest.current?.abort();
        const controller = new AbortController();
        operationRequest.current = controller;
        setOperationDetail(null);
        setOperationError('');
        setOperationPending(true);
        const current = () => !controller.signal.aborted && operationEpoch.current === epoch
            && operationScope.current === intentId;
        try {
            const detail = await getIntentOperationDetail(id, intentId, controller.signal);
            if (current()) {
                if (detail.intent_id !== intentId || detail.operation_id !== id)
                    throw new Error('operation_not_in_selected_intent');
                setOperationDetail(detail);
            }
        }
        catch (failure) {
            if (current()) {
                const code = failure instanceof Error ? failure.message : '';
                setOperationError(/^(operation_[a-z0-9_]+|invalid_operation_lookup)$/.test(code) ? code : 'operation_response_unavailable');
            }
        }
        finally {
            if (current()) {
                setOperationPending(false);
                operationRequest.current = null;
            }
        }
    }
    const operation = selected?.latest_operation;
    const intentState = selected?.status ?? selected?.state ?? 'active';
    const currentSatisfied = selected ? intentEvidence(selected, evidenceNow).satisfied : false;
    const issues = selected?.definition_issues ?? [];
    const definitionOnly = Boolean(selected && definitionOnlyWithoutExecution(selected));
    return <section className="result-history" data-testid="intent-history"><h3>{terms.history}</h3>
      {error && <p role="alert" className="mt-4 rounded border border-red-500 p-3 text-red-200">{error}</p>}
      <div className="space-y-3">
        <nav aria-label={'服務需求清單'}>
          {items.length === 0 && <p className="mt-3 text-sm text-slate-400">{'尚無需求'}</p>}
          <ul className="mt-3 space-y-2">{items.map((item, index) => <li key={item.intent_id}><button type="button" onClick={() => { setSelected(null); setMemberPage(null); setMemberOffset(0); setSelectedId(item.intent_id); }} aria-current={selectedId === item.intent_id ? 'true' : undefined} className="w-full break-all rounded border border-slate-600 p-3 text-left text-sm hover:border-primary-400 aria-[current=true]:border-primary-300">
            <span className="block font-semibold">需求 {listOffset + index + 1}</span>
            <span className="mt-1 block text-slate-600">{(item.status ?? item.state) === 'satisfied' ? terms.latestMet : intentStateLabel(item.status ?? item.state ?? 'active')}</span>
          </button></li>)}</ul>
          {(listOffset>0||items.length>=20) && <div className="mt-3 flex gap-2"><button type="button" disabled={listOffset === 0} onClick={() => setListOffset(Math.max(0, listOffset - 20))} className="min-h-11 rounded border px-2 disabled:opacity-40">{'上一頁'}</button><button type="button" disabled={items.length < 20 || listOffset >= MAX_INTENT_PAGE_OFFSET} onClick={() => setListOffset(listOffset + 20)} className="min-h-11 rounded border px-2 disabled:opacity-40">{'下一頁'}</button></div>}
          <details><summary>{terms.advanced}</summary>
          <form className="mt-3" onSubmit={(event) => { event.preventDefault(); if (!lookupId.trim())
        return; setSelected(null); setMemberPage(null); setMemberOffset(0); setSelectedId(lookupId.trim()); }}>
            <label htmlFor="intent-lookup-id" className="block text-xs">{'以需求 ID 唯讀查詢'}</label>
            <input id="intent-lookup-id" value={lookupId} onChange={event => setLookupId(event.target.value)} maxLength={128} className="mt-1 min-h-11 w-full rounded border border-slate-500 bg-white px-2"/>
            <button className="mt-2 min-h-11 rounded border border-slate-500 px-3" type="submit">{'查詢'}</button>
          </form>
          </details>
        </nav>
        <section aria-live="polite" aria-label={'需求進度'}>
          {selectedId && !selected && !error && <p>{terms.loading}</p>}
          {selected && <>
            <h3 className="font-semibold">{'服務狀態'}：{intentState === 'satisfied' && !currentSatisfied ? ('目前達標證據未驗證') : intentStateLabel(intentState)}</h3>
            {intentState === 'satisfied' && !currentSatisfied && <p className="mt-1 text-xs text-slate-400">{'後端最近回報狀態'}：{intentStateLabel(intentState)}</p>}
            <p className="mt-2 text-sm text-slate-600">{'需求版本'}：{selected.revision}</p>
            {definitionOnly && <DrawerContent><IntentReport intent={selected} memberPage={memberPage ?? undefined} now={evidenceNow} onEditDemand={() => { formal?.editDemand(); }}/></DrawerContent>}
            {!definitionOnly && operation && <div className="mt-4 rounded-lg border border-slate-600 p-3">
              <p>{'最近操作'}：{intentStateLabel(operation.status)}</p>
              {operation.stage && <p className="mt-1 text-sm text-slate-600">{intentStateLabel(operation.stage)}</p>}
              {operation.error != null && <p className="mt-2 text-red-200">{definitionRequirements(selected).join(' ') || '本次操作未能完成；請查看技術診斷與回收狀態。'}</p>}
            </div>}
            {!definitionOnly && issues.length > 0 && <ul className="mt-3 list-inside list-disc text-amber-200">{definitionRequirements(selected).map((issue, i) => <li key={i}>{issue}</li>)}</ul>}
            <DrawerContent>
            <details className="mt-5 rounded border border-slate-600 p-3"><summary className="cursor-pointer text-sm">查詢指定操作的技術診斷</summary><section aria-label={'精確操作唯讀查詢'}>
              <h4 className="font-semibold">{'操作詳情'}</h4>
              <form className="mt-3" onSubmit={event => { event.preventDefault(); void readExactOperation(); }}>
                <label htmlFor="intent-operation-id" className="block text-sm">{'操作 ID（UUID）'}</label>
                <input id="intent-operation-id" maxLength={128} required value={operationId} onChange={event => setOperationId(event.target.value)} autoComplete="off" className="mt-1 min-h-11 w-full rounded border border-slate-500 bg-white px-2"/>
                <button type="submit" disabled={!operationId.trim()} className="mt-2 min-h-11 rounded border border-slate-500 px-3">{operationPending ? ('重新查詢操作') : ('唯讀查詢操作')}</button>
              </form>
              {operationPending && <p role="status" className="mt-2 text-sm">{'讀取操作紀錄中…'}</p>}
              {operationError && <p role="alert" className="mt-2 text-sm text-amber-200">{operationError}</p>}
              {operationDetail && operationDetail.intent_id === selected.intent_id && <OperationDetails operation={operationDetail}/>}
            </section></details>
            {(listOffset >= MAX_INTENT_PAGE_OFFSET || memberOffset >= MAX_INTENT_PAGE_OFFSET) && <p className="mt-2 text-xs text-amber-200">{terms.pageLimit}</p>}
            {!definitionOnly && <IntentReport intent={selected} memberPage={memberPage ?? undefined} now={evidenceNow} onEditDemand={() => { formal?.editDemand(); }}/>}
            {memberPage && <div className="mt-3 flex flex-wrap items-center gap-3 text-sm"><span>{'成員分頁'}: {memberPage.items.length ? memberOffset + 1 : 0}–{memberOffset + memberPage.items.length} / {memberPage.total}</span><button type="button" disabled={memberOffset === 0} onClick={() => { setSelected(null); setMemberPage(null); setMemberOffset(Math.max(0, memberOffset - 100)); }} className="min-h-11 rounded border px-2 disabled:opacity-40">{'上一頁'}</button><button type="button" disabled={memberOffset + memberPage.items.length >= memberPage.total || memberOffset >= MAX_INTENT_PAGE_OFFSET} onClick={() => { setSelected(null); setMemberPage(null); setMemberOffset(memberOffset + 100); }} className="min-h-11 rounded border px-2 disabled:opacity-40">{'下一頁'}</button></div>}
            </DrawerContent>
          </>}
        </section>
      </div>
    </section>;
}
