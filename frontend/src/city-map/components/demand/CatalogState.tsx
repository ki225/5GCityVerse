import { terms } from '../../../i18n/terms'

export function CatalogState({ failed, refresh, message = terms.loadFailed }: { failed: boolean; refresh: () => void; message?: string }) {
  return <div className="flex items-center gap-3 rounded border p-3 text-sm" role="status">
    <span>{failed ? message : terms.loading}</span>
    {failed && <button type="button" className="min-h-9 rounded border px-3" onClick={refresh}>{terms.refresh}</button>}
  </div>
}
