import api from './apiPaths.json'
export { api }

export function withQuery(path: string, values: Record<string, string | number | boolean | undefined> | URLSearchParams) {
  const params = values instanceof URLSearchParams ? values : new URLSearchParams()
  if (!(values instanceof URLSearchParams)) {
    for (const [key, value] of Object.entries(values)) {
      if (value !== undefined) params.set(key, String(value))
    }
  }
  return params.size ? path + '?' + params.toString() : path
}
