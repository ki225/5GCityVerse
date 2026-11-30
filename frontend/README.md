# Frontend

## Views

| Area | Description |
|---|---|
| City map | Select buildings and set demands; click a DataCenter or gNB for its infrastructure card. See the [map module](src/city-map/README.md) |
| Network status bar | While the backend network is not ready, an expandable bar above the map shows the reason and initialization details. Scenarios cannot start until it is ready, and demand drafts live only in the current page |
| City workspace | Edit, save and lock demands, start a scenario, and follow UE connection progress, AI decisions and receiver measurements |

## Build and start

Requires Node.js 22.12+. Run from `frontend/`.

1. **Install dependencies**

```bash
npm ci
```

2. **Build**

```bash
npm run build
```

3. **Start**: defaults to `http://127.0.0.1:5173`.

```bash
npm start
```

A full deployment starts it through `./scripts/setup.sh`, so none of this is needed by hand.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `CITYVERSE_BACKEND_URL` | `http://127.0.0.1:8000` | Backend address; the Node server proxies `/api` and `/ws` to it |
| `PORT` | `5173` | Listen port |
| `FRONTEND_HOST` | `127.0.0.1` | Listen address |
| `VITE_API_URL`, `VITE_WS_URL` | same origin | Set before building to reach a different origin |
| `VITE_CITY_INFRA_API_URL` | same-origin infrastructure path | Data source for the infrastructure card |

Every `VITE_` variable ends up in the browser bundle, so never put secrets there. External TLS is provided by the deployment's reverse proxy.
