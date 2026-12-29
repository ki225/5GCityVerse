import { useAppStore } from '../store/appStore';
import { browserSessionId } from './browserSession';
import { webSocketUrl } from './runtimeConfig';
let socket: WebSocket | null = null;
let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
let reconnectEnabled = false;
let socketGeneration = 0;
let connectionOwner = 0;

export function connectWebSocket(): () => void {
    const owner = ++connectionOwner;
    reconnectEnabled = true;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    const previous = socket;
    socket = null;
    ++socketGeneration;
    previous?.close();

    function open() {
        if (owner !== connectionOwner || !reconnectEnabled) return;
        const generation = ++socketGeneration;
        const wsUrl = new URL(webSocketUrl());
        wsUrl.searchParams.set('sessionId', browserSessionId());
        const ws = new WebSocket(wsUrl.toString());
        socket = ws;
        const current = () => owner === connectionOwner && generation === socketGeneration;
        ws.onopen = () => {
            if (!current()) return;
            useAppStore.getState().appendAgentLog('[WebSocket] Connected to State Bridge');
            useAppStore.getState().setWsConnected(true);
        };
        ws.onclose = event => {
            if (!current()) return;
            socket = null;
            useAppStore.getState().setWsConnected(false);
            // Stop retries after an explicit policy rejection.
            if ([4401, 4403, 1008].includes(event.code)) {
                reconnectEnabled = false;
                useAppStore.getState().appendAgentLog('[WebSocket] Backend access rejected');
                return;
            }
            if (!reconnectEnabled) return;
            useAppStore.getState().appendAgentLog('[WebSocket] Disconnected — reconnecting in 3s');
            reconnectTimer = setTimeout(open, 3000);
        };
        ws.onerror = () => ws.close();
    }
    open();
    return () => {
        if (owner !== connectionOwner) return;
        reconnectEnabled = false;
        ++socketGeneration;
        if (reconnectTimer) clearTimeout(reconnectTimer);
        reconnectTimer = null;
        const current = socket;
        socket = null;
        current?.close();
        useAppStore.getState().setWsConnected(false);
    };
}
