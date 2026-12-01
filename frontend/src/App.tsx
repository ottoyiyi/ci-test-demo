import { useSyncExternalStore } from 'react';
import { store, placeOrder, resetStore } from './store';
import './App.css';

export function App() {
  const { stock, orders_count, version, statusMsg, connected } = useSyncExternalStore(
    store.subscribe,
    store.getSnapshot,
  );

  return (
    <main className="container">
      <h1>Flash Sale Store</h1>

      <div className="panel">
        <div className="stat">
          Stock: <strong id="stock">{stock ?? '...'}</strong>
        </div>
        <div className="stat">
          Orders: <strong id="orders">{orders_count ?? '...'}</strong>
        </div>
        <div className="meta">
          Version: <span id="version">{version}</span>
          {' · '}
          <span className={connected ? 'badge online' : 'badge offline'}>
            {connected ? 'Live (SSE)' : 'Reconnecting'}
          </span>
        </div>
        <div id="status-msg">{statusMsg}</div>
      </div>

      <div className="actions">
        <button id="btn-order" type="button" onClick={placeOrder}>
          Order (-1)
        </button>
        <button id="btn-reset" type="button" onClick={resetStore}>
          Reset
        </button>
      </div>
    </main>
  );
}
