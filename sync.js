/* Live sync for the hosted deck.
   Presenter (?present=<key>): every slide change is signed and pushed to several public brokers at once.
   Viewer (no key): follows the newest signed slide from whichever broker delivers it first; cannot navigate. */
(function () {
  const PUB = {kty: 'EC', crv: 'P-256', x: '6v_iQHIAPEzmoAWHjsrSNLd9c_UQsr5HNZoDFXJY7Ww', y: '8eWaSGL5azD_LrxTc8JBKnrGKw4QXx45p4uJndUamHc'};
  const TOPIC = 'roammates-live/luiJQRfEytvk/slide';
  const NTFY = 'roammates-live-luiJQRfEytvk';
  const BROKERS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt', 'wss://test.mosquitto.org:8081/mqtt'];
  const q = new URLSearchParams(location.search), key = q.get('present');
  const presenter = !!key;
  window.__live = {presenter, status: {}};
  const ALG = {name: 'ECDSA', hash: 'SHA-256'};
  const b64 = buf => btoa(String.fromCharCode(...new Uint8Array(buf)));
  const unb64 = s => Uint8Array.from(atob(s), c => c.charCodeAt(0));
  const enc = new TextEncoder();
  const clients = [];
  let ntfyWs = null;

  /* ---------- viewer: lock navigation ---------- */
  if (!presenter) {
    const css = document.createElement('style');
    css.textContent = '#prev,#next,#devbtn,#dev,.dev-pane{display:none!important}iframe{pointer-events:none!important}' +
      '#live-badge{position:fixed;left:50%;bottom:14px;transform:translateX(-50%);z-index:99999;font:500 12px/1 system-ui,sans-serif;' +
      'color:rgba(255,255,255,.75);background:rgba(0,0,0,.45);padding:7px 12px;border-radius:99px;opacity:0;transition:opacity .4s;pointer-events:none}' +
      '#live-badge.show{opacity:1}';
    document.head.appendChild(css);
    const stop = e => { e.stopImmediatePropagation(); };
    addEventListener('keydown', e => {
      if (e.key === 'f' || e.key === 'F') return; // full screen is still allowed
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      e.preventDefault(); stop(e);
    }, true);
    ['touchstart', 'touchend', 'hashchange'].forEach(t => addEventListener(t, stop, true));
    addEventListener('click', e => { if (e.target.closest && e.target.closest('#prev,#next,#devbtn,#dev,.row')) { e.preventDefault(); stop(e); } }, true);
  }

  /* ---------- presenter: click / tap anywhere on the slide moves forward ---------- */
  if (presenter) {
    addEventListener('click', e => {
      if (e.button !== 0 || !window.__deck) return;
      if (e.target.closest && e.target.closest('button,a,input,#dev,.row,iframe')) return;
      document.dispatchEvent(new KeyboardEvent('keydown', {key: 'ArrowRight', bubbles: true}));
    });
  }

  /* ---------- connections ---------- */
  function badge() {
    if (presenter) return;
    let b = document.getElementById('live-badge');
    if (!b) { if (!document.body) return; b = document.createElement('div'); b.id = 'live-badge'; document.body.appendChild(b); }
    const up = Object.values(window.__live.status).some(v => v === 'up');
    b.textContent = 'Reconnecting to the live presentation…';
    b.classList.toggle('show', !up);
  }
  function connect() {
    if (!window.mqtt) { setTimeout(connect, 200); return; }
    BROKERS.forEach(url => {
      const c = mqtt.connect(url, {clientId: 'rm' + Math.random().toString(16).slice(2, 12), clean: true, keepalive: 20,
        reconnectPeriod: 1000, connectTimeout: 6000, protocolVersion: 4});
      c.on('connect', () => { window.__live.status[url] = 'up'; badge(); if (!presenter) c.subscribe(TOPIC, {qos: 0}); else if (last) c.publish(TOPIC, last, {qos: 0, retain: true}); });
      c.on('close', () => { window.__live.status[url] = 'down'; badge(); });
      c.on('error', () => {});
      c.on('message', (t, m) => receive(m.toString()));
      clients.push(c);
    });
    // ntfy.sh as a fourth path over port 443, in case a network blocks the brokers' ports
    (function ntfy() {
      try {
        const ws = new WebSocket('wss://ntfy.sh/' + NTFY + '/ws' + (presenter ? '' : '?since=latest'));
        ntfyWs = ws;
        ws.onopen = () => { window.__live.status.ntfy = 'up'; badge(); };
        ws.onmessage = ev => { try { const d = JSON.parse(ev.data); if (d.event === 'message' && !presenter) receive(d.message); } catch (e) {} };
        ws.onclose = () => { window.__live.status.ntfy = 'down'; badge(); setTimeout(ntfy, 2000); };
      } catch (e) {}
    })();
    setTimeout(badge, 4000);
  }

  /* ---------- presenter: sign and send ---------- */
  let priv = null, last = null, seq = 0;
  async function send(i, id) {
    if (!priv) priv = await crypto.subtle.importKey('jwk', {...PUB, d: key, ext: true}, {name: 'ECDSA', namedCurve: 'P-256'}, false, ['sign']);
    const p = JSON.stringify({i, id, t: Date.now(), n: ++seq});
    const s = b64(await crypto.subtle.sign(ALG, priv, enc.encode(p)));
    last = JSON.stringify({p, s});
    clients.forEach(c => { if (c.connected) c.publish(TOPIC, last, {qos: 0, retain: true}); });
    return last;
  }
  let lastId = null;
  if (presenter) {
    window.__sync = (i, id) => {
      lastId = [i, id];
      send(i, id).then(msg => { fetch('https://ntfy.sh/' + NTFY, {method: 'POST', body: msg}).catch(() => {}); }).catch(e => console.error('sign failed', e));
    };
    // heartbeat so anyone who joins late or reconnects lands on the current slide
    setInterval(() => { if (lastId) send(lastId[0], lastId[1]).catch(() => {}); }, 5000);
  }

  /* ---------- viewer: verify and follow ---------- */
  let pub = null, newest = 0, target = null;
  async function receive(raw) {
    try {
      const {p, s} = JSON.parse(raw);
      if (!pub) pub = await crypto.subtle.importKey('jwk', PUB, {name: 'ECDSA', namedCurve: 'P-256'}, false, ['verify']);
      if (!(await crypto.subtle.verify(ALG, pub, unb64(s), enc.encode(p)))) return;
      const m = JSON.parse(p);
      if (m.t <= newest) return; newest = m.t;
      target = m.i;
      if (window.__deck) window.__deck.go(target);
    } catch (e) {}
  }
  // the deck asks where to start: the live slide if one has arrived, else its own default
  window.__startAt = () => presenter ? null : target;

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', connect); else connect();
})();
