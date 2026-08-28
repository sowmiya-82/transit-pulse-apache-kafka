/**
 * Portfolio screenshot capture for Transit Pulse.
 *
 * Drives headless Chrome over the DevTools Protocol rather than the --screenshot
 * CLI flag, because the app never goes idle (infinite CSS animations plus 4s and
 * 20s polling intervals), so --virtual-time-budget hangs forever. CDP lets us wait
 * on the data we actually care about, drive the UI into a specific state, and
 * capture full-page rather than just the viewport.
 */
import fs from 'node:fs';
import path from 'node:path';

const OUT = process.argv[2];
const PORT = process.argv[3] || '9222';
const APP = 'http://localhost:8090';

const sleep = ms => new Promise(r => setTimeout(r, ms));

async function target() {
  for (let i = 0; i < 40; i++) {
    try {
      const list = await fetch(`http://127.0.0.1:${PORT}/json/list`).then(r => r.json());
      const page = list.find(t => t.type === 'page' && t.webSocketDebuggerUrl);
      if (page) return page;
    } catch { /* chrome still starting */ }
    await sleep(500);
  }
  throw new Error('no debuggable page — is Chrome running with --remote-debugging-port?');
}

function connect(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    let id = 0;
    const pending = new Map();
    ws.onmessage = e => {
      const msg = JSON.parse(e.data);
      if (msg.id && pending.has(msg.id)) {
        const { resolve: res, reject: rej } = pending.get(msg.id);
        pending.delete(msg.id);
        msg.error ? rej(new Error(msg.error.message)) : res(msg.result);
      }
    };
    ws.onerror = err => reject(err);
    ws.onopen = () => resolve({
      send(method, params = {}) {
        const msgId = ++id;
        return new Promise((res, rej) => {
          pending.set(msgId, { resolve: res, reject: rej });
          ws.send(JSON.stringify({ id: msgId, method, params }));
        });
      },
      close: () => ws.close()
    });
  });
}

async function main() {
  fs.mkdirSync(OUT, { recursive: true });
  const t = await target();
  const cdp = await connect(t.webSocketDebuggerUrl);

  await cdp.send('Page.enable');
  await cdp.send('Runtime.enable');

  async function viewport(w, h, scale = 2) {
    await cdp.send('Emulation.setDeviceMetricsOverride', {
      width: w, height: h, deviceScaleFactor: scale, mobile: w < 500
    });
  }

  async function go(url) {
    await cdp.send('Page.navigate', { url });
    await sleep(1200);
  }

  async function evaluate(expression) {
    const r = await cdp.send('Runtime.evaluate', {
      expression, awaitPromise: true, returnByValue: true
    });
    return r.result?.value;
  }

  /**
   * Wait for cards AND the live SSE connection. Capturing earlier caught the header
   * mid-handshake reading "CONNECTING...", which misrepresents the app in a portfolio
   * shot — the stream does connect, it just had not yet when the shutter fired.
   */
  async function waitForData(maxMs = 25000) {
    const started = Date.now();
    let cards = false, live = false;
    while (Date.now() - started < maxMs) {
      const raw = await evaluate(`JSON.stringify({
        c: document.querySelectorAll('.route-card:not(.is-skeleton)').length,
        s: (document.getElementById('conn') || { dataset: {} }).dataset.state || ''
      })`);
      const o = JSON.parse(raw || '{}');
      cards = o.c > 0; live = o.s === 'live';
      if (cards && live) return true;
      await sleep(600);
    }
    console.log(`  (warn: cards=${cards} live=${live} after ${maxMs}ms)`);
    return false;
  }

  /**
   * Scroll instantly to an element, offset clear of the sticky header. The page uses
   * scroll-behavior:smooth, which was still animating when the shutter fired and
   * produced half-scrolled frames — so disable it for the duration of the capture.
   */
  async function scrollTo(selector, offset = 24) {
    await evaluate(`
      (function () {
        document.documentElement.style.scrollBehavior = 'auto';
        var el = document.querySelector(${JSON.stringify(selector)});
        if (!el) return 0;
        var head = document.querySelector('.topbar');
        var pad = (head ? head.getBoundingClientRect().height : 0) + ${offset};
        var y = el.getBoundingClientRect().top + window.scrollY - pad;
        window.scrollTo(0, Math.max(0, y));
        return Math.round(window.scrollY);
      })()`);
    await sleep(650);
  }

  async function shot(name, { full = false } = {}) {
    const params = { format: 'png', captureBeyondViewport: full };
    if (full) {
      const m = await cdp.send('Page.getLayoutMetrics');
      const cs = m.cssContentSize || m.contentSize;
      params.clip = { x: 0, y: 0, width: cs.width, height: cs.height, scale: 1 };
    }
    const { data } = await cdp.send('Page.captureScreenshot', params);
    const file = path.join(OUT, name);
    fs.writeFileSync(file, Buffer.from(data, 'base64'));
    const kb = (fs.statSync(file).size / 1024).toFixed(1);
    console.log(`  ${name.padEnd(34)} ${kb.padStart(8)} KB`);
    return file;
  }

  // ---- 1. splash (fresh session so it plays) ----
  await viewport(1440, 900);
  await go(APP);
  await evaluate(`sessionStorage.removeItem('transitpulse.splashSeen')`);
  await cdp.send('Page.reload');
  await sleep(900);                       // catch it mid-drive
  await shot('01-splash.png');

  // ---- 2. dashboard, above the fold ----
  await evaluate(`(function(){var s=document.getElementById('splash'); if(s) s.remove();})()`);
  await waitForData();
  await sleep(1500);
  await shot('02-dashboard.png');

  // ---- 3. full page ----
  await shot('03-dashboard-full.png', { full: true });

  // ---- 4. Kafka pipeline diagram ----
  await scrollTo('.pipeline-section', 18);
  await shot('04-kafka-pipeline.png');

  // ---- 5. route cards ----
  await scrollTo('#routes-section', 18);
  await shot('05-route-cards.png');

  // ---- 6. add-route modal ----
  await evaluate(`window.scrollTo(0,0); document.getElementById('btn-add-route').click(); 1`);
  await sleep(750);
  await shot('06-add-route-modal.png');
  await evaluate(`document.getElementById('add-cancel').click(); 1`);
  await sleep(400);

  // ---- 7. mascot alert popup ----
  await evaluate(`
    (function(){
      var p=document.getElementById('mascot-pop');
      document.getElementById('mascot-tag').textContent='Severe delay';
      document.getElementById('mascot-title').textContent='29C is running late';
      document.getElementById('mascot-body').textContent='About 55 min behind schedule';
      p.setAttribute('data-level','SEVERE'); p.hidden=false;
      document.documentElement.style.scrollBehavior='auto';
    })(); 1`);
  await scrollTo('#routes-section', 18);
  await sleep(1100);   // let the 0.5s entry animation settle before the shutter
  await shot('07-delay-alert-popup.png');
  await evaluate(`document.getElementById('mascot-pop').hidden=true; 1`);

  // ---- 8. delay history chart ----
  await scrollTo('#history-panel', 18);
  await shot('08-delay-history-chart.png');

  // ---- 9. mobile ----
  await viewport(390, 844, 3);
  await go(APP);
  await evaluate(`(function(){var s=document.getElementById('splash'); if(s) s.remove();})()`);
  await waitForData();
  await sleep(1200);
  await shot('09-mobile.png');
  await shot('10-mobile-full.png', { full: true });

  cdp.close();
  console.log('\ndone');
}

main().catch(e => { console.error('CAPTURE FAILED:', e.message); process.exit(1); });
