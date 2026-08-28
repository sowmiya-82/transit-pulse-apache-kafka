/* =============================================================================
 * Transit Pulse — commuter dashboard
 * Vanilla ES2018+, no dependencies, no build step. Served from the static root
 * of alert-service (http://localhost:8090).
 * ===========================================================================*/
(function () {
  'use strict';

  /* ------------------------------------------------------------- config -- */

  var API = {
    stream: '/api/alerts/stream',
    recent: '/api/alerts/recent?limit=50',
    subs: '/api/subscriptions'
  };

  var MAX_CARDS = 100;
  var BACKOFF_BASE_MS = 2000;
  var BACKOFF_MAX_MS = 30000;
  var LS_KEY = 'transitpulse.commuter';

  var LEVELS = {
    ON_TIME: { label: 'On time', rank: 0 },
    MINOR: { label: 'Minor', rank: 1 },
    MODERATE: { label: 'Moderate', rank: 2 },
    SEVERE: { label: 'Severe', rank: 3 },
    UNKNOWN: { label: 'Unknown', rank: -1 }
  };

  var LEVEL_WORDS = {
    MINOR: 'minor delays and worse',
    MODERATE: 'moderate delays and worse',
    SEVERE: 'severe delays only'
  };

  /* ---------------------------------------------------------------- dom -- */

  var $ = function (id) { return document.getElementById(id); };

  var el = {
    conn: $('conn'),
    connText: $('conn-text'),
    feed: $('feed'),
    empty: $('empty'),
    emptyTitle: $('empty-title'),
    emptyBody: $('empty-body'),
    form: $('sub-form'),
    commuter: $('commuter'),
    routeNo: $('routeNo'),
    minimumLevel: $('minimumLevel'),
    submit: $('sub-submit'),
    formMsg: $('form-msg'),
    subsList: $('subs-list'),
    subsEmpty: $('subs-empty'),
    tplAlert: $('tpl-alert'),
    tplSub: $('tpl-sub')
  };

  /* -------------------------------------------------------------- state -- */

  var state = {
    sessionTotal: 0,
    seenIds: Object.create(null),   // alertId -> true (dedupe)
    routeCards: Object.create(null), // routeNo -> latest card element
    latestByRoute: Object.create(null), // routeNo -> alert object
    source: null,
    retries: 0,
    retryTimer: null,
    backendDown: false,
    loggedStreamError: false
  };

  /* ------------------------------------------------------------ helpers -- */

  function num(v) {
    var n = typeof v === 'number' ? v : parseFloat(v);
    return isFinite(n) ? n : null;
  }

  /** Seconds -> "12.5 min" style string, at most one decimal. Null-safe. */
  function minutesText(seconds) {
    var s = num(seconds);
    if (s === null) return '—';
    var m = s / 60;
    var rounded = Math.round(m * 10) / 10;
    var out = Math.abs(rounded) >= 10 ? String(Math.round(rounded)) : String(rounded);
    return out + ' min';
  }

  function minutesValue(seconds) {
    var s = num(seconds);
    if (s === null) return null;
    return Math.round((s / 60) * 10) / 10;
  }

  function countText(v, singular, plural) {
    var n = num(v);
    if (n === null) return '—';
    n = Math.round(n);
    return n + ' ' + (n === 1 ? singular : plural);
  }

  function levelOf(alert) {
    var raw = alert && typeof alert.delayLevel === 'string'
      ? alert.delayLevel.toUpperCase()
      : 'UNKNOWN';
    return LEVELS[raw] ? raw : 'UNKNOWN';
  }

  function parseTime(iso) {
    if (!iso) return null;
    var t = Date.parse(iso);
    return isNaN(t) ? null : t;
  }

  function relativeTime(ms) {
    if (ms === null) return 'time unknown';
    var diff = Date.now() - ms;
    if (diff < 0) diff = 0;
    var sec = Math.floor(diff / 1000);
    if (sec < 10) return 'just now';
    if (sec < 60) return sec + ' sec ago';
    var min = Math.floor(sec / 60);
    if (min < 60) return min + ' min ago';
    var hr = Math.floor(min / 60);
    if (hr < 24) return hr + (hr === 1 ? ' hr ago' : ' hrs ago');
    var day = Math.floor(hr / 24);
    return day + (day === 1 ? ' day ago' : ' days ago');
  }

  function absoluteTime(ms) {
    if (ms === null) return '';
    try {
      return new Date(ms).toLocaleString();
    } catch (e) {
      return new Date(ms).toString();
    }
  }

  function isoOrEmpty(ms) {
    if (ms === null) return '';
    try { return new Date(ms).toISOString(); } catch (e) { return ''; }
  }

  /* --------------------------------------------------- connection state -- */

  var CONN_TEXT = {
    connecting: 'Connecting…',
    live: 'Live',
    reconnecting: 'Reconnecting…',
    error: 'Offline'
  };

  function setConn(stateName) {
    el.conn.setAttribute('data-state', stateName);
    el.connText.textContent = CONN_TEXT[stateName] || stateName;
  }

  /* --------------------------------------------------------- empty view -- */

  function setEmptyState(kind) {
    if (kind === 'hidden') {
      el.empty.hidden = true;
      return;
    }
    el.empty.hidden = false;
    if (kind === 'offline') {
      el.emptyTitle.textContent = 'Waiting for the alert service';
      el.emptyBody.innerHTML =
        'Nothing is answering on <code>localhost:8090</code> yet. Start Kafka, then run ' +
        '<code>alert-service</code> (for example <code>mvn spring-boot:run</code> in the ' +
        '<code>alert-service</code> module) and this page will connect on its own.';
    } else {
      el.emptyTitle.textContent = 'No delays reported yet';
      el.emptyBody.textContent =
        'Alerts show up here as soon as a route starts running more than about ' +
        '10 minutes late. A quiet feed means the buses are on time.';
    }
  }

  function refreshEmptyState() {
    if (el.feed.children.length > 0) {
      setEmptyState('hidden');
    } else {
      setEmptyState(state.backendDown ? 'offline' : 'quiet');
    }
  }

  /* ------------------------------------------------------------ summary -- */

  /**
   * The headline figures are now derived from /api/routes rather than from whatever
   * alerts happen to have arrived in this browser session — a page opened five minutes
   * ago and one opened five hours ago should report the same network, and the session
   * count could not do that. See renderRouteStats().
   */
  function recomputeSummary() { /* owned by the routes module */ }

  /* ------------------------------------------------------- alert cards -- */

  function buildCard(alert, isUpdate) {
    var node = el.tplAlert.content.firstElementChild.cloneNode(true);
    var level = levelOf(alert);
    var routeNo = alert.routeNo || alert.routeId || 'Unknown route';

    node.setAttribute('data-level', level);
    node.setAttribute('data-route', String(routeNo));
    if (alert.alertId) node.setAttribute('data-alert-id', String(alert.alertId));
    if (isUpdate) node.classList.add('is-update');

    node.querySelector('.route-no').textContent = String(routeNo);
    node.querySelector('.badge-text').textContent = LEVELS[level].label;

    var headline = alert.headline && String(alert.headline).trim()
      ? String(alert.headline)
      : 'Route ' + routeNo + ' is reporting a ' + LEVELS[level].label.toLowerCase() + ' delay.';
    node.querySelector('.headline').textContent = headline;

    var routeNameEl = node.querySelector('.route-name');
    if (alert.routeName) {
      routeNameEl.textContent = String(alert.routeName);
    } else {
      routeNameEl.hidden = true;
    }

    node.querySelector('.m-avg').textContent = minutesText(alert.avgDelaySeconds);
    node.querySelector('.m-max').textContent = minutesText(alert.maxDelaySeconds);
    node.querySelector('.m-buses').textContent = countText(alert.activeVehicles, 'bus', 'buses');

    var when = parseTime(alert.triggeredAt) || parseTime(alert.windowEnd);
    var timeEl = node.querySelector('.rel-time');
    timeEl.textContent = relativeTime(when);
    if (when !== null) {
      timeEl.setAttribute('datetime', isoOrEmpty(when));
      timeEl.setAttribute('title', absoluteTime(when));
      timeEl.setAttribute('data-ts', String(when));
    }

    var tag = node.querySelector('.update-tag');
    if (isUpdate) tag.hidden = false;

    return node;
  }

  function trimFeed() {
    while (el.feed.children.length > MAX_CARDS) {
      var last = el.feed.lastElementChild;
      var route = last.getAttribute('data-route');
      if (route && state.routeCards[route] === last) delete state.routeCards[route];
      el.feed.removeChild(last);
    }
  }

  /**
   * @param {Object} alert
   * @param {boolean} prepend  true for live events (newest on top)
   */
  function addAlert(alert, prepend) {
    if (!alert || typeof alert !== 'object') return;

    var id = alert.alertId != null ? String(alert.alertId) : null;
    if (id) {
      if (state.seenIds[id]) return;
      state.seenIds[id] = true;
    }

    var routeNo = String(alert.routeNo || alert.routeId || 'Unknown route');
    var isUpdate = prepend === true && !!state.routeCards[routeNo];

    var card = buildCard(alert, isUpdate);

    if (prepend && el.feed.firstElementChild) {
      el.feed.insertBefore(card, el.feed.firstElementChild);
    } else {
      el.feed.appendChild(card);
    }

    state.routeCards[routeNo] = card;
    state.sessionTotal++;

    // Keep the newest-known alert per route for the summary strip.
    var prev = state.latestByRoute[routeNo];
    var when = parseTime(alert.triggeredAt) || parseTime(alert.windowEnd) || 0;
    var prevWhen = prev ? (parseTime(prev.triggeredAt) || parseTime(prev.windowEnd) || 0) : -1;
    if (!prev || when >= prevWhen) state.latestByRoute[routeNo] = alert;

    trimFeed();
    recomputeSummary();
    refreshEmptyState();
  }

  /* --------------------------------------------------- relative clocks -- */

  function tickRelativeTimes() {
    var nodes = el.feed.querySelectorAll('.rel-time[data-ts]');
    for (var i = 0; i < nodes.length; i++) {
      var ts = parseInt(nodes[i].getAttribute('data-ts'), 10);
      if (!isNaN(ts)) nodes[i].textContent = relativeTime(ts);
    }
  }

  /* --------------------------------------------------------- recent load -- */

  function loadRecent() {
    return fetch(API.recent, { headers: { Accept: 'application/json' } })
      .then(function (res) {
        if (!res.ok) throw new Error('HTTP ' + res.status);
        return res.json();
      })
      .then(function (list) {
        state.backendDown = false;
        if (!Array.isArray(list)) return;
        // Server returns newest first; append in order so newest stays on top.
        for (var i = 0; i < list.length; i++) addAlert(list[i], false);
        el.feed.setAttribute('aria-busy', 'false');
        refreshEmptyState();
      })
      .catch(function () {
        state.backendDown = true;
        el.feed.setAttribute('aria-busy', 'false');
        refreshEmptyState();
      });
  }

  /* ---------------------------------------------------------------- SSE -- */

  function clearRetry() {
    if (state.retryTimer) {
      clearTimeout(state.retryTimer);
      state.retryTimer = null;
    }
  }

  function scheduleReconnect() {
    clearRetry();
    var delay = Math.min(BACKOFF_BASE_MS * Math.pow(2, state.retries), BACKOFF_MAX_MS);
    state.retries++;
    state.retryTimer = setTimeout(connectStream, delay);
  }

  function connectStream() {
    clearRetry();

    if (typeof window.EventSource !== 'function') {
      setConn('error');
      state.backendDown = true;
      refreshEmptyState();
      return;
    }

    if (state.source) {
      try { state.source.close(); } catch (e) { /* already closed */ }
      state.source = null;
    }

    setConn(state.retries === 0 ? 'connecting' : 'reconnecting');

    var src;
    try {
      src = new EventSource(API.stream);
    } catch (e) {
      setConn('error');
      scheduleReconnect();
      return;
    }
    state.source = src;

    src.addEventListener('open', function () {
      state.retries = 0;
      state.backendDown = false;
      state.loggedStreamError = false;
      setConn('live');
      refreshEmptyState();
    });

    src.addEventListener('alert', function (evt) {
      var alert;
      try {
        alert = JSON.parse(evt.data);
      } catch (e) {
        return; // malformed payload — ignore quietly
      }
      state.backendDown = false;
      setConn('live');
      addAlert(alert, true);
      maybeAnnounce(alert);
    });

    src.addEventListener('heartbeat', function () {
      state.backendDown = false;
      state.retries = 0;
      setConn('live');
    });

    src.addEventListener('error', function () {
      if (src.readyState === 2 /* CLOSED */) {
        // EventSource gave up — retry ourselves with capped backoff.
        setConn('error');
        state.backendDown = el.feed.children.length === 0;
        refreshEmptyState();
        scheduleReconnect();
      } else {
        // readyState CONNECTING — the browser is retrying on its own.
        setConn('reconnecting');
      }
      if (!state.loggedStreamError) {
        state.loggedStreamError = true; // log once, never spam
        if (window.console && console.info) {
          console.info('[transit-pulse] alert stream unavailable; retrying in the background.');
        }
      }
    });
  }

  /* ------------------------------------------------------ subscriptions -- */

  function showFormMsg(text, tone) {
    if (!text) {
      el.formMsg.hidden = true;
      el.formMsg.textContent = '';
      el.formMsg.removeAttribute('data-tone');
      return;
    }
    el.formMsg.hidden = false;
    el.formMsg.textContent = text;
    el.formMsg.setAttribute('data-tone', tone || 'ok');
  }

  function renderSubs(list) {
    el.subsList.textContent = '';
    if (!Array.isArray(list) || list.length === 0) {
      el.subsEmpty.hidden = false;
      el.subsEmpty.textContent = el.commuter.value.trim()
        ? 'No routes saved yet. Add one above to start getting alerts.'
        : 'Enter your name above to load your saved routes, or add your first one.';
      return;
    }
    el.subsEmpty.hidden = true;

    for (var i = 0; i < list.length; i++) {
      var sub = list[i];
      var node = el.tplSub.content.firstElementChild.cloneNode(true);
      var level = sub && sub.minimumLevel ? String(sub.minimumLevel).toUpperCase() : 'MINOR';

      node.setAttribute('data-id', sub && sub.id != null ? String(sub.id) : '');
      node.querySelector('.sub-route').textContent = 'Route ' + (sub && sub.routeNo ? sub.routeNo : '—');
      node.querySelector('.sub-level').textContent =
        'Alerts for ' + (LEVEL_WORDS[level] || String(level).toLowerCase());

      var btn = node.querySelector('.sub-del');
      btn.setAttribute('aria-label', 'Remove route ' + (sub && sub.routeNo ? sub.routeNo : ''));
      el.subsList.appendChild(node);
    }
  }

  function loadSubs(name) {
    var commuter = (name || '').trim();
    if (!commuter) {
      renderSubs([]);
      return Promise.resolve();
    }
    return fetch(API.subs + '?commuter=' + encodeURIComponent(commuter), {
      headers: { Accept: 'application/json' }
    })
      .then(function (res) {
        if (!res.ok) throw new Error('HTTP ' + res.status);
        return res.json();
      })
      .then(function (list) { renderSubs(list); })
      .catch(function () {
        el.subsList.textContent = '';
        el.subsEmpty.hidden = false;
        el.subsEmpty.textContent = 'Could not load your routes — the alert service is not reachable.';
      });
  }

  function submitSub(event) {
    event.preventDefault();

    var commuterName = el.commuter.value.trim();
    var routeNo = el.routeNo.value.trim();
    var minimumLevel = el.minimumLevel.value;

    el.commuter.removeAttribute('aria-invalid');
    el.routeNo.removeAttribute('aria-invalid');

    if (!commuterName) {
      el.commuter.setAttribute('aria-invalid', 'true');
      el.commuter.focus();
      showFormMsg('Please enter your name so we know whose routes these are.', 'err');
      return;
    }
    if (!routeNo) {
      el.routeNo.setAttribute('aria-invalid', 'true');
      el.routeNo.focus();
      showFormMsg('Please enter a route number, for example 21G.', 'err');
      return;
    }

    rememberCommuter(commuterName);
    el.submit.disabled = true;
    showFormMsg('Saving…', 'ok');

    fetch(API.subs, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: JSON.stringify({
        commuterName: commuterName,
        routeNo: routeNo,
        minimumLevel: minimumLevel
      })
    })
      .then(function (res) {
        if (!res.ok) throw new Error('HTTP ' + res.status);
        return res.json();
      })
      .then(function (created) {
        var label = created && created.routeNo ? created.routeNo : routeNo;
        showFormMsg('Route ' + label + ' added. You will be alerted on ' +
          (LEVEL_WORDS[minimumLevel] || 'delays') + '.', 'ok');
        el.routeNo.value = '';
        return loadSubs(commuterName);
      })
      .catch(function () {
        showFormMsg('Could not save that route. Is alert-service running on port 8090?', 'err');
      })
      .then(function () {
        el.submit.disabled = false;
      });
  }

  function deleteSub(event) {
    var btn = event.target.closest ? event.target.closest('.sub-del') : null;
    if (!btn) return;
    var item = btn.closest('.sub-item');
    if (!item) return;
    var id = item.getAttribute('data-id');
    if (!id) return;

    btn.disabled = true;
    fetch(API.subs + '/' + encodeURIComponent(id), { method: 'DELETE' })
      .then(function (res) {
        if (!res.ok && res.status !== 204) throw new Error('HTTP ' + res.status);
        item.parentNode.removeChild(item);
        if (el.subsList.children.length === 0) renderSubs([]);
        showFormMsg('Route removed.', 'ok');
      })
      .catch(function () {
        btn.disabled = false;
        showFormMsg('Could not remove that route. Please try again.', 'err');
      });
  }

  /* -------------------------------------------------------- localStorage -- */

  function rememberCommuter(name) {
    try { window.localStorage.setItem(LS_KEY, name); } catch (e) { /* private mode */ }
  }

  function recallCommuter() {
    try { return window.localStorage.getItem(LS_KEY) || ''; } catch (e) { return ''; }
  }

  /* ------------------------------------------------------------- history -- */
  /* Delay trends from route_delay_history, the Kafka Connect sink of
   * transit.route-delays.v1. Hand-drawn SVG rather than a charting library:
   * the page has no build step and no CDN access, and a line chart is about
   * 120 lines of geometry. */

  var HISTORY_API = {
    routes: '/api/history/routes',
    series: '/api/history/series'
  };

  var SERIES_COLOURS = [
    'var(--series-1)', 'var(--series-2)', 'var(--series-3)',
    'var(--series-4)', 'var(--series-5)', 'var(--series-6)'
  ];

  var MAX_SERIES = 6;
  var HISTORY_REFRESH_MS = 60000;
  var WINDOW_MS = 900000;

  var CHART = { w: 840, h: 300, l: 46, r: 14, t: 14, b: 28 };
  var SVG_NS = 'http://www.w3.org/2000/svg';

  var hist = {
    hours: 6,
    options: [],
    selected: [],
    series: [],
    frames: [],
    timer: null
  };

  var hel = {};

  function svgEl(name, attrs) {
    var node = document.createElementNS(SVG_NS, name);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) { node.setAttribute(k, attrs[k]); });
    }
    return node;
  }

  function colourFor(routeNo) {
    var i = hist.selected.indexOf(routeNo);
    return SERIES_COLOURS[(i < 0 ? 0 : i) % SERIES_COLOURS.length];
  }

  function pad2(n) { return (n < 10 ? '0' : '') + n; }

  function clockLabel(ms) {
    var d = new Date(ms);
    return pad2(d.getHours()) + ':' + pad2(d.getMinutes());
  }

  /* ---- data ---- */

  function loadRouteOptions() {
    return fetch(HISTORY_API.routes + '?hours=' + hist.hours, { headers: { Accept: 'application/json' } })
      .then(function (res) { return res.ok ? res.json() : []; })
      .then(function (list) {
        hist.options = Array.isArray(list) ? list : [];

        // Keep whatever the user picked that still has data; otherwise seed with
        // the most recently active few so the chart is never blank on first paint.
        var available = hist.options.map(function (o) { return o.routeNo; });
        var kept = hist.selected.filter(function (r) { return available.indexOf(r) >= 0; });
        hist.selected = kept.length ? kept : available.slice(0, 3);

        renderPicker();
      })
      .catch(function () { hist.options = []; renderPicker(); });
  }

  function loadSeries() {
    if (!hist.selected.length) {
      hist.series = [];
      renderChart();
      renderLegend();
      return Promise.resolve();
    }

    var url = HISTORY_API.series
      + '?routes=' + encodeURIComponent(hist.selected.join(','))
      + '&hours=' + hist.hours;

    return fetch(url, { headers: { Accept: 'application/json' } })
      .then(function (res) { return res.ok ? res.json() : []; })
      .then(function (list) {
        hist.series = Array.isArray(list) ? list : [];
        renderChart();
        renderLegend();
      })
      .catch(function () {
        hist.series = [];
        renderChart();
        renderLegend();
      });
  }

  function refreshHistory() {
    return loadRouteOptions().then(loadSeries);
  }

  /* ---- route chips ---- */

  function renderPicker() {
    hel.picker.textContent = '';

    if (!hist.options.length) {
      var note = document.createElement('p');
      note.className = 'panel-sub';
      note.textContent = 'No route history in this range yet.';
      hel.picker.appendChild(note);
      return;
    }

    hist.options.forEach(function (opt) {
      var on = hist.selected.indexOf(opt.routeNo) >= 0;

      var chip = document.createElement('button');
      chip.type = 'button';
      chip.className = 'route-chip';
      chip.setAttribute('aria-pressed', on ? 'true' : 'false');
      chip.dataset.route = opt.routeNo;
      if (opt.routeName) chip.title = opt.routeName;
      if (on) chip.style.setProperty('--chip-colour', colourFor(opt.routeNo));

      var dot = document.createElement('span');
      dot.className = 'chip-dot';
      chip.appendChild(dot);
      chip.appendChild(document.createTextNode(opt.routeNo));

      hel.picker.appendChild(chip);
    });
  }

  function toggleRoute(event) {
    var chip = event.target.closest('.route-chip');
    if (!chip || !chip.dataset.route) return;

    var route = chip.dataset.route;
    var at = hist.selected.indexOf(route);

    if (at >= 0) {
      hist.selected.splice(at, 1);
    } else {
      if (hist.selected.length >= MAX_SERIES) return;
      hist.selected.push(route);
    }

    renderPicker();
    loadSeries();
  }

  function setRange(event) {
    var btn = event.target.closest('.seg');
    if (!btn) return;

    hist.hours = parseInt(btn.dataset.hours, 10) || 6;

    Array.prototype.forEach.call(hel.rangeBtns, function (b) {
      var on = b === btn;
      b.classList.toggle('is-active', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });

    refreshHistory();
  }

  /* ---- chart ---- */

  function resetSvg() {
    hel.svg.textContent = '';
    var title = svgEl('title', { id: 'chart-title' });
    title.appendChild(document.createTextNode('Average bus delay over time, by route'));
    hel.svg.appendChild(title);
  }

  function chartEmpty(message) {
    resetSvg();
    hel.empty.textContent = message;
    hel.empty.hidden = false;
    hideTip();
  }

  function renderChart() {
    hist.frames = [];

    var withPoints = hist.series.filter(function (s) { return s.points && s.points.length; });

    if (!hist.selected.length) {
      chartEmpty('Pick a route above to see its delay trend.');
      return;
    }
    if (!withPoints.length) {
      chartEmpty('No delay windows recorded for these routes in the last '
        + hist.hours + ' hour' + (hist.hours === 1 ? '' : 's') + '.');
      return;
    }

    hel.empty.hidden = true;
    resetSvg();

    var minT = Infinity, maxT = -Infinity, maxY = 0;
    withPoints.forEach(function (s) {
      s.points.forEach(function (pt) {
        var t = Date.parse(pt.windowStart);
        if (isNaN(t)) return;
        if (t < minT) minT = t;
        if (t > maxT) maxT = t;
        var m = pt.avgDelaySeconds / 60;
        if (m > maxY) maxY = m;
      });
    });

    if (!isFinite(minT)) { chartEmpty('No plottable points in this range.'); return; }
    if (maxT === minT) { maxT = minT + WINDOW_MS; }        // one window: give it width
    maxY = Math.max(5, Math.ceil(maxY / 5) * 5);           // round up to a tidy 5-minute step

    var plotW = CHART.w - CHART.l - CHART.r;
    var plotH = CHART.h - CHART.t - CHART.b;

    function xOf(t) { return CHART.l + ((t - minT) / (maxT - minT)) * plotW; }
    function yOf(min) { return CHART.t + plotH - (min / maxY) * plotH; }

    // Horizontal gridlines and y labels, in minutes.
    var steps = 4;
    for (var g = 0; g <= steps; g++) {
      var val = (maxY / steps) * g;
      var y = yOf(val);

      hel.svg.appendChild(svgEl('line', {
        'class': 'chart-grid-line', x1: CHART.l, y1: y, x2: CHART.w - CHART.r, y2: y
      }));

      var lbl = svgEl('text', {
        'class': 'chart-axis-text', x: CHART.l - 8, y: y + 4, 'text-anchor': 'end'
      });
      lbl.appendChild(document.createTextNode(Math.round(val) + 'm'));
      hel.svg.appendChild(lbl);
    }

    // X labels at evenly spaced times.
    var xTicks = 5;
    for (var i = 0; i <= xTicks; i++) {
      var t = minT + ((maxT - minT) / xTicks) * i;
      var tx = xOf(t);
      var anchor = i === 0 ? 'start' : (i === xTicks ? 'end' : 'middle');

      var xl = svgEl('text', {
        'class': 'chart-axis-text', x: tx, y: CHART.h - 8, 'text-anchor': anchor
      });
      xl.appendChild(document.createTextNode(clockLabel(t)));
      hel.svg.appendChild(xl);
    }

    // One path per route.
    withPoints.forEach(function (s) {
      var colour = colourFor(s.routeNo);
      var d = '';
      var coords = [];

      var prevT = null;

      s.points.forEach(function (pt) {
        var t = Date.parse(pt.windowStart);
        if (isNaN(t)) return;
        var x = xOf(t);
        var y = yOf(pt.avgDelaySeconds / 60);

        // Start a fresh subpath when windows are not adjacent. Chennai's buses stop overnight, so
        // a 6-hour view can straddle a gap of hours; joining across it would draw a confident line
        // through a period when nothing was measured at all.
        var gap = prevT !== null && (t - prevT) > WINDOW_MS * 1.5;
        d += (d && !gap ? ' L' : 'M') + x.toFixed(1) + ' ' + y.toFixed(1);
        prevT = t;

        coords.push({ x: x, y: y, t: t, pt: pt });
      });

      if (!d) return;

      hel.svg.appendChild(svgEl('path', { 'class': 'chart-line', d: d, stroke: colour }));

      // Markers only while the series is sparse enough for them to read as
      // points rather than a thick smudge.
      if (coords.length <= 40) {
        coords.forEach(function (c) {
          hel.svg.appendChild(svgEl('circle', {
            'class': 'chart-dot', cx: c.x, cy: c.y, r: 2.6, fill: colour
          }));
        });
      }

      hist.frames.push({ routeNo: s.routeNo, colour: colour, coords: coords });
    });

    // Invisible capture layer for hover.
    var overlay = svgEl('rect', {
      x: CHART.l, y: CHART.t, width: plotW, height: plotH,
      fill: 'transparent', style: 'cursor:crosshair'
    });
    overlay.addEventListener('mousemove', onChartHover);
    overlay.addEventListener('mouseleave', hideTip);
    hel.svg.appendChild(overlay);
  }

  /* ---- hover tooltip ---- */

  function onChartHover(event) {
    if (!hist.frames.length) return;

    var rect = hel.svg.getBoundingClientRect();
    if (!rect.width) return;

    var scale = CHART.w / rect.width;
    var localX = (event.clientX - rect.left) * scale;

    // Snap to the nearest window on the densest series.
    var ref = hist.frames.reduce(function (a, b) {
      return b.coords.length > a.coords.length ? b : a;
    }, hist.frames[0]);

    var nearest = null;
    ref.coords.forEach(function (c) {
      var dist = Math.abs(c.x - localX);
      if (!nearest || dist < nearest.dist) nearest = { dist: dist, c: c };
    });
    if (!nearest) return;

    var targetT = nearest.c.t;

    var rows = [];
    hist.frames.forEach(function (f) {
      var hit = null;
      f.coords.forEach(function (c) {
        var dist = Math.abs(c.t - targetT);
        if (!hit || dist < hit.dist) hit = { dist: dist, c: c };
      });
      // Only report a route that genuinely has a window near this time, rather
      // than dragging a distant point into an unrelated column.
      if (hit && hit.dist <= WINDOW_MS / 2) {
        rows.push({ routeNo: f.routeNo, colour: f.colour, pt: hit.c.pt });
      }
    });

    if (!rows.length) { hideTip(); return; }

    var old = hel.svg.querySelector('.chart-hover-line');
    if (old) old.parentNode.removeChild(old);

    var hx = nearest.c.x;
    var line = svgEl('line', {
      'class': 'chart-hover-line',
      x1: hx, y1: CHART.t, x2: hx, y2: CHART.h - CHART.b
    });
    hel.svg.appendChild(line);

    showTip(rows, targetT, (hx / CHART.w) * rect.width);
  }

  function showTip(rows, timeMs, pxLeft) {
    hel.tip.textContent = '';

    var head = document.createElement('div');
    head.className = 'tip-time';
    head.textContent = clockLabel(timeMs) + '–' + clockLabel(timeMs + WINDOW_MS);
    hel.tip.appendChild(head);

    rows.forEach(function (r) {
      var row = document.createElement('div');
      row.className = 'tip-row';

      var dot = document.createElement('span');
      dot.className = 'tip-dot';
      dot.style.background = r.colour;

      var name = document.createElement('span');
      name.className = 'tip-route';
      name.textContent = r.routeNo;

      var val = document.createElement('span');
      val.className = 'tip-value';
      val.textContent = minutesText(r.pt.avgDelaySeconds) + ' avg';

      row.appendChild(dot);
      row.appendChild(name);
      row.appendChild(val);
      hel.tip.appendChild(row);
    });

    hel.tip.hidden = false;
    hel.tip.style.left = pxLeft + 'px';
    hel.tip.style.top = '-6px';
  }

  function hideTip() {
    if (!hel.tip) return;
    hel.tip.hidden = true;
    var line = hel.svg.querySelector('.chart-hover-line');
    if (line) line.parentNode.removeChild(line);
  }

  /* ---- legend ---- */

  function renderLegend() {
    hel.legend.textContent = '';

    hist.series.forEach(function (s) {
      if (!s.points || !s.points.length) return;

      var li = document.createElement('li');
      li.className = 'legend-item';

      var sw = document.createElement('span');
      sw.className = 'legend-swatch';
      sw.style.background = colourFor(s.routeNo);

      var route = document.createElement('span');
      route.className = 'legend-route';
      route.textContent = s.routeNo;

      var stat = document.createElement('span');
      stat.className = 'legend-stat';
      stat.textContent = 'avg ' + minutesText(s.avgDelaySeconds)
        + ' · peak ' + minutesText(s.peakDelaySeconds)
        + ' · ' + s.points.length + ' window' + (s.points.length === 1 ? '' : 's');

      li.appendChild(sw);
      li.appendChild(route);
      li.appendChild(stat);
      hel.legend.appendChild(li);
    });
  }

  /* ---- wiring ---- */

  function initHistory() {
    hel.panel = document.getElementById('history-panel');
    if (!hel.panel) return;

    hel.picker = document.getElementById('route-picker');
    hel.svg = document.getElementById('chart');
    hel.tip = document.getElementById('chart-tip');
    hel.empty = document.getElementById('chart-empty');
    hel.legend = document.getElementById('legend');
    hel.rangeBtns = hel.panel.querySelectorAll('.seg');

    hel.picker.addEventListener('click', toggleRoute);
    hel.panel.querySelector('.segmented').addEventListener('click', setRange);

    // The tooltip is positioned in CSS pixels against an SVG that scales, so a
    // resize invalidates it. Cheaper to dismiss than to recompute.
    window.addEventListener('resize', hideTip);

    refreshHistory();
    hist.timer = setInterval(refreshHistory, HISTORY_REFRESH_MS);
  }

  /* ------------------------------------------------------------ splash -- */

  var SPLASH_MS = 2400;
  var SPLASH_KEY = 'transitpulse.splashSeen';

  function dismissSplash(el) {
    if (!el || el.classList.contains('is-done')) return;
    el.classList.add('is-done');
    try { window.sessionStorage.setItem(SPLASH_KEY, '1'); } catch (e) { /* private mode */ }
    setTimeout(function () { if (el.parentNode) el.parentNode.removeChild(el); }, 500);
  }

  function initSplash() {
    var el = document.getElementById('splash');
    if (!el) return;

    // Once per session, not per reload — an animation you cannot skip past on every
    // refresh stops being a welcome and becomes an obstacle.
    var seen = false;
    try { seen = window.sessionStorage.getItem(SPLASH_KEY) === '1'; } catch (e) { seen = false; }
    if (seen) {
      if (el.parentNode) el.parentNode.removeChild(el);
      return;
    }

    var timer = setTimeout(function () { dismissSplash(el); }, SPLASH_MS);
    function skip() { clearTimeout(timer); dismissSplash(el); }

    document.getElementById('splash-skip').addEventListener('click', skip);
    el.addEventListener('click', skip);
    document.addEventListener('keydown', function onKey(e) {
      if (e.key === 'Escape' || e.key === 'Enter' || e.key === ' ') {
        document.removeEventListener('keydown', onKey);
        skip();
      }
    });
  }

  /* ------------------------------------------------------------ toasts -- */

  function toast(message, kind) {
    var host = document.getElementById('toasts');
    if (!host) return;

    var node = document.createElement('div');
    node.className = 'toast toast-' + (kind || 'info');

    var dot = document.createElement('span');
    dot.className = 'toast-dot';
    node.appendChild(dot);

    var span = document.createElement('span');
    span.textContent = message;
    node.appendChild(span);

    host.appendChild(node);
    setTimeout(function () {
      if (node.parentNode) node.parentNode.removeChild(node);
    }, 4000);
  }

  /* ------------------------------------------------------------ mascot -- */

  var MASCOT_MS = 5000;
  var MASCOT_COOLDOWN_MS = 12000;   // a burst of alerts must not strobe the panel
  var mascot = { timer: null, hideTimer: null, lastShown: 0 };

  function showMascot(tag, title, body, level, force) {
    var pop = document.getElementById('mascot-pop');
    if (!pop) return;

    var now = Date.now();
    if (!force && now - mascot.lastShown < MASCOT_COOLDOWN_MS) return;
    mascot.lastShown = now;

    clearTimeout(mascot.timer);
    clearTimeout(mascot.hideTimer);

    document.getElementById('mascot-tag').textContent = tag;
    document.getElementById('mascot-title').textContent = title;
    document.getElementById('mascot-body').textContent = body || '';
    if (level) { pop.setAttribute('data-level', level); } else { pop.removeAttribute('data-level'); }

    // Re-trigger the entry and countdown animations on a repeat show.
    pop.classList.remove('is-leaving');
    pop.hidden = true;
    void pop.offsetWidth;
    pop.hidden = false;
    pop.setAttribute('aria-hidden', 'false');

    mascot.timer = setTimeout(hideMascot, MASCOT_MS);
  }

  function hideMascot() {
    var pop = document.getElementById('mascot-pop');
    if (!pop || pop.hidden) return;
    clearTimeout(mascot.timer);

    if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
      pop.hidden = true;
      pop.setAttribute('aria-hidden', 'true');
      return;
    }
    pop.classList.add('is-leaving');
    mascot.hideTimer = setTimeout(function () {
      pop.hidden = true;
      pop.setAttribute('aria-hidden', 'true');
      pop.classList.remove('is-leaving');
    }, 300);
  }

  /** Worth interrupting someone for: a route that has actually gone bad. */
  function maybeAnnounce(alert) {
    var level = levelOf(alert);
    if (level !== 'MODERATE' && level !== 'SEVERE') return;

    var routeNo = alert.routeNo || alert.routeId || 'A route';
    var mins = minutesValue(alert.avgDelaySeconds);
    showMascot(
      LEVELS[level].label + ' delay',
      routeNo + ' is running late',
      (mins === null ? 'Delay reported' : 'About ' + Math.round(mins) + ' min behind schedule')
        + (alert.routeName ? ' · ' + alert.routeName : ''),
      level);
  }

  /* ----------------------------------------------------------- confirm -- */

  var confirmResolve = null;
  var lastFocus = null;

  function confirmAction(title, body, okLabel) {
    var scrim = document.getElementById('confirm-scrim');
    document.getElementById('confirm-title').textContent = title;
    document.getElementById('confirm-body').textContent = body;
    document.getElementById('confirm-ok').textContent = okLabel || 'Confirm';

    lastFocus = document.activeElement;
    scrim.hidden = false;
    document.getElementById('confirm-ok').focus();

    return new Promise(function (resolve) { confirmResolve = resolve; });
  }

  function closeConfirm(answer) {
    document.getElementById('confirm-scrim').hidden = true;
    if (lastFocus && lastFocus.focus) lastFocus.focus();
    if (confirmResolve) { confirmResolve(answer); confirmResolve = null; }
  }

  /* ------------------------------------------------------- route cards -- */

  var ROUTES_API = '/api/routes';
  var ROUTES_REFRESH_MS = 20000;

  var routes = {
    rows: [],
    sources: {},
    view: [],
    query: '',
    filter: 'all',
    sort: 'delay-desc',
    loading: true,
    error: null,
    busy: Object.create(null),
    justAdded: null,
    justAddedAt: 0,
    timer: null
  };

  var rel = {};

  function routeLabel(row) { return row.routeNo || ('Route ' + row.routeId); }

  function delayParts(minutes) {
    if (minutes === null || minutes === undefined) return null;
    if (minutes < 0) return { value: String(Math.abs(minutes)), unit: 'min early' };
    if (minutes === 0) return { value: '0', unit: 'on time' };
    return { value: String(minutes), unit: 'min late' };
  }

  function seenText(iso) {
    if (!iso) return null;
    var t = Date.parse(iso);
    if (isNaN(t)) return null;
    var secs = Math.round((Date.now() - t) / 1000);
    if (secs < 90) return 'now';
    if (secs < 3600) return Math.floor(secs / 60) + 'm';
    if (secs < 86400) return Math.floor(secs / 3600) + 'h';
    return Math.floor(secs / 86400) + 'd';
  }

  function loadRoutes() {
    routes.loading = true;
    routes.error = null;
    renderRoutes();

    return fetch(ROUTES_API, { headers: { Accept: 'application/json' } })
      .then(function (res) {
        if (!res.ok) throw new Error('The server returned ' + res.status + ' ' + res.statusText);
        return res.json();
      })
      .then(function (data) {
        routes.rows = Array.isArray(data.routes) ? data.routes : [];
        routes.sources = data.sources || {};
        routes.loading = false;
        renderRoutes();
      })
      .catch(function (err) {
        routes.loading = false;
        routes.error = err.message || 'Could not reach the server.';
        renderRoutes();
      });
  }

  function routeMatches(row) {
    var q = routes.query.trim().toLowerCase();
    if (q) {
      var hit = (row.routeNo || '').toLowerCase().indexOf(q) >= 0
             || (row.routeName || '').toLowerCase().indexOf(q) >= 0
             || String(row.routeId).indexOf(q) >= 0;
      if (!hit) return false;
    }
    var mins = row.avgDelayMinutes;
    var hasData = mins !== null && mins !== undefined;

    switch (routes.filter) {
      case 'delayed': return row.delayLevel === 'MODERATE' || row.delayLevel === 'SEVERE';
      case 'ontime':  return hasData && (row.delayLevel === 'ON_TIME' || row.delayLevel === 'MINOR');
      case 'nodata':  return !hasData;
      default:        return true;
    }
  }

  function compareRoutes(a, b) {
    var da = a.avgDelayMinutes, db = b.avgDelayMinutes;
    var am = da === null || da === undefined;
    var bm = db === null || db === undefined;
    var byName = function () {
      return String(routeLabel(a)).localeCompare(String(routeLabel(b)), undefined, { numeric: true });
    };

    switch (routes.sort) {
      case 'delay-desc':
        // A route with no reading is not a punctual route: unknowns sort last either way.
        if (am && bm) return byName();
        if (am) return 1;
        if (bm) return -1;
        return db - da || byName();
      case 'delay-asc':
        if (am && bm) return byName();
        if (am) return 1;
        if (bm) return -1;
        return da - db || byName();
      case 'buses-desc':  return (b.activeVehicles || 0) - (a.activeVehicles || 0) || byName();
      case 'alerts-desc': return (b.alertCount || 0) - (a.alertCount || 0) || byName();
      default:            return byName();
    }
  }

  function renderRouteStats() {
    if (routes.loading || routes.error) {
      ['statRoutes', 'statLive', 'statDelayed', 'statWorst'].forEach(function (k) {
        if (rel[k]) rel[k].textContent = '—';
      });
      return;
    }

    var live = 0, delayed = 0, worst = null;
    routes.rows.forEach(function (r) {
      var m = r.avgDelayMinutes;
      if (m !== null && m !== undefined) {
        live++;
        if (worst === null || m > worst) worst = m;
      }
      if (r.delayLevel === 'MODERATE' || r.delayLevel === 'SEVERE') delayed++;
    });

    rel.statRoutes.textContent = String(routes.rows.length);
    rel.statLive.textContent = String(live);
    rel.statDelayed.textContent = String(delayed);
    rel.statWorst.textContent = worst === null ? '—' : (worst + ' min');
  }

  function renderRoutes() {
    routes.view = routes.rows.filter(routeMatches).sort(compareRoutes);
    renderRouteStats();

    var showGrid = !routes.loading && !routes.error && routes.view.length > 0;
    var showEmpty = !routes.loading && !routes.error && routes.rows.length === 0;
    var showNone = !routes.loading && !routes.error && routes.rows.length > 0 && routes.view.length === 0;

    rel.loading.hidden = !routes.loading;
    rel.error.hidden = !routes.error;
    rel.emptyState.hidden = !showEmpty;
    rel.noresults.hidden = !showNone;
    rel.grid.hidden = !showGrid;

    if (routes.error) rel.errorDetail.textContent = routes.error;

    if (showNone) {
      rel.noresultsBody.textContent = routes.query.trim()
        ? 'Nothing matches “' + routes.query.trim() + '” with the current filter.'
        : 'No routes match the current filter.';
    }

    if (routes.loading) {
      rel.count.textContent = 'Loading routes…';
    } else if (routes.error) {
      rel.count.textContent = '';
    } else if (routes.view.length === routes.rows.length) {
      rel.count.textContent = routes.rows.length + (routes.rows.length === 1 ? ' route' : ' routes');
    } else {
      rel.count.textContent = routes.view.length + ' of ' + routes.rows.length + ' routes';
    }

    if (showGrid) renderRouteGrid();
  }

  function renderRouteGrid() {
    var frag = document.createDocumentFragment();
    var newCard = null;

    routes.view.forEach(function (row) {
      var node = rel.tpl.content.firstElementChild.cloneNode(true);
      node.dataset.routeId = row.routeId;
      if (row.delayLevel) node.setAttribute('data-level', row.delayLevel);

      var label = routeLabel(row);
      var lvl = LEVELS[row.delayLevel] ? LEVELS[row.delayLevel].label : 'No data';
      node.setAttribute('aria-label', label + ' — ' + lvl + '. Press Enter for the alert feed.');

      var pill = node.querySelector('.rc-pill');
      pill.textContent = lvl;
      if (row.delayLevel) pill.setAttribute('data-level', row.delayLevel);

      var parts = delayParts(row.avgDelayMinutes);
      var val = node.querySelector('.rc-delay-value');
      var unit = node.querySelector('.rc-delay-unit');
      if (parts) {
        val.textContent = parts.value;
        unit.textContent = parts.unit;
      } else {
        val.textContent = 'No data';
        val.classList.add('is-missing');
        unit.textContent = 'this hour';
      }

      var name = node.querySelector('.rc-name');
      if (row.routeName) {
        name.textContent = row.routeName;
        name.title = row.routeName;
      } else {
        name.textContent = 'Name not published yet';
        name.classList.add('is-missing');
      }

      node.querySelector('.rc-no').textContent = label;

      // One compact meta line rather than a stats grid — the reference card carries a
      // single supporting line under the title, and the detail is a click away anyway.
      var bits = [];
      bits.push(row.activeVehicles === null || row.activeVehicles === undefined
        ? 'no buses' : countText(row.activeVehicles, 'bus', 'buses'));
      if (row.alertCount) bits.push(countText(row.alertCount, 'alert', 'alerts'));
      var seenAt = seenText(row.lastWindow);
      // Bare "13m" rather than "seen 13m ago": the line is one card wide and was
      // being ellipsised, which loses the number — the only part that matters.
      if (seenAt) bits.push(seenAt);
      var meta = node.querySelector('.rc-meta');
      meta.textContent = bits.join(' · ');
      meta.title = meta.textContent;

      if (row.watched) node.querySelector('.rc-watching').hidden = false;

      var remove = node.querySelector('.rc-remove');
      if (row.watched) {
        remove.hidden = false;
        if (routes.busy[row.routeId]) remove.disabled = true;
      }

      // Announce a route added in the last few seconds, once.
      if (routes.justAdded && String(row.routeId) === String(routes.justAdded)
          && Date.now() - routes.justAddedAt < 12000) {
        node.classList.add('is-new');
        var flag = document.createElement('span');
        flag.className = 'rc-new-flag';
        flag.textContent = 'New';
        node.appendChild(flag);
        newCard = node;
      }

      frag.appendChild(node);
    });

    rel.grid.textContent = '';
    rel.grid.appendChild(frag);

    if (newCard) {
      // The grid re-sorts constantly, so put the new card in front of the user
      // rather than expecting them to hunt for it.
      newCard.scrollIntoView({ block: 'center', behavior: 'smooth' });
      newCard.focus({ preventScroll: true });
      setTimeout(function () {
        newCard.classList.remove('is-new');
        var f = newCard.querySelector('.rc-new-flag');
        if (f) f.remove();
      }, 6000);
      routes.justAdded = null;
    }
  }

  function stopWatching(routeId) {
    var row = routes.rows.filter(function (r) { return String(r.routeId) === String(routeId); })[0];
    if (!row || routes.busy[routeId]) return;

    var label = routeLabel(row);

    confirmAction(
      'Stop watching ' + label + '?',
      'Transit Pulse will stop fetching this route from MTC. Delay data already collected is kept, '
        + 'but no new readings will arrive until you add it again.',
      'Stop watching'
    ).then(function (ok) {
      if (!ok) return;

      routes.busy[routeId] = true;
      renderRoutes();

      fetch('/api/routes/' + encodeURIComponent(routeId) + '/watch', { method: 'DELETE' })
        .then(function (res) {
          if (!res.ok) throw new Error('The server returned ' + res.status);
          toast(label + ' is no longer being watched.', 'ok');
          delete routes.busy[routeId];
          return loadRoutes();
        })
        .catch(function (err) {
          delete routes.busy[routeId];
          toast('Could not stop ' + label + '. ' + (err.message || ''), 'error');
          renderRoutes();
        });
    });
  }

  /* --------------------------------------------------- add-route modal -- */

  function openAddModal() {
    lastFocus = document.activeElement;
    rel.addError.hidden = true;
    rel.addInput.value = '';
    rel.addScrim.hidden = false;
    rel.addInput.focus();
  }

  function closeAddModal() {
    rel.addScrim.hidden = true;
    if (lastFocus && lastFocus.focus) lastFocus.focus();
  }

  function submitAddRoute(event) {
    event.preventDefault();

    var raw = rel.addInput.value.trim();
    rel.addError.hidden = true;

    if (!raw) { return addError('Enter a route ID.'); }
    if (!/^\d+$/.test(raw)) { return addError('A route ID is digits only, like 32739.'); }

    var id = raw;
    var already = routes.rows.filter(function (r) { return String(r.routeId) === id && r.watched; })[0];
    if (already) { return addError(routeLabel(already) + ' is already being watched.'); }

    rel.addSubmit.disabled = true;
    rel.addSubmit.textContent = 'Starting…';

    fetch('/api/routes/' + encodeURIComponent(id) + '/watch', { method: 'POST' })
      .then(function (res) {
        if (!res.ok) {
          return res.json().catch(function () { return {}; }).then(function (body) {
            throw new Error(body.error || ('The server returned ' + res.status));
          });
        }
        closeAddModal();
        routes.justAdded = id;
        routes.justAddedAt = Date.now();
        toast('Route ' + id + ' added — polling starts within 30 seconds.', 'ok');
        showMascot('Route added', 'Now watching route ' + id,
                   'First delay reading arrives within 30 seconds.', null, true);
        return loadRoutes();
      })
      .catch(function (err) { addError(err.message || 'Could not add that route.'); })
      .then(function () {
        rel.addSubmit.disabled = false;
        rel.addSubmit.textContent = 'Start watching';
      });
  }

  function addError(message) {
    rel.addError.textContent = message;
    rel.addError.hidden = false;
    rel.addInput.focus();
  }

  /* ---------------------------------------------------------- pipeline -- */
  /* An animated Kafka architecture diagram: producers on the left, the broker and
   * its partitions in the middle, consumers on the right — the classic layout.
   *
   * What makes it worth having rather than a drawing: the partition a packet flies
   * into is computed with Kafka's own partitioner (murmur2 of the key, modulo the
   * partition count), and the packet volume comes from real end-offset deltas polled
   * from the broker. So when route 32739 lands in partition 3 on screen, that is
   * genuinely where the broker put it — and the bar for partition 3 is the one that
   * is non-empty. See verifyPartitioner(), which checks exactly that. */

  var PIPELINE_API = '/api/pipeline';
  var PIPELINE_REFRESH_MS = 4000;
  var pipelineTimer = null;
  var SVG_NS_HTML = 'http://www.w3.org/2000/svg';

  /* Kafka's DefaultPartitioner is murmur2(keyBytes), forced positive, modulo the
   * partition count. Ported from org.apache.kafka.common.utils.Utils so the diagram
   * can say which partition a key belongs to without asking the broker. */
  function murmur2(bytes) {
    var length = bytes.length;
    var seed = 0x9747b28c;
    var m = 0x5bd1e995;
    var r = 24;

    var h = (seed ^ length) | 0;
    var len4 = length & ~3;

    for (var i = 0; i < len4; i += 4) {
      var k = (bytes[i] & 0xff) | ((bytes[i + 1] & 0xff) << 8)
            | ((bytes[i + 2] & 0xff) << 16) | ((bytes[i + 3] & 0xff) << 24);
      k = Math.imul(k, m) | 0;
      k ^= k >>> r;
      k = Math.imul(k, m) | 0;
      h = Math.imul(h, m) | 0;
      h = (h ^ k) | 0;
    }

    var rem = length - len4;
    if (rem === 3) {
      h ^= (bytes[len4 + 2] & 0xff) << 16;
      h ^= (bytes[len4 + 1] & 0xff) << 8;
      h ^= (bytes[len4] & 0xff);
      h = Math.imul(h, m) | 0;
    } else if (rem === 2) {
      h ^= (bytes[len4 + 1] & 0xff) << 8;
      h ^= (bytes[len4] & 0xff);
      h = Math.imul(h, m) | 0;
    } else if (rem === 1) {
      h ^= (bytes[len4] & 0xff);
      h = Math.imul(h, m) | 0;
    }

    h ^= h >>> 13;
    h = Math.imul(h, m) | 0;
    h ^= h >>> 15;
    return h;
  }

  function partitionFor(key, partitionCount) {
    var bytes = [];
    for (var i = 0; i < key.length; i++) bytes.push(key.charCodeAt(i) & 0xff);
    // toPositive is a plain sign-bit mask, not Math.abs.
    return ((murmur2(bytes) & 0x7fffffff)) % partitionCount;
  }

  /* Geometry. One coordinate space, scaled by the SVG viewBox. */
  var VZ = {
    w: 1120, h: 430,
    prodX: 26, prodW: 152,
    clusterX: 316, clusterW: 452,
    consX: 906, consW: 190
  };

  /* The three topics worth drawing, in pipeline order. */
  var VZ_TOPICS = [
    { topic: 'transit.stop-arrivals.v1', short: 'stop-arrivals', key: 'vehicleId' },
    { topic: 'transit.route-delays.v1',  short: 'route-delays',  key: 'routeId' },
    { topic: 'transit.delay-alerts.v1',  short: 'delay-alerts',  key: 'routeId' }
  ];

  var viz = {
    svg: null,
    paths: {},          // named SVG paths particles travel along
    cells: {},          // "topic|partition" -> rect element
    particles: [],
    prev: {},           // topic -> [end offsets], for delta detection
    raf: null,
    built: false,
    lastCaption: ''
  };

  function svgNode(name, attrs) {
    var n = document.createElementNS(SVG_NS_HTML, name);
    if (attrs) Object.keys(attrs).forEach(function (k) { n.setAttribute(k, attrs[k]); });
    return n;
  }

  function svgText(x, y, str, cls, anchor) {
    var t = svgNode('text', { x: x, y: y, 'class': cls || 'vz-label' });
    if (anchor) t.setAttribute('text-anchor', anchor);
    t.appendChild(document.createTextNode(str));
    return t;
  }

  function boxNode(x, y, w, h, cls) {
    return svgNode('rect', { x: x, y: y, width: w, height: h, rx: 10, 'class': cls });
  }

  /** A smooth S-curve, like the fan-in/fan-out lines in the Confluent diagram. */
  function curve(x1, y1, x2, y2) {
    var dx = Math.max(40, (x2 - x1) * 0.5);
    return 'M' + x1 + ' ' + y1 + ' C' + (x1 + dx) + ' ' + y1 + ' ' + (x2 - dx) + ' ' + y2 + ' ' + x2 + ' ' + y2;
  }

  function addPath(g, id, d, cls) {
    var p = svgNode('path', { d: d, 'class': cls || 'vz-wire' });
    g.appendChild(p);
    viz.paths[id] = p;
    return p;
  }

  /* ---- build the static diagram once ---- */

  function buildDiagram(data) {
    var host = document.getElementById('pipeline');
    host.textContent = '';
    viz.paths = {};
    viz.cells = {};
    viz.particles = [];

    var svg = svgNode('svg', {
      viewBox: '0 0 ' + VZ.w + ' ' + VZ.h,
      'class': 'vz',
      preserveAspectRatio: 'xMidYMid meet',
      role: 'img',
      'aria-label': 'Kafka architecture: producers write to partitioned topics, consumers read from them.'
    });
    viz.svg = svg;

    var wires = svgNode('g', { 'class': 'vz-wires' });
    var nodes = svgNode('g');
    var fx = svgNode('g', { 'class': 'vz-fx' });
    svg.appendChild(wires); svg.appendChild(nodes); svg.appendChild(fx);
    viz.fx = fx;

    /* ---- column headings ---- */
    nodes.appendChild(svgText(VZ.prodX + VZ.prodW / 2, 22, 'PRODUCERS', 'vz-col', 'middle'));
    nodes.appendChild(svgText(VZ.clusterX + VZ.clusterW / 2, 22, 'KAFKA CLUSTER', 'vz-col', 'middle'));
    nodes.appendChild(svgText(VZ.consX + VZ.consW / 2, 22, 'CONSUMERS', 'vz-col', 'middle'));

    /* ---- producers ---- */
    var prods = [
      { y: 74,  title: 'MTC ITS API', sub: 'polled every 30s' },
      { y: 176, title: 'ingest-service', sub: 'produces Avro records' }
    ];
    prods.forEach(function (p, i) {
      nodes.appendChild(boxNode(VZ.prodX, p.y, VZ.prodW, 58, 'vz-box vz-box-prod'));
      nodes.appendChild(svgText(VZ.prodX + 14, p.y + 25, p.title, 'vz-title'));
      nodes.appendChild(svgText(VZ.prodX + 14, p.y + 42, p.sub, 'vz-sub'));
      p.cx = VZ.prodX + VZ.prodW;
      p.cy = p.y + 29;
    });
    // API feeds the producer.
    addPath(wires, 'api-ingest', curve(prods[0].cx, prods[0].cy, VZ.prodX + 40, prods[1].y), 'vz-wire vz-wire-soft');

    /* ---- cluster shell ---- */
    var clusterTop = 40, clusterH = VZ.h - 78;
    nodes.appendChild(svgNode('rect', {
      x: VZ.clusterX, y: clusterTop, width: VZ.clusterW, height: clusterH,
      rx: 14, 'class': 'vz-cluster'
    }));

    /* ---- topic lanes with real partition cells ---- */
    var laneH = 96;
    var laneGap = 14;
    var laneY0 = clusterTop + 22;

    VZ_TOPICS.forEach(function (spec, li) {
      var t = (data.topics || []).filter(function (x) { return x.topic === spec.topic; })[0];
      var parts = t && t.available ? t.partitions : [];
      var y = laneY0 + li * (laneH + laneGap);

      nodes.appendChild(svgNode('rect', {
        x: VZ.clusterX + 16, y: y, width: VZ.clusterW - 32, height: laneH,
        rx: 10, 'class': 'vz-lane'
      }));
      nodes.appendChild(svgText(VZ.clusterX + 28, y + 20, spec.short, 'vz-topic'));
      nodes.appendChild(svgText(VZ.clusterX + VZ.clusterW - 28, y + 20,
        'key: ' + spec.key, 'vz-key', 'end'));

      var n = parts.length || 6;
      var padX = 28;
      var innerW = VZ.clusterW - 32 - padX * 2;
      var cellGap = 6;
      var cellW = (innerW - cellGap * (n - 1)) / n;
      var cellY = y + 32;
      var cellH = 46;

      var max = 0;
      parts.forEach(function (p) { if (p.endOffset > max) max = p.endOffset; });

      for (var i = 0; i < n; i++) {
        var p = parts[i];
        var x = VZ.clusterX + 16 + padX + i * (cellW + cellGap);
        var empty = !p || p.endOffset === 0;

        var cell = svgNode('rect', {
          x: x, y: cellY, width: cellW, height: cellH, rx: 7,
          'class': 'vz-part' + (empty ? ' is-empty' : '')
        });
        nodes.appendChild(cell);

        // Fill proportional to this partition's share — the log "filling up".
        if (!empty && max > 0) {
          var fh = Math.max(4, (p.endOffset / max) * (cellH - 8));
          nodes.appendChild(svgNode('rect', {
            x: x + 3, y: cellY + cellH - 4 - fh, width: cellW - 6, height: fh,
            rx: 4, 'class': 'vz-part-fill'
          }));
        }

        nodes.appendChild(svgText(x + cellW / 2, cellY + 17, 'P' + i, 'vz-pnum', 'middle'));
        nodes.appendChild(svgText(x + cellW / 2, cellY + cellH + 14,
          p ? shortNum(p.endOffset) : '—', 'vz-pcount', 'middle'));

        viz.cells[spec.topic + '|' + i] = { x: x + cellW / 2, y: cellY + cellH / 2, el: cell };
      }

      spec._y = y;
      spec._midY = cellY + cellH / 2;
      spec._n = n;
    });

    /* ---- consumers ---- */
    var cons = [
      { y: 74,  title: 'delay-processor', sub: 'Kafka Streams', from: 'transit.stop-arrivals.v1' },
      { y: 190, title: 'alert-service',   sub: 'group: alert-service', from: 'transit.delay-alerts.v1' },
      { y: 300, title: 'Kafka Connect',   sub: '→ PostgreSQL', from: 'transit.route-delays.v1' }
    ];
    cons.forEach(function (c, i) {
      nodes.appendChild(boxNode(VZ.consX, c.y, VZ.consW, 58, 'vz-box vz-box-cons'));
      nodes.appendChild(svgText(VZ.consX + 14, c.y + 25, c.title, 'vz-title'));
      nodes.appendChild(svgText(VZ.consX + 14, c.y + 42, c.sub, 'vz-sub'));
      c.cy = c.y + 29;
    });

    /* ---- wires: producer → each partition, partition → consumer ---- */
    var edgeOutX = VZ.prodX + VZ.prodW;
    var produceY = prods[1].cy;

    VZ_TOPICS.forEach(function (spec, li) {
      for (var i = 0; i < spec._n; i++) {
        var cell = viz.cells[spec.topic + '|' + i];
        if (!cell) continue;
        // Only stop-arrivals is written by ingest-service; the other two are written
        // by delay-processor, so their inbound wire starts from the consumer column.
        if (li === 0) {
          addPath(wires, 'in|' + spec.topic + '|' + i,
            curve(edgeOutX, produceY, cell.x, cell.y), 'vz-wire');
        }
      }
    });

    // stop-arrivals → delay-processor
    addPath(wires, 'out|transit.stop-arrivals.v1',
      curve(VZ.clusterX + VZ.clusterW, VZ_TOPICS[0]._midY, VZ.consX, cons[0].cy), 'vz-wire');

    // delay-processor writes back into the cluster (route-delays + delay-alerts)
    addPath(wires, 'in|transit.route-delays.v1',
      curve(VZ.consX, cons[0].cy + 20, VZ.clusterX + VZ.clusterW, VZ_TOPICS[1]._midY), 'vz-wire vz-wire-back');
    addPath(wires, 'in|transit.delay-alerts.v1',
      curve(VZ.consX, cons[0].cy + 20, VZ.clusterX + VZ.clusterW, VZ_TOPICS[2]._midY), 'vz-wire vz-wire-back');

    // delay-alerts → alert-service, route-delays → Connect
    addPath(wires, 'out|transit.delay-alerts.v1',
      curve(VZ.clusterX + VZ.clusterW, VZ_TOPICS[2]._midY, VZ.consX, cons[1].cy), 'vz-wire');
    addPath(wires, 'out|transit.route-delays.v1',
      curve(VZ.clusterX + VZ.clusterW, VZ_TOPICS[1]._midY, VZ.consX, cons[2].cy), 'vz-wire');

    host.appendChild(svg);

    var cap = elWith('div', 'vz-caption');
    cap.id = 'vz-caption';
    host.appendChild(cap);

    viz.built = true;
  }

  function shortNum(n) {
    if (n === null || n === undefined) return '—';
    if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M';
    if (n >= 1000) return (n / 1000).toFixed(1) + 'k';
    return String(n);
  }

  /* ---- particles ---- */

  var MAX_PARTICLES = 140;

  function emit(pathId, count, kind) {
    var path = viz.paths[pathId];
    if (!path) return;
    // Browsers pause requestAnimationFrame for hidden tabs, so nothing would advance
    // or retire these — they would just pile up until the tab is looked at again.
    if (document.hidden) return;
    if (viz.particles.length >= MAX_PARTICLES) return;

    var len = path.getTotalLength();
    if (!len) return;

    for (var i = 0; i < count; i++) {
      viz.particles.push({
        path: path,
        len: len,
        t: -(i * 0.12),                       // stagger so they read as a stream
        speed: 0.006 + Math.random() * 0.003,
        kind: kind || 'write'
      });
    }
  }

  function tick() {
    if (!viz.svg) return;

    var keep = [];
    for (var i = 0; i < viz.particles.length; i++) {
      var p = viz.particles[i];
      p.t += p.speed;
      if (p.t >= 1) {
        if (p.dot && p.dot.parentNode) p.dot.parentNode.removeChild(p.dot);
        continue;
      }
      if (p.t < 0) { keep.push(p); continue; }

      if (!p.dot) {
        p.dot = svgNode('circle', { r: p.kind === 'read' ? 3 : 3.4, 'class': 'vz-packet vz-packet-' + p.kind });
        viz.fx.appendChild(p.dot);
      }
      var pt = p.path.getPointAtLength(p.t * p.len);
      p.dot.setAttribute('cx', pt.x);
      p.dot.setAttribute('cy', pt.y);
      keep.push(p);
    }
    viz.particles = keep;

    if (document.hidden) { viz.raf = null; return; }
    viz.raf = requestAnimationFrame(tick);
  }

  /** Coming back to a backgrounded tab should not replay a backlog of stale packets. */
  function resetParticles() {
    viz.particles.forEach(function (p) {
      if (p.dot && p.dot.parentNode) p.dot.parentNode.removeChild(p.dot);
    });
    viz.particles = [];
  }

  function flashCell(topic, partition) {
    var cell = viz.cells[topic + '|' + partition];
    if (!cell) return;
    cell.el.classList.remove('is-hit');
    void cell.el.getBBox();
    cell.el.classList.add('is-hit');
    setTimeout(function () { cell.el.classList.remove('is-hit'); }, 700);
  }

  function setCaption(text) {
    var cap = document.getElementById('vz-caption');
    if (cap && text !== viz.lastCaption) { cap.textContent = text; viz.lastCaption = text; }
  }

  /**
   * Cross-check the ported partitioner against the broker. Every route we know maps
   * to a partition by murmur2; the partitions those routes hash to must be exactly
   * the ones the broker reports as non-empty on a route-keyed topic. If they diverge,
   * the port is wrong and the caption says so rather than teaching a falsehood.
   */
  function verifyPartitioner(data) {
    var t = (data.topics || []).filter(function (x) {
      return x.topic === 'transit.route-delays.v1' && x.available;
    })[0];
    if (!t || !t.partitions.length || !routes.rows.length) return null;

    var n = t.partitions.length;
    var expected = {}, mapping = [];
    routes.rows.forEach(function (r) {
      var p = partitionFor(String(r.routeId), n);
      expected[p] = true;
      mapping.push({ route: routeLabel(r), id: r.routeId, partition: p });
    });

    var observed = t.partitions.filter(function (p) { return p.endOffset > 0; })
                              .map(function (p) { return p.partition; });
    var ok = observed.every(function (p) { return expected[p]; });
    return { ok: ok, mapping: mapping, observed: observed, partitions: n };
  }

  /* ---- data ---- */

  function loadPipeline() {
    return fetch(PIPELINE_API, { headers: { Accept: 'application/json' } })
      .then(function (res) { return res.ok ? res.json() : null; })
      .then(function (data) { if (data) renderPipeline(data); })
      .catch(function () { /* a blip should not blank the diagram */ });
  }

  function renderPipeline(data) {
    var host = document.getElementById('pipeline');
    if (!host) return;

    // Rebuild only when the shape changes; otherwise keep the DOM so animation is smooth.
    var shape = (data.topics || []).map(function (t) {
      return t.topic + ':' + (t.available ? t.partitions.length : 0);
    }).join(',');
    if (!viz.built || viz.shape !== shape) {
      viz.shape = shape;
      buildDiagram(data);
    } else {
      updateCounts(data);
    }

    // Real deltas since the last poll drive the packet volume.
    var moved = 0;
    (data.topics || []).forEach(function (t) {
      if (!t.available) return;
      var before = viz.prev[t.topic];
      var now = t.partitions.map(function (p) { return p.endOffset; });

      if (before) {
        t.partitions.forEach(function (p, i) {
          var delta = now[i] - (before[i] || 0);
          if (delta <= 0) return;
          moved += delta;
          var burst = Math.min(5, Math.max(1, Math.round(delta / 3)));
          var inId = 'in|' + t.topic + '|' + p.partition;
          emit(viz.paths[inId] ? inId : 'in|' + t.topic, burst, 'write');
          flashCell(t.topic, p.partition);
        });
      }
      viz.prev[t.topic] = now;

      // Consumers pulling.
      if (t.consumerLag !== null && t.consumerLag !== undefined) {
        emit('out|' + t.topic, 2, 'read');
      } else {
        emit('out|' + t.topic, 1, 'read');
      }
    });

    var check = verifyPartitioner(data);
    if (check && check.mapping.length) {
      var m = check.mapping.slice(0, 3).map(function (x) {
        return x.route + ' (key ' + x.id + ') → P' + x.partition;
      }).join('   ·   ');
      setCaption(check.ok
        ? 'murmur2(key) % ' + check.partitions + ':   ' + m
          + '   —  matches the broker’s non-empty partitions'
        : 'Partition mapping could not be reconciled with the broker.');
    } else if (moved) {
      setCaption(moved.toLocaleString() + ' records written since the last poll');
    }

    if (!viz.raf && !document.hidden
        && !window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
      viz.raf = requestAnimationFrame(tick);
    }
  }

  function updateCounts(data) {
    (data.topics || []).forEach(function (t) {
      if (!t.available) return;
      t.partitions.forEach(function (p) {
        var cell = viz.cells[t.topic + '|' + p.partition];
        if (cell && cell.el) cell.el.setAttribute('data-count', p.endOffset);
      });
    });
  }

  function elWith(tag, cls, txt) {
    var n = document.createElement(tag);
    if (cls) n.className = cls;
    if (txt !== undefined && txt !== null) n.textContent = txt;
    return n;
  }

  /* ------------------------------------------------------------- wiring -- */

  function initDashboard() {
    [['statRoutes', 'stat-routes'], ['statLive', 'stat-live'], ['statDelayed', 'stat-delayed'],
     ['statWorst', 'stat-worst'], ['grid', 'route-grid'], ['tpl', 'tpl-route-card'],
     ['count', 'route-count'], ['loading', 'routes-loading'], ['error', 'routes-error'],
     ['errorDetail', 'routes-error-detail'], ['emptyState', 'routes-empty'],
     ['noresults', 'routes-noresults'], ['noresultsBody', 'routes-noresults-body'],
     ['search', 'route-search'], ['searchClear', 'route-search-clear'], ['sort', 'route-sort'],
     ['addScrim', 'add-scrim'], ['addForm', 'add-form'], ['addInput', 'add-route-id'],
     ['addError', 'add-error'], ['addSubmit', 'add-submit']
    ].forEach(function (p) { rel[p[0]] = document.getElementById(p[1]); });

    if (!rel.grid) return;

    var searchTimer = null;
    rel.search.addEventListener('input', function () {
      rel.searchClear.hidden = !rel.search.value;
      clearTimeout(searchTimer);
      searchTimer = setTimeout(function () { routes.query = rel.search.value; renderRoutes(); }, 180);
    });
    rel.searchClear.addEventListener('click', function () {
      rel.search.value = ''; rel.searchClear.hidden = true; routes.query = '';
      renderRoutes(); rel.search.focus();
    });

    var segGroup = document.querySelector('#routes-section .segmented');
    segGroup.addEventListener('click', function (e) {
      var btn = e.target.closest('.seg');
      if (!btn) return;
      routes.filter = btn.dataset.filter;
      segGroup.querySelectorAll('.seg').forEach(function (b) {
        var on = b === btn;
        b.classList.toggle('is-active', on);
        b.setAttribute('aria-pressed', on ? 'true' : 'false');
      });
      renderRoutes();
    });

    rel.sort.addEventListener('change', function () { routes.sort = this.value; renderRoutes(); });

    rel.grid.addEventListener('click', function (e) {
      var card = e.target.closest('.route-card');
      if (!card || card.classList.contains('is-skeleton')) return;
      if (e.target.closest('.rc-remove')) { stopWatching(card.dataset.routeId); return; }
      document.getElementById('feed-panel').scrollIntoView({ block: 'center' });
    });

    rel.grid.addEventListener('keydown', function (e) {
      var card = e.target.closest('.route-card');
      if (!card || e.target !== card) return;
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        document.getElementById('feed-panel').scrollIntoView({ block: 'center' });
      }
    });

    document.getElementById('btn-reload').addEventListener('click', function () {
      loadRoutes(); loadPipeline(); toast('Refreshed.', 'info');
    });
    document.getElementById('btn-routes-retry').addEventListener('click', loadRoutes);
    document.getElementById('btn-add-route').addEventListener('click', openAddModal);
    document.getElementById('btn-empty-add').addEventListener('click', openAddModal);
    document.getElementById('btn-clear-route-filters').addEventListener('click', function () {
      routes.query = ''; routes.filter = 'all';
      rel.search.value = ''; rel.searchClear.hidden = true;
      segGroup.querySelectorAll('.seg').forEach(function (b) {
        var on = b.dataset.filter === 'all';
        b.classList.toggle('is-active', on);
        b.setAttribute('aria-pressed', on ? 'true' : 'false');
      });
      renderRoutes();
    });

    rel.addForm.addEventListener('submit', submitAddRoute);
    document.getElementById('add-cancel').addEventListener('click', closeAddModal);
    document.getElementById('add-close').addEventListener('click', closeAddModal);
    rel.addScrim.addEventListener('click', function (e) { if (e.target === rel.addScrim) closeAddModal(); });

    document.getElementById('mascot-close').addEventListener('click', hideMascot);
    document.getElementById('confirm-cancel').addEventListener('click', function () { closeConfirm(false); });
    document.getElementById('confirm-ok').addEventListener('click', function () { closeConfirm(true); });
    document.getElementById('confirm-scrim').addEventListener('click', function (e) {
      if (e.target === this) closeConfirm(false);
    });

    // Escape closes the topmost layer; Tab is trapped inside an open dialog.
    document.addEventListener('keydown', function (e) {
      var confirmScrim = document.getElementById('confirm-scrim');
      if (e.key === 'Escape') {
        if (!confirmScrim.hidden) { closeConfirm(false); return; }
        if (!rel.addScrim.hidden) closeAddModal();
        return;
      }
      if (e.key !== 'Tab') return;

      var box = !confirmScrim.hidden ? confirmScrim : (!rel.addScrim.hidden ? rel.addScrim : null);
      if (!box) return;

      var f = box.querySelectorAll('a[href], button:not([disabled]), input, select, [tabindex]:not([tabindex="-1"])');
      if (!f.length) return;
      var first = f[0], last = f[f.length - 1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    });

    loadRoutes();
    routes.timer = setInterval(loadRoutes, ROUTES_REFRESH_MS);

    document.addEventListener('visibilitychange', function () {
      if (document.hidden) {
        resetParticles();
      } else if (!viz.raf && viz.svg
                 && !window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
        viz.raf = requestAnimationFrame(tick);
      }
    });

    loadPipeline();
    pipelineTimer = setInterval(loadPipeline, PIPELINE_REFRESH_MS);
  }

  /* ---------------------------------------------------------------- init -- */

  function init() {
    var saved = recallCommuter();
    if (saved) el.commuter.value = saved;

    el.form.addEventListener('submit', submitSub);
    el.subsList.addEventListener('click', deleteSub);

    var nameTimer = null;
    el.commuter.addEventListener('change', function () {
      var v = el.commuter.value.trim();
      if (v) rememberCommuter(v);
      loadSubs(v);
    });
    el.commuter.addEventListener('input', function () {
      clearTimeout(nameTimer);
      nameTimer = setTimeout(function () {
        var v = el.commuter.value.trim();
        if (v) rememberCommuter(v);
        loadSubs(v);
      }, 600);
    });

    initSplash();

    recomputeSummary();
    refreshEmptyState();
    initHistory();
    initDashboard();

    loadRecent().then(connectStream);
    loadSubs(saved);

    setInterval(tickRelativeTimes, 15000);

    window.addEventListener('beforeunload', function () {
      clearRetry();
      if (hist.timer) clearInterval(hist.timer);
      if (routes.timer) clearInterval(routes.timer);
      if (pipelineTimer) clearInterval(pipelineTimer);
      if (viz.raf) cancelAnimationFrame(viz.raf);
      if (state.source) {
        try { state.source.close(); } catch (e) { /* noop */ }
      }
    });
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
