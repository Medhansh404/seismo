import {
  renderMRIStrip,
  renderFlamegraph,
  renderStateGraph,
  renderContextFlow,
  renderMiniChart,
} from './canvas.js';

const TABS = ['overview', 'graph', 'flamegraph', 'hotspots', 'sql', 'cards'];
const CURRENCIES = ['time', 'tokens', 'cost'];
const THEME_KEY = 'seismo.theme';
const CARDS_KEY = 'seismo.pinnedCards';
const FLAME_DEFAULT_MAX_NODES = 4000;
const FLOW_DEFAULT_LIMIT = 300;
const GRAPH_EDGES_ROW_CAP = 100;
const CLIENT_DIAG_MAX = 30;
const GITHUB_REPO_URL = 'https://github.com/Medhansh404/seismo';
const GITHUB_ISSUE_MAX_URL = 6000;

const SQL_PRESETS = [
  {
    label: 'Top token spans',
    query: 'SELECT span_id, name, kind, model, total_tokens, cost_usd, duration_ms FROM spans ORDER BY total_tokens DESC LIMIT 20',
  },
  {
    label: 'By kind',
    query: 'SELECT kind, COUNT(*) AS spans, SUM(total_tokens) AS tokens, SUM(cost_usd) AS cost FROM spans GROUP BY kind ORDER BY tokens DESC',
  },
  {
    label: 'Errors only',
    query: "SELECT span_id, name, kind, error_signature, duration_ms FROM spans WHERE status = 'error' ORDER BY start_time ASC LIMIT 50",
  },
  {
    label: 'Low cache hit',
    query: "SELECT span_id, name, model, input_tokens, cached_tokens, cache_hit_ratio FROM spans WHERE kind = 'llm' AND input_tokens > 0 ORDER BY cache_hit_ratio ASC LIMIT 20",
  },
];

const CARD_DEFS = [
  {
    id: 'model_tokens',
    title: 'Token Burn by Model',
    color: '#38BDF8',
    formatValue: formatTokens,
    items: (s) => (s.profile?.by_model || []).slice(0, 8).map((r) => ({ label: r.key || '(unknown)', value: tokenTotal(r.tokens) })),
  },
  {
    id: 'kind_cost',
    title: 'Cost by Kind',
    color: '#F59E0B',
    formatValue: formatUSD,
    items: (s) => (s.profile?.by_kind || []).slice(0, 8).map((r) => ({ label: r.key || '(unknown)', value: r.cost_usd || 0 })),
  },
  {
    id: 'top_nodes',
    title: 'Top Nodes',
    color: '#A78BFA',
    formatValue: formatTokens,
    items: (s) => (s.profile?.by_node || []).slice(0, 8).map((r) => ({ label: r.key || '(root)', value: tokenTotal(r.tokens) })),
  },
  {
    id: 'cache_eff',
    title: 'Cache Efficiency',
    color: '#34D399',
    formatValue: (v) => `${Number(v || 0).toFixed(1)}%`,
    items: (s) => (s.profile?.by_model || []).slice(0, 8).map((r) => ({ label: r.key || '(unknown)', value: Math.round((r.cache_hit_ratio || 0) * 1000) / 10 })),
  },
  {
    id: 'error_breakdown',
    title: 'Error Breakdown',
    color: '#FB7185',
    formatValue: (v) => String(Math.round(Number(v || 0))),
    items: (s) => (s.errors || []).slice(0, 8).map((g) => ({ label: g.signature || 'error', value: g.count || 0 })),
  },
  {
    id: 'critical_path',
    title: 'Critical Path',
    color: '#38BDF8',
    formatValue: formatDurationMs,
    items: (s) => (s.profile?.critical_path?.steps || []).slice(0, 8).map((st) => ({ label: st.name || st.span_id, value: st.duration_ms || 0 })),
  },
];

const state = {
  activeTab: 'overview',
  graphMode: 'state',
  profile: null,
  hotspots: [],
  hotspotMetric: 'tokens',
  errors: [],
  flameNodes: [],
  flameLoaded: false,
  flameLoading: false,
  flameLoadedKey: null,
  flameReqId: 0,
  flameMaxNodes: FLAME_DEFAULT_MAX_NODES,
  flameTotalSpans: 0,
  flameTruncated: false,
  flameAutoScoped: false,
  flameAutoScopeTotal: 0,
  flameUserForcedAll: false,
  flameMode: 'time',
  flameModeUserSet: false,
  flameCtrl: null,
  flowData: null,
  flowFold: true,
  flowLoadedKey: null,
  flowLoading: false,
  flowReqId: 0,
  flowCtrl: null,
  activeEpisodeId: null,
  episodeFilter: 'top',
  episodeVisibleCount: 8,
  episodeShowAll: false,
  selectedSpanId: null,
  selectedEdgeKey: null,
  pinnedCards: loadPinnedCards(),
  theme: loadTheme(),
  bannerTimer: null,
  connection: {
    connected: false,
    backend: '',
    base_url: '',
    account_hint: '',
    saved_backends: [],
    has_trace: false,
    trace_id: '',
  },
  connectBackend: 'langfuse',
  remoteTraces: [],
  remoteTracesFilter: '',
  loadAbortCtrl: null,
  loadPollTimer: null,
  clientDiagnostics: [],
  clientDiagSeq: 0,
  diagBundleClientSeq: 0,
  hasSessionDiagEvent: false,
  diagPostingCount: 0,
  feedbackTab: 'report',
  diagBundle: null,
  diagLoading: false,
  analyticsResp: null,
  analyticsLoading: false,
};

const clientEventSeq = new WeakMap();

const dom = {};

function $(id) {
  return document.getElementById(id);
}

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function tokenTotal(t) {
  if (!t) return 0;
  const input = t.input || ((t.cached_input || 0) + (t.uncached_input || 0));
  return input + (t.output || 0) + (t.reasoning || 0);
}

function cacheHitRatio(t) {
  if (!t || !t.cached_input) return 0;
  const denom = t.input || ((t.cached_input || 0) + (t.uncached_input || 0));
  if (denom <= 0) return 0;
  return Math.min(1, t.cached_input / denom);
}

function formatDurationNs(ns) {
  const ms = Number(ns || 0) / 1e6;
  return formatDurationMs(ms);
}

function formatDurationMs(ms) {
  const v = Number(ms || 0);
  if (v <= 0) return '0ms';
  if (v < 1000) return `${v < 10 ? v.toFixed(1) : Math.round(v)}ms`;
  const sec = v / 1000;
  if (sec < 60) return `${sec.toFixed(sec < 10 ? 2 : 1)}s`;
  const min = sec / 60;
  if (min < 60) {
    const m = Math.floor(min);
    const s = Math.round(sec % 60);
    return s > 0 ? `${m}m ${s}s` : `${m}m`;
  }
  const hrs = min / 60;
  if (hrs < 48) return `${hrs.toFixed(1)}h`;
  return `${(hrs / 24).toFixed(1)}d`;
}

function formatTokens(n) {
  const v = Number(n || 0);
  if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}k`;
  return String(Math.round(v));
}

function formatUSD(v) {
  const n = Number(v || 0);
  if (n === 0) return '$0.00';
  if (n < 0.01) return `$${n.toFixed(4)}`;
  return `$${n.toFixed(3)}`;
}

function formatPct(r) {
  return `${(Number(r || 0) * 100).toFixed(1)}%`;
}

function loadTheme() {
  try {
    const saved = localStorage.getItem(THEME_KEY);
    if (saved === 'light' || saved === 'dark') return saved;
  } catch (_) {}
  return 'dark';
}

function applyTheme(theme) {
  state.theme = theme === 'light' ? 'light' : 'dark';
  document.documentElement.setAttribute('data-theme', state.theme);
  try {
    localStorage.setItem(THEME_KEY, state.theme);
  } catch (_) {}
  if (dom.themeToggle) {
    dom.themeToggle.textContent = state.theme === 'dark' ? 'Light' : 'Dark';
    dom.themeToggle.setAttribute('aria-label', `Switch to ${state.theme === 'dark' ? 'light' : 'dark'} theme`);
  }
  renderActiveCanvases();
}

function loadPinnedCards() {
  const allIds = CARD_DEFS.map((c) => c.id);
  try {
    const raw = localStorage.getItem(CARDS_KEY);
    if (raw) {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) {
        const valid = parsed.filter((id) => allIds.includes(id));
        if (valid.length > 0) return valid;
      }
    }
  } catch (_) {}
  return allIds;
}

function savePinnedCards() {
  try {
    localStorage.setItem(CARDS_KEY, JSON.stringify(state.pinnedCards));
  } catch (_) {}
}

function showBanner(message, variant = 'success') {
  if (!dom.statusBanner) return;
  const kind = variant === true || variant === 'error'
    ? 'error'
    : variant === 'warning'
      ? 'warning'
      : 'success';
  dom.statusBanner.classList.remove('hidden', 'error', 'success', 'warning');
  dom.statusBanner.classList.add(kind);
  if (state.bannerTimer) {
    clearTimeout(state.bannerTimer);
    state.bannerTimer = null;
  }
  if (kind === 'error' || kind === 'warning') {
    const reportBtn = el('button', 'btn btn-subtle btn-xs', 'Report issue');
    reportBtn.type = 'button';
    reportBtn.addEventListener('click', () => {
      if (state.bannerTimer) {
        clearTimeout(state.bannerTimer);
        state.bannerTimer = null;
      }
      dom.statusBanner.classList.add('hidden');
      openFeedbackModal('report');
    });
    dom.statusBanner.replaceChildren(el('span', 'banner-text', message), reportBtn);
    state.bannerTimer = setTimeout(() => {
      dom.statusBanner.classList.add('hidden');
    }, 10000);
  } else {
    dom.statusBanner.textContent = message;
    state.bannerTimer = setTimeout(() => {
      dom.statusBanner.classList.add('hidden');
    }, 3000);
  }
}

function stripTrailingHighSurrogate(text) {
  return text.replace(/[\uD800-\uDBFF]$/, '');
}

function sanitizeRoute(raw) {
  let s = String(raw || '').trim();
  if (!s) return '';
  s = s.replace(/#.*$/, '').replace(/\?.*$/, '');
  s = s.replace(/(:\/\/)[^/?#\s"'<>)\]]+@/g, '$1[redacted]@');
  s = s.replace(/\/Users\/[^/\s]+/g, '/Users/[user]');
  s = s.replace(/\/home\/[^/\s]+/g, '/home/[user]');
  s = s.replace(/[A-Za-z]:\\Users\\[^\\\s]+/g, 'C:\\Users\\[user]');
  s = s.replace(/[A-Za-z]:\/Users\/[^/\s]+/g, 'C:/Users/[user]');
  s = s.replace(/\b[0-9a-fA-F]{24,}\b/g, '[id]');
  return stripTrailingHighSurrogate(s.slice(0, 160));
}

function sanitizeDiagMessage(raw, maxLen = 400) {
  let s = String(raw || '');
  s = s.replace(/(:\/\/)[^/?#\s"'<>)\]]+@/g, '$1[redacted]@');
  s = s.replace(/\?[^\s"'<>)]+/g, '?[redacted]');
  s = s.replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, 'Bearer [REDACTED_TOKEN]');
  s = s.replace(/\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b/g, '[REDACTED_JWT]');
  s = s.replace(/\b(?:sk-lf|pk-lf|sk|lsv2|ghp|gho|glpat)[-_][A-Za-z0-9_-]{8,}/g, '[REDACTED_API_KEY]');
  s = s.replace(/\bAIza[0-9A-Za-z_-]{35}\b/g, '[REDACTED_GOOGLE_KEY]');
  s = s.replace(/\bAKIA[0-9A-Z]{16}\b/g, '[REDACTED_AWS_KEY]');
  s = s.replace(/\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g, '[REDACTED_EMAIL]');
  s = s.replace(/\b\d{3}-\d{2}-\d{4}\b/g, '[REDACTED_SSN]');
  s = s.replace(/\b(?:\d[ -]?){12,18}\d\b/g, '[REDACTED_CARD]');
  s = s.replace(/\/Users\/[^/\s]+/g, '/Users/[user]');
  s = s.replace(/\/home\/[^/\s]+/g, '/home/[user]');
  s = s.replace(/[A-Za-z]:\\Users\\[^\\\s]+/g, 'C:\\Users\\[user]');
  s = s.replace(/[A-Za-z]:\/Users\/[^/\s]+/g, 'C:/Users/[user]');
  s = s.replace(/\b[0-9a-fA-F]{32,}\b/g, '[id]');
  s = s.trim();
  return s.length > maxLen ? `${stripTrailingHighSurrogate(s.slice(0, maxLen))}…` : s;
}

function sanitizeDiagStack(raw, maxLen = 2000) {
  if (!raw) return '';
  const lines = String(raw).split('\n').slice(0, 15).map((line) => sanitizeDiagMessage(line, 240));
  const joined = lines.join('\n');
  return joined.length > maxLen ? `${joined.slice(0, maxLen)}…` : joined;
}

function spanCountBucket(n) {
  const count = Number(n || 0);
  if (count <= 0) return '0';
  if (count <= 100) return '1-100';
  if (count <= 1000) return '101-1k';
  if (count <= 10000) return '1k-10k';
  if (count <= 50000) return '10k-50k';
  return '50k+';
}

function currentDiagContext(httpStatus = 0) {
  const s = state.profile?.summary;
  const ctx = {
    backend_kind: state.connection?.backend || '',
    span_count_bucket: spanCountBucket(s?.span_count || 0),
    partial: Boolean(s?.partial),
    active_tab: state.activeTab || 'overview',
  };
  if (httpStatus > 0) ctx.http_status = httpStatus;
  return ctx;
}

function updateFeedbackDot() {
  if (!dom.feedbackDot) return;
  dom.feedbackDot.classList.toggle('hidden', !state.hasSessionDiagEvent);
}

// Guard against recursive event reporting when /api/diagnostics/event fails.
function recordClientDiagnostic({ kind, routeOrCmd, message, stack, httpStatus = 0 }) {
  const event = {
    id: `local-${Date.now()}-${state.clientDiagnostics.length + 1}`,
    timestamp: new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'),
    surface: 'ui-client',
    kind: String(kind || 'js_error'),
    route_or_cmd: sanitizeRoute(routeOrCmd),
    message: sanitizeDiagMessage(message, 400),
    stack: sanitizeDiagStack(stack, 2000),
    context: currentDiagContext(httpStatus),
  };
  state.clientDiagSeq += 1;
  clientEventSeq.set(event, state.clientDiagSeq);
  state.clientDiagnostics.push(event);
  if (state.clientDiagnostics.length > CLIENT_DIAG_MAX) {
    state.clientDiagnostics.splice(0, state.clientDiagnostics.length - CLIENT_DIAG_MAX);
  }
  state.hasSessionDiagEvent = true;
  updateFeedbackDot();

  if (dom.feedbackModal && !dom.feedbackModal.classList.contains('hidden') && state.feedbackTab === 'report' && !state.diagLoading) {
    renderReportTab();
  }

  if (state.diagPostingCount >= 3 || typeof fetch !== 'function') return;
  state.diagPostingCount += 1;
  fetch('/api/diagnostics/event', {
    method: 'POST',
    credentials: 'same-origin',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      kind: event.kind,
      route_or_cmd: event.route_or_cmd,
      message: event.message,
      stack: event.stack,
      context: event.context,
    }),
  }).catch(() => {}).finally(() => {
    state.diagPostingCount = Math.max(0, state.diagPostingCount - 1);
  });
}

function captureCanvasError(name, err) {
  recordClientDiagnostic({
    kind: 'canvas_error',
    routeOrCmd: name,
    message: err?.message || String(err || 'Canvas render failed'),
    stack: err?.stack || '',
  });
}

function isDiagnosticsEndpoint(url) {
  return typeof url === 'string' && url.includes('/api/diagnostics/');
}

async function apiFetchWithMeta(url, options = {}) {
  const isDiag = isDiagnosticsEndpoint(url);
  let res;
  try {
    res = await fetch(url, { credentials: 'same-origin', ...options });
  } catch (err) {
    if (!isDiag && (!err || err.name !== 'AbortError')) {
      recordClientDiagnostic({
        kind: 'api_error',
        routeOrCmd: url,
        message: err?.message || 'Network request failed',
        stack: err?.stack || '',
        httpStatus: 0,
      });
    }
    throw err;
  }
  if (!res.ok) {
    let detail = `HTTP ${res.status}`;
    try {
      const text = await res.text();
      if (text) {
        try {
          const parsed = JSON.parse(text);
          detail = parsed.error || parsed.message || text;
        } catch (_) {
          detail = text;
        }
      }
    } catch (_) {}
    if (res.status === 401) {
      detail = 'Unauthorized session — open the launch URL with ?token=...';
    }
    if (!isDiag && res.status >= 500) {
      recordClientDiagnostic({
        kind: 'http_5xx',
        routeOrCmd: url,
        message: detail,
        httpStatus: res.status,
      });
    }
    throw new Error(detail);
  }
  const data = await res.json();
  return { data, headers: res.headers };
}

async function apiFetch(url, options = {}) {
  const { data } = await apiFetchWithMeta(url, options);
  return data;
}

function resetLazyViews() {
  state.flameReqId += 1;
  state.flowReqId += 1;
  state.flameNodes = [];
  state.flameLoaded = false;
  state.flameLoading = false;
  state.flameLoadedKey = null;
  state.flameMaxNodes = FLAME_DEFAULT_MAX_NODES;
  state.flameTotalSpans = 0;
  state.flameTruncated = false;
  state.flameAutoScoped = false;
  state.flameAutoScopeTotal = 0;
  state.flameUserForcedAll = false;
  state.flowData = null;
  state.flowLoadedKey = null;
  state.flowLoading = false;
  if (state.flameCtrl && typeof state.flameCtrl.destroy === 'function') {
    state.flameCtrl.destroy();
    state.flameCtrl = null;
  }
  if (state.flowCtrl && typeof state.flowCtrl.destroy === 'function') {
    state.flowCtrl.destroy();
    state.flowCtrl = null;
  }
}

async function loadAll() {
  try {
    const [profile, hotspots, errors] = await Promise.all([
      apiFetch('/api/profile'),
      apiFetch(`/api/hotspots?by=${encodeURIComponent(state.hotspotMetric)}&limit=15`),
      apiFetch('/api/errors'),
    ]);
    state.profile = profile;
    state.hotspots = Array.isArray(hotspots) ? hotspots : [];
    state.errors = Array.isArray(errors) ? errors : [];
    resetLazyViews();

    const wall = Number(profile?.summary?.wall_duration || 0);
    const active = Number(profile?.summary?.active_duration || 0);
    if (!state.activeEpisodeId && !state.flameModeUserSet && active > 0 && wall > 10 * active) {
      state.flameMode = 'tokens';
    }

    renderHeader();
    renderMRISection();
    renderOverview();
    renderGraphView();
    renderFlameView();
    renderHotspotsView();
    renderCardsView();

    if (profile?.summary?.partial) {
      showPartialTraceBanner(
        profile.summary.trace_id || state.connection.trace_id || '',
        profile.summary.span_count || 0,
        profile.summary.expected_spans || 0
      );
    }

    if (state.activeTab === 'flamegraph') {
      await loadFlamegraph();
    } else if (state.activeTab === 'graph' && state.graphMode === 'flow') {
      await loadContextFlow();
    }
  } catch (err) {
    showBanner(`Failed to load trace: ${err.message}`, true);
  }
}

function renderHeader() {
  const s = state.profile?.summary;
  if (!s) return;

  if (dom.traceBadge) {
    const nodes = [
      el('span', 'trace-id', s.trace_id || 'unknown-trace'),
      el('span', 'shape-pill', (s.workflow_shape || 'unknown').replace(/_/g, ' ')),
    ];
    if (s.partial) {
      const partialPill = el('span', 'partial-pill', 'PARTIAL');
      if (s.expected_spans > 0) {
        const pct = Math.min(99, Math.max(1, Math.floor(((s.span_count || 0) * 100) / s.expected_spans)));
        partialPill.title = `Partial trace: ${(s.span_count || 0).toLocaleString()} / ${s.expected_spans.toLocaleString()} spans (${pct}%)`;
      } else {
        partialPill.title = `Partial trace: ${(s.span_count || 0).toLocaleString()} spans loaded`;
      }
      nodes.push(partialPill);
    }
    dom.traceBadge.replaceChildren(...nodes);
  }

  if (dom.kpiBar) {
    const gaps = s.idle_gaps || [];
    const totalIdleNs = gaps.reduce((acc, g) => acc + (g.duration || 0), 0);
    const items = [
      { label: 'Wall', value: formatDurationNs(s.wall_duration) },
      { label: 'Active', value: formatDurationNs(s.active_duration) },
      { label: 'Idle', value: gaps.length > 0 ? `${gaps.length} (${formatDurationNs(totalIdleNs)})` : '0' },
      { label: 'Tokens', value: formatTokens(tokenTotal(s.tokens)) },
      { label: 'Cache', value: formatPct(cacheHitRatio(s.tokens)) },
      { label: 'Cost', value: formatUSD(s.cost_usd) },
      { label: 'Errors', value: String(s.error_count || 0), isError: (s.error_count || 0) > 0 },
    ];
    dom.kpiBar.replaceChildren(
      ...items.map((item) => {
        const chip = el('div', item.isError ? 'kpi-item error' : 'kpi-item');
        chip.append(
          el('span', 'kpi-label', item.label),
          el('span', 'kpi-value', item.value)
        );
        return chip;
      })
    );
  }
}

function renderMRISection() {
  const s = state.profile?.summary;
  if (!s) return;

  if (dom.mriCanvas) {
    try {
      renderMRIStrip(dom.mriCanvas, state.profile, {
        activeEpisodeId: state.activeEpisodeId,
        onSelectBucket: handleMRIBucketSelect,
        tooltipEl: dom.canvasTooltip,
      });
    } catch (err) {
      captureCanvasError('renderMRIStrip', err);
    }
  }

  if (dom.mriGaps) {
    const gaps = s.idle_gaps || [];
    if (gaps.length === 0) {
      dom.mriGaps.replaceChildren(el('span', 'muted-hint', 'No folded idle gaps'));
    } else if (gaps.length > 5) {
      const topGaps = [...gaps]
        .sort((a, b) => (b.duration || 0) - (a.duration || 0))
        .slice(0, 3);
      const totalIdleNs = gaps.reduce((acc, g) => acc + (g.duration || 0), 0);
      const moreCount = gaps.length - topGaps.length;
      const chips = topGaps.map((g) => {
        const chip = el('span', 'chip gap-chip', `⏸ ${formatDurationNs(g.duration)}`);
        chip.title = g.reason ? `${g.reason} (${g.start} -> ${g.end})` : `${g.start} -> ${g.end}`;
        return chip;
      });
      const summaryChip = el(
        'span',
        'chip gap-chip',
        `⏸ +${moreCount} more (${gaps.length} gaps · ${formatDurationNs(totalIdleNs)})`
      );
      summaryChip.title = gaps
        .map((g, idx) => `#${idx + 1}: ${formatDurationNs(g.duration)} (${g.start} -> ${g.end})`)
        .join('\n');
      chips.push(summaryChip);
      dom.mriGaps.replaceChildren(...chips);
    } else {
      dom.mriGaps.replaceChildren(
        ...gaps.map((g) => {
          const label = `⏸ ${formatDurationNs(g.duration)}`;
          const chip = el('span', 'chip gap-chip', label);
          chip.title = g.reason ? `${g.reason} (${g.start} -> ${g.end})` : `${g.start} -> ${g.end}`;
          return chip;
        })
      );
    }
  }

  if (dom.mriAnomalies) {
    const anomalies = s.anomalies || [];
    if (anomalies.length === 0) {
      dom.mriAnomalies.replaceChildren(el('span', 'muted-hint', 'No anomalies detected'));
    } else {
      dom.mriAnomalies.replaceChildren(
        ...anomalies.map((bm) => {
          const sev = (bm.severity || 'warn').toLowerCase();
          const btn = el('button', `chip anomaly-chip severity-${sev}`);
          btn.type = 'button';
          const kindText = (bm.kind || 'anomaly').replace(/_/g, ' ');
          const summaryText = bm.summary || bm.span_id || bm.episode_id || '';
          btn.title = summaryText ? `${kindText}: ${summaryText}` : kindText;
          btn.append(
            el('span', 'anomaly-kind', kindText),
            el('span', 'anomaly-summary', summaryText)
          );
          btn.addEventListener('click', () => handleAnomalyClick(bm));
          return btn;
        })
      );
    }
  }

  updateEpisodeFilterPill();
}

function handleMRIBucketSelect(bucket) {
  if (!bucket || !state.profile?.summary?.episodes) return;
  const bStart = Date.parse(bucket.start);
  const bEnd = Date.parse(bucket.end);
  const match = state.profile.summary.episodes.find((ep) => {
    const eStart = Date.parse(ep.start);
    const eEnd = Date.parse(ep.end);
    return !Number.isNaN(bStart) && !Number.isNaN(eStart) && eStart <= bEnd && eEnd >= bStart;
  });
  if (match) {
    selectEpisode(match.id === state.activeEpisodeId ? null : match.id);
  }
}

async function handleAnomalyClick(bookmark) {
  if (bookmark.span_id) {
    openInspector(bookmark.span_id);
  }
  if (bookmark.episode_id) {
    await selectEpisode(bookmark.episode_id);
  }
  if (bookmark.episode_id || bookmark.span_id) {
    setActiveTab('flamegraph');
  }
}

function updateEpisodeFilterPill() {
  if (!dom.episodeFilterPill) return;
  if (!state.activeEpisodeId) {
    dom.episodeFilterPill.classList.add('hidden');
    return;
  }
  const ep = (state.profile?.summary?.episodes || []).find((e) => e.id === state.activeEpisodeId);
  const label = ep ? `${ep.id}${ep.label ? `: ${ep.label}` : ''}` : state.activeEpisodeId;
  let textNode = dom.episodeFilterPill.querySelector('.filter-pill-label');
  if (!textNode) {
    textNode = el('span', 'filter-pill-label');
    dom.episodeFilterPill.prepend(textNode);
  }
  textNode.textContent = `Episode: ${label}`;
  dom.episodeFilterPill.classList.remove('hidden');
}

async function selectEpisode(episodeId, { userCleared = false } = {}) {
  state.activeEpisodeId = episodeId || null;
  state.flameReqId += 1;
  state.flowReqId += 1;
  state.flameMaxNodes = FLAME_DEFAULT_MAX_NODES;
  state.flameLoaded = false;
  state.flameLoadedKey = null;
  state.flameTruncated = false;
  state.flameAutoScoped = false;
  if (userCleared) {
    state.flameUserForcedAll = true;
  } else if (episodeId) {
    state.flameUserForcedAll = false;
  }
  state.flowData = null;
  state.flowLoadedKey = null;

  updateEpisodeFilterPill();
  renderOverview();
  if (dom.mriCanvas && state.profile) {
    try {
      renderMRIStrip(dom.mriCanvas, state.profile, {
        activeEpisodeId: state.activeEpisodeId,
        onSelectBucket: handleMRIBucketSelect,
        tooltipEl: dom.canvasTooltip,
      });
    } catch (err) {
      captureCanvasError('renderMRIStrip', err);
    }
  }
  if (state.activeTab === 'flamegraph') {
    await loadFlamegraph({ force: true });
  } else {
    renderFlameView();
  }
  if (state.activeTab === 'graph' && state.graphMode === 'flow') {
    await loadContextFlow({ force: true });
  }
}

function setActiveTab(tab) {
  if (!TABS.includes(tab)) return;
  state.activeTab = tab;

  if (dom.tabNav) {
    dom.tabNav.querySelectorAll('[data-tab]').forEach((btn) => {
      const active = btn.dataset.tab === tab;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-selected', active ? 'true' : 'false');
    });
  }

  TABS.forEach((t) => {
    const panel = $(`view-${t}`);
    if (panel) panel.classList.toggle('active', t === tab);
  });

  if (tab === 'flamegraph') {
    loadFlamegraph();
  } else if (tab === 'graph' && state.graphMode === 'flow') {
    loadContextFlow();
  }

  requestAnimationFrame(() => renderActiveCanvases());
}

function renderActiveCanvases() {
  if (dom.mriCanvas && state.profile) {
    try {
      renderMRIStrip(dom.mriCanvas, state.profile, {
        activeEpisodeId: state.activeEpisodeId,
        onSelectBucket: handleMRIBucketSelect,
        tooltipEl: dom.canvasTooltip,
      });
    } catch (err) {
      captureCanvasError('renderMRIStrip', err);
    }
  }
  if (state.activeTab === 'graph') {
    if (state.graphMode === 'state' && dom.graphCanvas && state.profile) {
      try {
        renderStateGraph(dom.graphCanvas, state.profile.state_graph || [], {
          onSelectEdge: handleSelectEdge,
          tooltipEl: dom.canvasTooltip,
        });
      } catch (err) {
        captureCanvasError('renderStateGraph', err);
      }
    } else if (state.graphMode === 'flow' && dom.flowCanvas && state.flowData) {
      try {
        if (state.flowCtrl && typeof state.flowCtrl.redraw === 'function') {
          state.flowCtrl.redraw();
        } else {
          mountContextFlow();
        }
      } catch (err) {
        captureCanvasError('renderContextFlow', err);
      }
    }
  }
  if (state.activeTab === 'flamegraph' && dom.flameCanvas && state.flameLoaded) {
    try {
      if (state.flameCtrl && typeof state.flameCtrl.redraw === 'function') {
        state.flameCtrl.redraw();
      } else {
        mountFlamegraph();
      }
    } catch (err) {
      captureCanvasError('renderFlamegraph', err);
    }
  }
  if (state.activeTab === 'cards' && state.profile) {
    renderCardCharts();
  }
}

function renderOverview() {
  const profile = state.profile;
  if (!profile) return;
  const episodes = profile.summary?.episodes || [];
  const errorEpisodesCount = episodes.filter((ep) => (ep.error_count || 0) > 0).length;

  if (dom.episodesControls) {
    if (episodes.length <= 8 && errorEpisodesCount === 0) {
      dom.episodesControls.classList.add('hidden');
      dom.episodesControls.replaceChildren();
    } else {
      dom.episodesControls.classList.remove('hidden');
      const modes = [
        { id: 'top', label: 'Hottest' },
        { id: 'errors', label: `Errors (${errorEpisodesCount})` },
        { id: 'chrono', label: 'Chronological' },
      ];
      dom.episodesControls.replaceChildren(
        ...modes.map((m) => {
          const btn = el('button', state.episodeFilter === m.id ? 'ep-filter-btn active' : 'ep-filter-btn', m.label);
          btn.type = 'button';
          btn.addEventListener('click', () => {
            state.episodeFilter = m.id;
            state.episodeVisibleCount = 8;
            state.episodeShowAll = false;
            renderOverview();
          });
          return btn;
        })
      );
    }
  }

  let filtered = episodes.slice();
  if (state.episodeFilter === 'errors') {
    filtered = filtered.filter((ep) => (ep.error_count || 0) > 0);
  } else if (state.episodeFilter === 'top' && episodes.length > 8) {
    filtered.sort((a, b) => {
      const aErr = (a.error_count || 0) > 0 ? 1 : 0;
      const bErr = (b.error_count || 0) > 0 ? 1 : 0;
      if (aErr !== bErr) return bErr - aErr;
      const diffTok = tokenTotal(b.tokens) - tokenTotal(a.tokens);
      if (diffTok !== 0) return diffTok;
      return (a.index || 0) - (b.index || 0);
    });
  }

  const limit = state.episodeShowAll ? filtered.length : Math.min(filtered.length, state.episodeVisibleCount);
  const visible = filtered.slice(0, limit);
  if (state.activeEpisodeId && !visible.some((ep) => ep.id === state.activeEpisodeId)) {
    const activeEp = episodes.find((ep) => ep.id === state.activeEpisodeId);
    if (activeEp) visible.unshift(activeEp);
  }

  if (dom.episodesGrid) {
    if (episodes.length === 0) {
      dom.episodesGrid.replaceChildren(el('div', 'empty-state', 'No active episodes found.'));
    } else if (visible.length === 0) {
      dom.episodesGrid.replaceChildren(el('div', 'empty-state', 'No episodes match this filter.'));
    } else {
      dom.episodesGrid.replaceChildren(
        ...visible.map((ep) => {
          const isActive = ep.id === state.activeEpisodeId;
          const card = el('button', isActive ? 'episode-card active' : 'episode-card');
          card.type = 'button';

          const top = el('div', 'episode-card-top');
          top.append(
            el('span', 'episode-id', ep.id),
            el('span', 'muted-hint', '·'),
            el('span', 'episode-dur num', formatDurationNs(ep.active_duration))
          );

          const title = el('div', 'episode-label', ep.label || `Episode ${ep.index + 1}`);
          const meta = el('div', 'episode-meta');
          meta.append(
            el('span', 'num', `${ep.span_count || 0} spans`),
            el('span', 'muted-hint', '·'),
            el('span', 'num', `${formatTokens(tokenTotal(ep.tokens))} tok`),
            el('span', 'muted-hint', '·'),
            el('span', 'num', formatUSD(ep.cost_usd))
          );
          if ((ep.error_count || 0) > 0) {
            meta.append(
              el('span', 'muted-hint', '·'),
              el('span', 'badge tag-error', `${ep.error_count} err`)
            );
          }

          card.append(top, title, meta);
          card.addEventListener('click', async () => {
            const nextId = ep.id === state.activeEpisodeId ? null : ep.id;
            await selectEpisode(nextId);
          });
          return card;
        })
      );
    }
  }

  if (dom.episodesFooter) {
    if (filtered.length <= 8) {
      dom.episodesFooter.classList.add('hidden');
      dom.episodesFooter.replaceChildren();
    } else {
      dom.episodesFooter.classList.remove('hidden');
      const actions = el('div', 'episodes-footer-actions');
      if (visible.length < filtered.length) {
        const remaining = filtered.length - visible.length;
        const step = Math.min(12, remaining);
        const moreBtn = el('button', 'lod-btn', `Show ${step} more`);
        moreBtn.type = 'button';
        moreBtn.addEventListener('click', () => {
          state.episodeVisibleCount += 12;
          renderOverview();
        });
        const allBtn = el('button', 'lod-btn', `Show all (${filtered.length})`);
        allBtn.type = 'button';
        allBtn.addEventListener('click', () => {
          state.episodeShowAll = true;
          renderOverview();
        });
        actions.append(moreBtn, allBtn);
        dom.episodesFooter.replaceChildren(
          el('span', 'num', `Showing ${visible.length} of ${filtered.length} episodes`),
          actions
        );
      } else {
        const collapseBtn = el('button', 'lod-btn', 'Collapse to 8');
        collapseBtn.type = 'button';
        collapseBtn.addEventListener('click', () => {
          state.episodeShowAll = false;
          state.episodeVisibleCount = 8;
          renderOverview();
        });
        actions.append(collapseBtn);
        dom.episodesFooter.replaceChildren(
          el('span', 'num', `Showing all ${filtered.length} episodes`),
          actions
        );
      }
    }
  }

  if (dom.criticalPathBar) {
    const cp = profile.critical_path;
    const steps = cp?.steps || [];
    if (steps.length === 0) {
      dom.criticalPathBar.replaceChildren(el('div', 'empty-state', 'No critical path steps computed.'));
    } else {
      const nodes = steps.map((step) => {
        const btn = el('button', 'cp-step');
        btn.type = 'button';
        btn.append(
          el('span', `tag-${step.kind || 'unknown'}`, step.kind || 'span'),
          el('span', 'cp-name', step.name || step.span_id),
          el('span', 'num', `${formatDurationMs(step.duration_ms)} · ${formatTokens(step.tokens)} tok`)
        );
        btn.addEventListener('click', () => openInspector(step.span_id));
        return btn;
      });
      dom.criticalPathBar.replaceChildren(...nodes);
    }
  }

  if (dom.breakdownsContainer) {
    const sections = [
      { title: 'By Model', rows: profile.by_model || [] },
      { title: 'By Kind', rows: profile.by_kind || [] },
      { title: 'By Node', rows: profile.by_node || [] },
    ];
    dom.breakdownsContainer.replaceChildren(
      ...sections.map((sec) => buildBreakdownSection(sec.title, sec.rows))
    );
  }
}

function buildBreakdownSection(title, rows) {
  const wrap = el('div', 'breakdown-card');
  wrap.append(el('h3', 'section-title', title));
  if (rows.length === 0) {
    wrap.append(el('div', 'empty-state', 'No data'));
    return wrap;
  }
  const table = el('table', 'data-table');
  const thead = el('thead');
  const hr = el('tr');
  ['Key', 'Spans', 'Tokens', 'Cache', 'Cost', 'P95', 'Err'].forEach((h) => hr.append(el('th', '', h)));
  thead.append(hr);

  const tbody = el('tbody');
  rows.forEach((r) => {
    const tr = el('tr');
    tr.append(
      el('td', 'cell-primary', r.key || '(none)'),
      el('td', 'num', String(r.span_count || 0)),
      el('td', 'num', formatTokens(tokenTotal(r.tokens))),
      el('td', 'num', formatPct(r.cache_hit_ratio)),
      el('td', 'num', formatUSD(r.cost_usd)),
      el('td', 'num', formatDurationMs(r.p95_duration_ms)),
      el('td', (r.error_count || 0) > 0 ? 'num text-error' : 'num', String(r.error_count || 0))
    );
    tbody.append(tr);
  });

  table.append(thead, tbody);
  wrap.append(table);
  return wrap;
}

function renderGraphView() {
  const edges = state.profile?.state_graph || [];
  if (dom.graphStats) {
    const nodes = new Set();
    let totalTransitions = 0;
    let selfLoops = 0;
    let errEdges = 0;
    edges.forEach((e) => {
      nodes.add(e.from);
      nodes.add(e.to);
      totalTransitions += e.count || 0;
      if (e.from === e.to) selfLoops += 1;
      if ((e.error_count || 0) > 0) errEdges += 1;
    });
    dom.graphStats.replaceChildren(
      el('span', 'stat-pill', `${nodes.size} nodes`),
      el('span', 'muted-hint', '·'),
      el('span', 'stat-pill', `${edges.length} edges`),
      el('span', 'muted-hint', '·'),
      el('span', 'stat-pill', `${totalTransitions} transitions`),
      el('span', 'muted-hint', '·'),
      el('span', selfLoops > 0 ? 'stat-pill stat-warn' : 'stat-pill', `${selfLoops} self-loops`),
      el('span', 'muted-hint', '·'),
      el('span', errEdges > 0 ? 'stat-pill tag-error' : 'stat-pill', `${errEdges} error edges`)
    );
  }

  if (state.activeTab === 'graph' && state.graphMode === 'state' && dom.graphCanvas) {
    try {
      renderStateGraph(dom.graphCanvas, edges, {
        onSelectEdge: handleSelectEdge,
        tooltipEl: dom.canvasTooltip,
      });
    } catch (err) {
      captureCanvasError('renderStateGraph', err);
    }
  }

  if (dom.graphEdgesTable) {
    if (edges.length === 0) {
      dom.graphEdgesTable.replaceChildren(el('div', 'empty-state', 'No state-transition edges found.'));
      return;
    }
    const visibleEdges = edges.slice(0, GRAPH_EDGES_ROW_CAP);
    const table = el('table', 'data-table');
    const thead = el('thead');
    const hr = el('tr');
    ['From', 'To', 'Count', 'Tokens', 'Cost', 'P95', 'Errors'].forEach((h) => hr.append(el('th', '', h)));
    thead.append(hr);

    const tbody = el('tbody');
    visibleEdges.forEach((e) => {
      const key = `${e.from}->${e.to}`;
      const isLoop = e.from === e.to;
      const tr = el('tr', state.selectedEdgeKey === key ? 'selected-row' : '');
      tr.dataset.edgeKey = key;
      const toCell = el('td', 'cell-primary', e.to);
      if (isLoop) {
        toCell.append(el('span', 'badge badge-warn', 'loop'));
      }
      tr.append(
        el('td', 'cell-primary', e.from),
        toCell,
        el('td', 'num', String(e.count || 0)),
        el('td', 'num', formatTokens(e.total_tokens)),
        el('td', 'num', formatUSD(e.total_cost_usd)),
        el('td', 'num', formatDurationMs(e.p95_duration_ms)),
        el('td', (e.error_count || 0) > 0 ? 'num text-error' : 'num', String(e.error_count || 0))
      );
      tr.addEventListener('click', () => handleSelectEdge(e));
      tbody.append(tr);
    });
    table.append(thead, tbody);
    if (edges.length > GRAPH_EDGES_ROW_CAP) {
      const note = el('div', 'muted-hint table-truncation-note', `Showing top ${GRAPH_EDGES_ROW_CAP} of ${edges.length} edges`);
      dom.graphEdgesTable.replaceChildren(table, note);
    } else {
      dom.graphEdgesTable.replaceChildren(table);
    }
  }
}

function setGraphMode(mode) {
  if (mode !== 'state' && mode !== 'flow') return;
  state.graphMode = mode;
  if (dom.graphModeState) dom.graphModeState.classList.toggle('active', mode === 'state');
  if (dom.graphModeFlow) dom.graphModeFlow.classList.toggle('active', mode === 'flow');
  if (dom.graphStatePanel) dom.graphStatePanel.classList.toggle('hidden', mode !== 'state');
  if (dom.graphFlowPanel) dom.graphFlowPanel.classList.toggle('hidden', mode !== 'flow');
  if (dom.graphToolbarHint) {
    dom.graphToolbarHint.textContent = mode === 'state'
      ? 'Self-loops highlight retry cycles · rose edges indicate errors'
      : 'Scroll to pan · ⌘/Ctrl+scroll to zoom · click any node to open Span Inspector';
  }
  if (mode === 'state') {
    requestAnimationFrame(() => renderActiveCanvases());
  } else {
    loadContextFlow();
  }
}

async function loadContextFlow({ force = false } = {}) {
  const key = `${state.activeEpisodeId || ''}|${state.flowFold ? 'true' : 'false'}`;
  if (!force && state.flowData && state.flowLoadedKey === key) {
    renderFlowView(false);
    return;
  }

  const reqId = ++state.flowReqId;
  state.flowLoading = true;
  if (dom.flowStats) {
    dom.flowStats.replaceChildren(el('span', 'muted-hint', 'Loading context flow…'));
  }

  try {
    const params = new URLSearchParams();
    if (state.activeEpisodeId) params.set('episode_id', state.activeEpisodeId);
    params.set('fold', state.flowFold ? 'true' : 'false');
    params.set('limit', String(FLOW_DEFAULT_LIMIT));
    const flow = await apiFetch(`/api/flow?${params.toString()}`);
    if (reqId !== state.flowReqId) return;
    state.flowData = flow || { nodes: [], edges: [], total_spans: 0, folded_spans: 0, truncated: false };
    state.flowLoadedKey = key;
    renderFlowView(true);
  } catch (err) {
    if (reqId !== state.flowReqId) return;
    showBanner(`Failed to load context flow: ${err.message}`, true);
    if (dom.flowStats) {
      dom.flowStats.replaceChildren(el('span', 'text-error', `Failed to load flow: ${err.message}`));
    }
  } finally {
    if (reqId === state.flowReqId) {
      state.flowLoading = false;
    }
  }
}

function renderFlowView(remount = true) {
  const flow = state.flowData;
  if (dom.flowStats) {
    if (!flow) {
      dom.flowStats.replaceChildren(el('span', 'muted-hint', 'No flow data loaded'));
    } else {
      const nodeCount = Array.isArray(flow.nodes) ? flow.nodes.length : 0;
      const edgeCount = Array.isArray(flow.edges) ? flow.edges.length : 0;
      const foldedCount = Number(flow.folded_spans || 0);
      const items = [
        el('span', 'stat-pill', `${nodeCount} nodes`),
        el('span', 'muted-hint', '·'),
        el('span', 'stat-pill', `${edgeCount} edges`),
        el('span', 'muted-hint', '·'),
        el('span', 'stat-pill', `${foldedCount} folded`),
      ];
      if (flow.truncated) {
        const totalSpans = Number(flow.total_spans || nodeCount);
        items.push(
          el('span', 'muted-hint', '·'),
          el('span', 'stat-pill stat-warn', `Showing ${nodeCount} of ${totalSpans.toLocaleString()} spans`)
        );
        const hottest = findHottestEpisode();
        if (!state.activeEpisodeId && hottest) {
          const scopeBtn = el('button', 'lod-btn', 'Scope to hottest episode');
          scopeBtn.type = 'button';
          scopeBtn.addEventListener('click', () => selectEpisode(hottest.id));
          items.push(scopeBtn);
        }
      }
      dom.flowStats.replaceChildren(...items);
    }
  }
  if (state.activeTab === 'graph' && state.graphMode === 'flow' && flow) {
    requestAnimationFrame(() => {
      if (!remount && state.flowCtrl && typeof state.flowCtrl.redraw === 'function') {
        state.flowCtrl.redraw();
      } else {
        mountContextFlow();
      }
    });
  }
}

function mountContextFlow() {
  if (!dom.flowCanvas || !state.flowData) return;
  if (state.flowCtrl && typeof state.flowCtrl.destroy === 'function') {
    state.flowCtrl.destroy();
    state.flowCtrl = null;
  }
  try {
    state.flowCtrl = renderContextFlow(dom.flowCanvas, state.flowData, {
      selectedSpanId: state.selectedSpanId,
      onSelectSpan: (spanId) => openInspector(spanId),
      tooltipEl: dom.canvasTooltip,
    });
  } catch (err) {
    captureCanvasError('renderContextFlow', err);
  }
}

function handleSelectEdge(edge) {
  if (!edge) return;
  const key = `${edge.from}->${edge.to}`;
  state.selectedEdgeKey = key;
  if (dom.graphEdgesTable) {
    dom.graphEdgesTable.querySelectorAll('tr[data-edge-key]').forEach((row) => {
      const match = row.dataset.edgeKey === key;
      row.classList.toggle('selected-row', match);
      if (match) row.scrollIntoView({ block: 'nearest' });
    });
  }
}

function findHottestEpisode() {
  const episodes = state.profile?.summary?.episodes || [];
  if (episodes.length === 0) return null;
  return episodes.reduce((best, ep) => {
    const bestTok = tokenTotal(best.tokens);
    const epTok = tokenTotal(ep.tokens);
    if (epTok !== bestTok) return epTok > bestTok ? ep : best;
    return (ep.span_count || 0) > (best.span_count || 0) ? ep : best;
  }, episodes[0]);
}

async function loadFlamegraph({ maxNodes = state.flameMaxNodes, force = false, allowAutoScope = true } = {}) {
  const key = `${state.activeEpisodeId || ''}|${maxNodes}`;
  if (!force && state.flameLoaded && state.flameLoadedKey === key) {
    renderFlameView(false);
    return;
  }

  const reqId = ++state.flameReqId;
  state.flameLoading = true;
  if (dom.flameScopeLabel) {
    const scope = state.activeEpisodeId ? `Episode ${state.activeEpisodeId}` : 'All Episodes';
    dom.flameScopeLabel.textContent = `${scope} (loading…)`;
  }

  try {
    const params = new URLSearchParams();
    if (state.activeEpisodeId) params.set('episode_id', state.activeEpisodeId);
    params.set('max_nodes', String(maxNodes));
    const { data, headers } = await apiFetchWithMeta(`/api/flamegraph?${params.toString()}`);
    if (reqId !== state.flameReqId) return;
    const nodes = Array.isArray(data) ? data : [];
    const totalHeader = headers.get('X-Seismo-Total-Spans');
    const truncHeader = headers.get('X-Seismo-Truncated');
    const totalSpans = totalHeader ? Number(totalHeader) || nodes.length : nodes.length;
    const truncated = truncHeader === 'true';

    const episodes = state.profile?.summary?.episodes || [];
    if (!state.activeEpisodeId && truncated && episodes.length > 1 && allowAutoScope && !state.flameUserForcedAll && maxNodes > 0) {
      const hottest = findHottestEpisode();
      if (hottest) {
        state.activeEpisodeId = hottest.id;
        state.flameAutoScoped = true;
        state.flameAutoScopeTotal = totalSpans;
        state.flowData = null;
        state.flowLoadedKey = null;
        updateEpisodeFilterPill();
        renderOverview();
        if (dom.mriCanvas && state.profile) {
          try {
            renderMRIStrip(dom.mriCanvas, state.profile, {
              activeEpisodeId: state.activeEpisodeId,
              onSelectBucket: handleMRIBucketSelect,
              tooltipEl: dom.canvasTooltip,
            });
          } catch (err) {
            captureCanvasError('renderMRIStrip', err);
          }
        }
        const scopedParams = new URLSearchParams();
        scopedParams.set('episode_id', hottest.id);
        scopedParams.set('max_nodes', String(maxNodes));
        const scoped = await apiFetchWithMeta(`/api/flamegraph?${scopedParams.toString()}`);
        if (reqId !== state.flameReqId) return;
        const scopedNodes = Array.isArray(scoped.data) ? scoped.data : [];
        const scopedTotal = scoped.headers.get('X-Seismo-Total-Spans');
        state.flameNodes = scopedNodes;
        state.flameMaxNodes = maxNodes;
        state.flameTotalSpans = scopedTotal ? Number(scopedTotal) || scopedNodes.length : scopedNodes.length;
        state.flameTruncated = scoped.headers.get('X-Seismo-Truncated') === 'true';
        state.flameLoaded = true;
        state.flameLoadedKey = `${hottest.id}|${maxNodes}`;
        renderFlameView(true);
        return;
      }
    }

    state.flameNodes = nodes;
    state.flameMaxNodes = maxNodes;
    state.flameTotalSpans = totalSpans;
    state.flameTruncated = truncated;
    state.flameLoaded = true;
    state.flameLoadedKey = key;
    renderFlameView(true);
  } catch (err) {
    if (reqId !== state.flameReqId) return;
    showBanner(`Failed to load flamegraph: ${err.message}`, true);
  } finally {
    if (reqId === state.flameReqId) {
      state.flameLoading = false;
    }
  }
}

function renderFlameLodBanner() {
  if (!dom.flameLodBanner) return;
  if (state.flameAutoScoped && state.activeEpisodeId) {
    const text = el(
      'span',
      'lod-banner-text',
      `Auto-scoped to hottest episode (${state.activeEpisodeId}) · ${state.flameAutoScopeTotal.toLocaleString()} total spans`
    );
    const actions = el('div', 'lod-banner-actions');

    const allLodBtn = el('button', 'lod-btn', 'View all episodes (LOD)');
    allLodBtn.type = 'button';
    allLodBtn.addEventListener('click', () => {
      state.flameUserForcedAll = true;
      state.flameAutoScoped = false;
      selectEpisode(null, { userCleared: true });
    });
    actions.append(allLodBtn);

    const fullBtn = el('button', 'lod-btn', 'Load full');
    fullBtn.type = 'button';
    fullBtn.addEventListener('click', () => {
      state.flameUserForcedAll = true;
      state.flameAutoScoped = false;
      state.activeEpisodeId = null;
      state.flowData = null;
      state.flowLoadedKey = null;
      updateEpisodeFilterPill();
      renderOverview();
      if (dom.mriCanvas && state.profile) {
        try {
          renderMRIStrip(dom.mriCanvas, state.profile, {
            activeEpisodeId: state.activeEpisodeId,
            onSelectBucket: handleMRIBucketSelect,
            tooltipEl: dom.canvasTooltip,
          });
        } catch (err) {
          captureCanvasError('renderMRIStrip', err);
        }
      }
      loadFlamegraph({ maxNodes: 0, force: true, allowAutoScope: false });
    });
    actions.append(fullBtn);

    dom.flameLodBanner.replaceChildren(text, actions);
    dom.flameLodBanner.classList.remove('hidden');
    return;
  }

  if (!state.flameTruncated) {
    dom.flameLodBanner.classList.add('hidden');
    dom.flameLodBanner.replaceChildren();
    return;
  }

  const text = el(
    'span',
    'lod-banner-text',
    `Showing top ${state.flameNodes.length.toLocaleString()} of ${state.flameTotalSpans.toLocaleString()} spans (LOD)`
  );
  const actions = el('div', 'lod-banner-actions');

  const hottest = findHottestEpisode();
  if (hottest && hottest.id !== state.activeEpisodeId) {
    const scopeBtn = el('button', 'lod-btn', `Scope to hottest episode (${hottest.id})`);
    scopeBtn.type = 'button';
    scopeBtn.addEventListener('click', () => selectEpisode(hottest.id));
    actions.append(scopeBtn);
  }

  const fullBtn = el('button', 'lod-btn', `Load full (${state.flameTotalSpans.toLocaleString()} spans)`);
  fullBtn.type = 'button';
  fullBtn.addEventListener('click', () => {
    state.flameUserForcedAll = true;
    loadFlamegraph({ maxNodes: 0, force: true, allowAutoScope: false });
  });
  actions.append(fullBtn);

  dom.flameLodBanner.replaceChildren(text, actions);
  dom.flameLodBanner.classList.remove('hidden');
}

function renderFlameView(remount = true) {
  if (dom.flameScopeLabel) {
    const scope = state.activeEpisodeId ? `Episode ${state.activeEpisodeId}` : 'All Episodes';
    if (!state.flameLoaded) {
      dom.flameScopeLabel.textContent = `${scope} (not loaded)`;
    } else if (state.flameTruncated && state.flameTotalSpans > state.flameNodes.length) {
      dom.flameScopeLabel.textContent = `${scope} (${state.flameNodes.length} of ${state.flameTotalSpans} spans)`;
    } else {
      dom.flameScopeLabel.textContent = `${scope} (${state.flameNodes.length} spans)`;
    }
  }
  renderFlameLodBanner();
  updateCurrencyButtons();
  if (state.activeTab === 'flamegraph' && state.flameLoaded) {
    if (!remount && state.flameCtrl && typeof state.flameCtrl.redraw === 'function') {
      state.flameCtrl.redraw();
    } else {
      mountFlamegraph();
    }
  }
}

function mountFlamegraph() {
  if (!dom.flameCanvas) return;
  if (state.flameCtrl && typeof state.flameCtrl.destroy === 'function') {
    state.flameCtrl.destroy();
    state.flameCtrl = null;
  }
  try {
    state.flameCtrl = renderFlamegraph(dom.flameCanvas, state.flameNodes, {
      mode: state.flameMode,
      selectedSpanId: state.selectedSpanId,
      onSelectSpan: (spanId) => openInspector(spanId),
      tooltipEl: dom.canvasTooltip,
    });
  } catch (err) {
    captureCanvasError('renderFlamegraph', err);
  }
}

function setFlameMode(mode, userInitiated = true) {
  if (!CURRENCIES.includes(mode)) return;
  if (userInitiated) state.flameModeUserSet = true;
  state.flameMode = mode;
  updateCurrencyButtons();
  if (state.flameCtrl && typeof state.flameCtrl.setMode === 'function') {
    state.flameCtrl.setMode(mode);
  }
}

function updateCurrencyButtons() {
  document.querySelectorAll('[data-currency]').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.currency === state.flameMode);
  });
}

async function selectHotspotMetric(metric) {
  state.hotspotMetric = metric;
  document.querySelectorAll('[data-metric]').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.metric === metric);
  });
  try {
    const items = await apiFetch(`/api/hotspots?by=${encodeURIComponent(metric)}&limit=15`);
    state.hotspots = Array.isArray(items) ? items : [];
    renderHotspotsView();
  } catch (err) {
    showBanner(`Failed to load hotspots: ${err.message}`, true);
  }
}

function renderHotspotsView() {
  document.querySelectorAll('[data-metric]').forEach((btn) => {
    btn.classList.toggle('active', btn.dataset.metric === state.hotspotMetric);
  });

  if (dom.hotspotsTable) {
    if (state.hotspots.length === 0) {
      dom.hotspotsTable.replaceChildren(el('div', 'empty-state', 'No hotspots found for this metric.'));
    } else {
      const m = state.hotspotMetric;
      const metricLabels = {
        tokens: 'Tokens',
        cost: 'Cost',
        duration: 'Duration',
        p95: 'P95',
        cache_misses: 'Cache Misses',
        errors: 'Errors',
      };
      const cols = [
        { label: 'Key', cell: (h) => el('td', 'cell-primary', h.key || h.span_id || '(unknown)') },
        { label: 'Kind', cell: (h) => el('td', `tag-${h.kind || 'unknown'}`, h.kind || '-') },
        { label: metricLabels[m] || m.toUpperCase(), cls: 'num', cell: (h) => el('td', m === 'errors' && (h.value || 0) > 0 ? 'num tag-error' : 'num', formatHotspotValue(m, h.value)) },
        { label: 'Count', cls: 'num', cell: (h) => el('td', 'num', String(h.count || 0)) },
      ];
      if (m !== 'tokens') cols.push({ label: 'Tokens', cls: 'num', cell: (h) => el('td', 'num', formatTokens(h.tokens)) });
      if (m !== 'cost') cols.push({ label: 'Cost', cls: 'num', cell: (h) => el('td', 'num', formatUSD(h.cost_usd)) });
      if (m !== 'duration') cols.push({ label: 'Dur', cls: 'num', cell: (h) => el('td', 'num', formatDurationMs(h.duration_ms)) });
      if (m !== 'errors') cols.push({ label: 'Err', cls: 'num', cell: (h) => el('td', (h.error_count || 0) > 0 ? 'num tag-error' : 'num', String(h.error_count || 0)) });

      const table = el('table', 'data-table');
      const thead = el('thead');
      const hr = el('tr');
      cols.forEach((c) => hr.append(el('th', c.cls || '', c.label)));
      thead.append(hr);

      const tbody = el('tbody');
      state.hotspots.forEach((h) => {
        const tr = el('tr', h.span_id ? 'clickable' : '');
        if (h.span_id) tr.dataset.spanId = h.span_id;
        cols.forEach((c) => tr.append(c.cell(h)));
        if (h.span_id) {
          tr.title = `Inspect span ${h.span_id}`;
          tr.addEventListener('click', () => openInspector(h.span_id));
        }
        tbody.append(tr);
      });
      table.append(thead, tbody);
      dom.hotspotsTable.replaceChildren(table);
    }
  }

  if (dom.errorsList) {
    if (state.errors.length === 0) {
      dom.errorsList.replaceChildren(el('div', 'empty-state', 'No error groups in this trace.'));
    } else {
      dom.errorsList.replaceChildren(
        ...state.errors.map((g) => {
          const card = el('button', 'error-card');
          card.type = 'button';
          const top = el('div', 'error-card-top');
          top.append(el('span', 'error-sig', g.signature || 'unknown_error'));
          const badges = el('div', 'error-badges');
          if (g.is_root_cause) badges.append(el('span', 'badge tag-error', 'ROOT CAUSE'));
          badges.append(el('span', 'badge', `×${g.count || 0}`));
          top.append(badges);

          const meta = el('div', 'error-meta');
          meta.append(
            el('span', '', `First: ${g.first_span_id || '-'}`),
            el('span', 'muted-hint', '·'),
            el('span', '', `Episode: ${g.episode_id || '-'}`),
            el('span', 'muted-hint', '·'),
            el('span', '', `Nodes: ${(g.affected_nodes || []).join(', ') || '-'}`)
          );
          card.append(top, meta);
          if (g.first_span_id) {
            card.addEventListener('click', () => openInspector(g.first_span_id));
          }
          return card;
        })
      );
    }
  }
}

function formatHotspotValue(metric, val) {
  if (metric === 'cost') return formatUSD(val);
  if (metric === 'duration' || metric === 'p95') return formatDurationMs(val);
  if (metric === 'tokens' || metric === 'cache_misses') return formatTokens(val);
  return String(Math.round(Number(val || 0)));
}

function renderSQLPresets() {
  if (!dom.sqlPresets) return;
  dom.sqlPresets.replaceChildren(
    ...SQL_PRESETS.map((preset) => {
      const btn = el('button', 'chip preset-chip', preset.label);
      btn.type = 'button';
      btn.addEventListener('click', () => {
        if (dom.sqlInput) dom.sqlInput.value = preset.query;
        runSQLQuery();
      });
      return btn;
    })
  );
  if (dom.sqlInput && !dom.sqlInput.value.trim()) {
    dom.sqlInput.value = SQL_PRESETS[0].query;
  }
}

function setSQLResultsVisible(visible) {
  if (!dom.sqlResults) return;
  const host = dom.sqlResults.closest('.panel-block') || dom.sqlResults;
  host.classList.toggle('hidden', !visible);
}

async function runSQLQuery() {
  if (!dom.sqlInput) return;
  const query = dom.sqlInput.value.trim();
  if (!query) {
    if (dom.sqlStatus) dom.sqlStatus.textContent = 'Enter a read-only SELECT query.';
    return;
  }
  const t0 = performance.now();
  if (dom.sqlStatus) dom.sqlStatus.textContent = 'Running query...';
  setSQLResultsVisible(true);
  try {
    const res = await apiFetch('/api/sql', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ query, limit: 100 }),
    });
    const elapsed = (performance.now() - t0).toFixed(1);
    const trunc = res.truncated ? ' (truncated)' : '';
    if (dom.sqlStatus) {
      dom.sqlStatus.textContent = `${res.row_count || 0} rows${trunc} in ${elapsed}ms`;
    }
    renderSQLResults(res);
  } catch (err) {
    if (dom.sqlStatus) dom.sqlStatus.textContent = `Error: ${err.message}`;
    if (dom.sqlResults) dom.sqlResults.replaceChildren(el('div', 'empty-state tag-error', err.message));
  }
}

function renderSQLResults(res) {
  if (!dom.sqlResults) return;
  const cols = res?.columns || [];
  const rows = res?.rows || [];
  if (cols.length === 0 || rows.length === 0) {
    dom.sqlResults.replaceChildren(el('div', 'empty-state', 'Query returned 0 rows.'));
    return;
  }

  const spanIdIdx = cols.findIndex((c) => c.toLowerCase() === 'span_id');
  const table = el('table', 'data-table');
  const thead = el('thead');
  const hr = el('tr');
  cols.forEach((c) => hr.append(el('th', '', c)));
  thead.append(hr);

  const tbody = el('tbody');
  rows.forEach((row) => {
    const spanId = spanIdIdx >= 0 ? row[spanIdIdx] : null;
    const tr = el('tr', spanId ? 'clickable' : '');
    if (spanId) tr.dataset.spanId = String(spanId);
    row.forEach((cell) => {
      const isNum = typeof cell === 'number';
      tr.append(el('td', isNum ? 'num' : '', cell === null || cell === undefined ? '' : String(cell)));
    });
    if (spanId) {
      tr.title = `Inspect span ${spanId}`;
      tr.addEventListener('click', () => openInspector(String(spanId)));
    }
    tbody.append(tr);
  });

  table.append(thead, tbody);
  dom.sqlResults.replaceChildren(table);
}

function renderCardsView() {
  if (dom.cardsToolbar) {
    dom.cardsToolbar.replaceChildren(
      ...CARD_DEFS.map((def) => {
        const pinned = state.pinnedCards.includes(def.id);
        const btn = el('button', pinned ? 'chip card-toggle active' : 'chip card-toggle', def.title);
        btn.type = 'button';
        btn.addEventListener('click', () => toggleCard(def.id));
        return btn;
      })
    );
  }

  if (dom.cardsGrid) {
    const activeDefs = CARD_DEFS.filter((d) => state.pinnedCards.includes(d.id));
    if (activeDefs.length === 0) {
      dom.cardsGrid.replaceChildren(el('div', 'empty-state', 'Select at least one metric card above.'));
      return;
    }
    dom.cardsGrid.replaceChildren(
      ...activeDefs.map((def) => {
        const card = el('div', 'metric-card');
        card.dataset.cardId = def.id;
        const header = el('div', 'card-header metric-card-header');
        header.append(el('h3', 'metric-card-title', def.title));
        const unpin = el('button', 'card-dismiss icon-btn', '×');
        unpin.type = 'button';
        unpin.title = `Hide ${def.title}`;
        unpin.setAttribute('aria-label', `Hide ${def.title}`);
        unpin.addEventListener('click', () => toggleCard(def.id));
        header.append(unpin);

        const canvas = el('canvas', 'mini-chart-canvas');
        canvas.dataset.cardId = def.id;
        card.append(header, canvas);
        return card;
      })
    );
    if (state.activeTab === 'cards') {
      requestAnimationFrame(() => renderCardCharts());
    }
  }
}

function renderCardCharts() {
  if (!dom.cardsGrid || !state.profile) return;
  dom.cardsGrid.querySelectorAll('canvas[data-card-id]').forEach((canvas) => {
    const def = CARD_DEFS.find((d) => d.id === canvas.dataset.cardId);
    if (!def) return;
    try {
      renderMiniChart(canvas, def.items(state), {
        color: def.color,
        formatValue: def.formatValue,
      });
    } catch (err) {
      captureCanvasError(`renderMiniChart:${def.id}`, err);
    }
  });
}

function toggleCard(cardId) {
  if (state.pinnedCards.includes(cardId)) {
    state.pinnedCards = state.pinnedCards.filter((id) => id !== cardId);
  } else {
    state.pinnedCards = [...state.pinnedCards, cardId];
  }
  savePinnedCards();
  renderCardsView();
}

async function openInspector(spanId) {
  if (!spanId || !dom.inspectorDrawer) return;
  state.selectedSpanId = spanId;
  dom.inspectorDrawer.classList.remove('hidden');
  if (dom.inspectorTitle) dom.inspectorTitle.textContent = `Span ${spanId}`;
  if (dom.inspectorBody) dom.inspectorBody.replaceChildren(el('div', 'muted-hint', 'Loading span details...'));
  if (dom.sliceOutput) dom.sliceOutput.textContent = '';
  if (dom.sliceNoRedactChk) dom.sliceNoRedactChk.checked = false;
  if (dom.sliceLoadBtn) dom.sliceLoadBtn.disabled = false;

  if (state.flameCtrl && typeof state.flameCtrl.setSelected === 'function') {
    state.flameCtrl.setSelected(spanId);
  }
  if (state.flowCtrl && typeof state.flowCtrl.setSelected === 'function') {
    state.flowCtrl.setSelected(spanId);
  }

  try {
    const detail = await apiFetch(`/api/span?id=${encodeURIComponent(spanId)}`);
    renderInspectorDetail(detail);
  } catch (err) {
    if (dom.inspectorBody) {
      dom.inspectorBody.replaceChildren(el('div', 'empty-state text-error', `Failed to load span: ${err.message}`));
    }
  }
}

function renderInspectorDetail(detail) {
  const h = detail?.header;
  if (!h || !dom.inspectorBody) return;
  if (dom.inspectorTitle) {
    dom.inspectorTitle.textContent = `${h.name || h.span_id} (${h.span_id})`;
  }

  const frag = document.createDocumentFragment();
  const kv = el('dl', 'inspector-kv');
  const rows = [
    ['Span ID', h.span_id],
    ['Kind', h.kind || 'unknown'],
    ['Status', h.status || 'unset'],
    ['Episode', detail.episode_id || '-'],
    ['Model', h.model ? `${h.model}${h.provider ? ` (${h.provider})` : ''}` : '-'],
    ['Duration', `${formatDurationMs(detail.duration_ms)} (self ${formatDurationMs(detail.self_duration_ms)})`],
    ['TTFT', h.ttft_ms ? formatDurationMs(h.ttft_ms) : '-'],
    ['Tokens', `${formatTokens(tokenTotal(h.tokens))} (in=${formatTokens(h.tokens?.input)} out=${formatTokens(h.tokens?.output)} cache=${formatPct(cacheHitRatio(h.tokens))})`],
    ['Cost', formatUSD(h.cost_usd)],
    ['Workflow Node', h.workflow_node || '-'],
  ];
  if (h.error_signature) {
    rows.push(['Error', h.error_signature]);
  }
  rows.forEach(([k, v]) => {
    kv.append(el('dt', '', k), el('dd', k === 'Error' ? 'text-error' : '', v));
  });
  frag.append(kv);

  if (h.parent_span_id) {
    const parentRow = el('div', 'inspector-section');
    parentRow.append(el('h4', '', 'Parent Span'));
    const btn = el('button', 'link-btn', `${detail.parent_name || h.parent_span_id} (${h.parent_span_id})`);
    btn.type = 'button';
    btn.addEventListener('click', () => openInspector(h.parent_span_id));
    parentRow.append(btn);
    frag.append(parentRow);
  }

  const children = detail.children || [];
  if (children.length > 0) {
    const sec = el('div', 'inspector-section');
    sec.append(el('h4', '', `Children (${children.length})`));
    const list = el('div', 'inspector-children');
    children.forEach((ch) => {
      const btn = el('button', 'child-span-btn');
      btn.type = 'button';
      btn.append(
        el('span', `kind-tag kind-${ch.kind || 'unknown'}`, ch.kind || 'span'),
        el('span', 'child-name', ch.name || ch.span_id),
        el('span', 'child-meta', `${formatDurationMs(ch.duration_ms)} · ${formatTokens(ch.tokens)} tok`)
      );
      btn.addEventListener('click', () => openInspector(ch.span_id));
      list.append(btn);
    });
    sec.append(list);
    frag.append(sec);
  }

  const attrs = h.attributes || {};
  const attrKeys = Object.keys(attrs).sort();
  if (attrKeys.length > 0) {
    const sec = el('div', 'inspector-section');
    sec.append(el('h4', '', 'Attributes'));
    const adl = el('dl', 'inspector-kv inspector-attrs');
    attrKeys.forEach((k) => {
      adl.append(el('dt', '', k), el('dd', '', attrs[k]));
    });
    sec.append(adl);
    frag.append(sec);
  }

  dom.inspectorBody.replaceChildren(frag);
}

async function loadSpanSlice() {
  if (!state.selectedSpanId || !dom.sliceOutput) return;
  const noRedact = Boolean(dom.sliceNoRedactChk?.checked);
  if (dom.sliceLoadBtn) dom.sliceLoadBtn.disabled = true;
  dom.sliceOutput.textContent = 'Fetching bounded Zoom 3 slice...';

  try {
    const url = `/api/slice?id=${encodeURIComponent(state.selectedSpanId)}&max_bytes=4096&max_lines=80&no_redact=${noRedact}`;
    const slice = await apiFetch(url);
    renderSliceOutput(slice);
  } catch (err) {
    dom.sliceOutput.textContent = `Slice failed: ${err.message}`;
  } finally {
    if (dom.sliceLoadBtn) dom.sliceLoadBtn.disabled = false;
  }
}

function renderSliceOutput(slice) {
  if (!dom.sliceOutput) return;
  const header = [
    `status: ${slice.redacted ? `redacted (${slice.redacted_count || 0} replacements)` : 'UNREDACTED'}`,
    `input: ${slice.input_total_bytes || 0}B${slice.input_truncated ? ' (truncated)' : ''}`,
    `output: ${slice.output_total_bytes || 0}B${slice.output_truncated ? ' (truncated)' : ''}`,
  ].join(' | ');

  const parts = [header];
  if (!slice.input_slice && !slice.output_slice) {
    parts.push('\nNo raw payload stored for this span.');
  } else {
    if (slice.input_slice) {
      parts.push(`\n--- INPUT ---\n${slice.input_slice}`);
    }
    if (slice.output_slice) {
      parts.push(`\n--- OUTPUT ---\n${slice.output_slice}`);
    }
  }
  dom.sliceOutput.textContent = parts.join('\n');
}

function closeInspector() {
  state.selectedSpanId = null;
  if (dom.inspectorDrawer) dom.inspectorDrawer.classList.add('hidden');
  if (state.flameCtrl && typeof state.flameCtrl.setSelected === 'function') {
    state.flameCtrl.setSelected(null);
  }
  if (state.flowCtrl && typeof state.flowCtrl.setSelected === 'function') {
    state.flowCtrl.setSelected(null);
  }
}

async function uploadTraceFile(file) {
  if (!file) return;
  try {
    const text = await file.text();
    const summary = await apiFetch('/api/upload', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-ndjson' },
      body: text,
    });
    state.activeEpisodeId = null;
    state.flameMode = 'time';
    state.flameModeUserSet = false;
    state.connection.has_trace = (summary.span_count || 0) > 0;
    closeConnectModal();
    closeInspector();
    await loadAll();
    showBanner(`Loaded ${file.name} (${summary.span_count || 0} spans)`);
  } catch (err) {
    showBanner(`Upload failed: ${err.message}`, true);
  }
}

const BACKEND_DEFAULTS = {
  langfuse: { label: 'Langfuse', url: 'https://cloud.langfuse.com', placeholder: 'https://cloud.langfuse.com' },
  'langfuse-ch': { label: 'Langfuse CH', url: '', placeholder: 'http://127.0.0.1:8123' },
  langsmith: { label: 'LangSmith', url: 'https://api.smith.langchain.com', placeholder: 'https://api.smith.langchain.com' },
  mlflow: { label: 'MLflow', url: '', placeholder: 'http://127.0.0.1:5000' },
  tempo: { label: 'Tempo', url: '', placeholder: 'http://127.0.0.1:3200' },
  clickhouse: { label: 'ClickHouse', url: '', placeholder: 'http://127.0.0.1:8123' },
};

function openConnectModal() {
  if (!dom.connectModal) return;
  dom.connectModal.classList.remove('hidden');
  renderConnectState();
}

function closeConnectModal() {
  clearConnectSecretInputs();
  if (!dom.connectModal) return;
  dom.connectModal.classList.add('hidden');
}

function setConnectError(msg) {
  if (!dom.connectError) return;
  if (!msg) {
    dom.connectError.textContent = '';
    dom.connectError.classList.add('hidden');
    return;
  }
  dom.connectError.textContent = msg;
  dom.connectError.classList.remove('hidden');
}

function clearConnectSecretInputs() {
  for (const id of ['conn-secret-key', 'conn-api-key', 'conn-mlflow-token', 'conn-tempo-token', 'conn-password']) {
    const input = $(id);
    if (input) input.value = '';
  }
}

function findSavedBackend(name) {
  return (state.connection.saved_backends || []).find((s) => s.backend === name) || null;
}

function selectConnectBackend(name) {
  if (!BACKEND_DEFAULTS[name]) return;
  clearConnectSecretInputs();
  state.connectBackend = name;
  setConnectError('');
  renderConnectForm();
}

function renderConnectState() {
  const conn = state.connection;
  if (dom.connectDot) {
    dom.connectDot.classList.toggle('connected', Boolean(conn.connected));
  }
  if (dom.connectBtnLabel) {
    const info = BACKEND_DEFAULTS[conn.backend];
    dom.connectBtnLabel.textContent = conn.connected && info ? info.label : 'Connect';
  }
  if (dom.connectStatusBar) {
    dom.connectStatusBar.classList.toggle('hidden', !conn.connected);
  }
  if (conn.connected) {
    const info = BACKEND_DEFAULTS[conn.backend];
    if (dom.connectActiveBackend) dom.connectActiveBackend.textContent = info ? info.label : conn.backend;
    if (dom.connectActiveUrl) dom.connectActiveUrl.textContent = conn.base_url || '';
    if (dom.connectActiveHint) {
      dom.connectActiveHint.textContent = conn.account_hint || '';
      dom.connectActiveHint.classList.toggle('hidden', !conn.account_hint);
    }
  }
  if (dom.tracePickerSection) {
    dom.tracePickerSection.classList.toggle('hidden', !conn.connected);
  }
  renderConnectForm();
  renderTracePicker();
}

function normalizeConnectURL(raw) {
  return String(raw || '').trim().replace(/\/+$/, '');
}

function updateConnectSavedHint() {
  if (!dom.connSavedHint || !dom.connSavedHintText) return;
  const b = state.connectBackend;
  const defaults = BACKEND_DEFAULTS[b] || BACKEND_DEFAULTS.langfuse;
  const saved = findSavedBackend(b);
  const currentURL = normalizeConnectURL(dom.connUrl?.value);
  const savedURL = normalizeConnectURL(saved?.base_url);
  if (saved && currentURL === savedURL) {
    const hintPart = saved.account_hint ? ` (${saved.account_hint})` : '';
    dom.connSavedHintText.textContent = `Saved ${defaults.label} credentials on disk${hintPart} — leave secret blank to reuse.`;
    dom.connSavedHint.classList.remove('hidden');
  } else {
    dom.connSavedHint.classList.add('hidden');
  }
}

function renderConnectForm() {
  const b = state.connectBackend;
  const defaults = BACKEND_DEFAULTS[b] || BACKEND_DEFAULTS.langfuse;
  const saved = findSavedBackend(b);

  if (dom.connectBackendTabs) {
    dom.connectBackendTabs.querySelectorAll('[data-connect-backend]').forEach((btn) => {
      const name = btn.dataset.connectBackend;
      btn.classList.toggle('active', name === b);
      btn.classList.toggle('has-saved', Boolean(findSavedBackend(name)));
    });
  }

  document.querySelectorAll('#connect-form [data-backends]').forEach((field) => {
    const allowed = (field.dataset.backends || '').split(',');
    const visible = allowed.includes(b);
    field.classList.toggle('hidden', !visible);
    field.querySelectorAll('input').forEach((i) => {
      i.disabled = !visible;
    });
  });

  if (dom.connUrl) {
    dom.connUrl.placeholder = defaults.placeholder;
    dom.connUrl.value = saved?.base_url || (state.connection.backend === b && state.connection.base_url) || defaults.url || '';
  }
  if (dom.connProject && b === 'langsmith') dom.connProject.value = saved?.project || '';
  if (dom.connProjectId && b === 'langfuse-ch') dom.connProjectId.value = saved?.project_id || '';
  if (dom.connExperiment && b === 'mlflow') dom.connExperiment.value = saved?.experiment_id || '';
  if (dom.connDatabase && (b === 'clickhouse' || b === 'langfuse-ch')) dom.connDatabase.value = saved?.database || 'default';
  if (dom.connTable && b === 'clickhouse') dom.connTable.value = saved?.table || 'otel_traces';
  if (dom.connUser && (b === 'clickhouse' || b === 'langfuse-ch')) dom.connUser.value = saved?.user || '';

  updateConnectSavedHint();
}

async function fetchConnectionState() {
  try {
    const data = await apiFetch('/api/connection');
    state.connection = data;
    if (data.connected && data.backend && BACKEND_DEFAULTS[data.backend]) {
      state.connectBackend = data.backend;
    } else if (!data.connected && data.saved_backends?.length > 0 && BACKEND_DEFAULTS[data.saved_backends[0].backend]) {
      state.connectBackend = data.saved_backends[0].backend;
    }
    renderConnectState();
    return data;
  } catch (_) {
    return state.connection;
  }
}

async function submitConnect(e) {
  e.preventDefault();
  setConnectError('');
  const b = state.connectBackend;
  const payload = {
    backend: b,
    base_url: (dom.connUrl?.value || '').trim(),
    remember: Boolean(dom.connRemember?.checked),
  };
  if (b === 'langfuse') {
    payload.public_key = ($('conn-public-key')?.value || '').trim();
    payload.secret_key = ($('conn-secret-key')?.value || '').trim();
  } else if (b === 'langsmith') {
    payload.api_key = ($('conn-api-key')?.value || '').trim();
    payload.project = (dom.connProject?.value || '').trim();
  } else if (b === 'mlflow') {
    payload.token = ($('conn-mlflow-token')?.value || '').trim();
    payload.experiment_id = (dom.connExperiment?.value || '').trim();
  } else if (b === 'tempo') {
    payload.token = ($('conn-tempo-token')?.value || '').trim();
  } else if (b === 'clickhouse') {
    payload.database = (dom.connDatabase?.value || '').trim();
    payload.table = (dom.connTable?.value || '').trim();
    payload.user = (dom.connUser?.value || '').trim();
    payload.password = ($('conn-password')?.value || '').trim();
  } else if (b === 'langfuse-ch') {
    payload.project_id = (dom.connProjectId?.value || '').trim();
    payload.database = (dom.connDatabase?.value || '').trim();
    payload.user = (dom.connUser?.value || '').trim();
    payload.password = ($('conn-password')?.value || '').trim();
  }

  if (dom.connectSubmit) {
    dom.connectSubmit.disabled = true;
    dom.connectSubmit.textContent = 'Connecting…';
  }
  try {
    const res = await apiFetch('/api/connect', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    clearConnectSecretInputs();
    state.connection = res;
    state.remoteTraces = Array.isArray(res.traces) ? res.traces : [];
    renderConnectState();
    showBanner(`Connected to ${BACKEND_DEFAULTS[b]?.label || b} (${state.remoteTraces.length} recent traces)`);
  } catch (err) {
    setConnectError(err.message || 'Connection failed');
  } finally {
    if (dom.connectSubmit) {
      dom.connectSubmit.disabled = false;
      dom.connectSubmit.textContent = 'Connect & List Traces';
    }
  }
}

async function refreshRemoteTraces() {
  if (!state.connection.connected) return;
  setConnectError('');
  if (dom.connectRefreshBtn) dom.connectRefreshBtn.disabled = true;
  try {
    const res = await apiFetch('/api/traces?limit=25');
    state.remoteTraces = Array.isArray(res.traces) ? res.traces : [];
    renderTracePicker();
  } catch (err) {
    setConnectError(`Could not refresh traces: ${err.message}`);
  } finally {
    if (dom.connectRefreshBtn) dom.connectRefreshBtn.disabled = false;
  }
}

function renderTracePicker() {
  if (!dom.tracePickerList) return;
  const q = (state.remoteTracesFilter || '').trim().toLowerCase();
  const rows = (state.remoteTraces || []).filter((t) => {
    if (!q) return true;
    return String(t.trace_id || '').toLowerCase().includes(q) || String(t.name || '').toLowerCase().includes(q);
  });

  if (rows.length === 0) {
    const empty = el('div', 'trace-picker-empty', q ? 'No matching traces.' : 'No recent traces returned — paste a Trace ID above to load directly.');
    dom.tracePickerList.replaceChildren(empty);
    return;
  }

  const frag = document.createDocumentFragment();
  for (const t of rows) {
    const btn = el('button', 'trace-picker-row');
    btn.type = 'button';
    const main = el('div', 'trace-picker-main');
    main.appendChild(el('span', 'trace-picker-name', t.name || t.trace_id));
    main.appendChild(el('span', 'trace-picker-id', t.trace_id));
    const meta = el('div', 'trace-picker-meta');
    if (t.span_count > 0) meta.appendChild(el('span', '', `${t.span_count} spans`));
    if (t.cost_usd > 0) meta.appendChild(el('span', '', formatUSD(t.cost_usd)));
    if (t.start_time) meta.appendChild(el('span', '', new Date(t.start_time).toLocaleString()));
    btn.append(main, meta);
    btn.addEventListener('click', () => loadRemoteTrace(t.trace_id));
    frag.appendChild(btn);
  }
  dom.tracePickerList.replaceChildren(frag);
}

function formatETASec(sec) {
  const s = Math.max(0, Math.round(Number(sec) || 0));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  const rem = s % 60;
  if (m < 60) return rem > 0 ? `${m}m ${rem}s` : `${m}m`;
  const h = Math.floor(m / 60);
  const remM = m % 60;
  return remM > 0 ? `${h}h ${remM}m` : `${h}h`;
}

function renderLoadProgress(prog, startedAtMs) {
  if (!dom.traceLoadProgress) return;
  const elapsedSec = Math.max(0, Math.round(((prog?.elapsed_ms ?? (Date.now() - startedAtMs)) || 0) / 1000));
  const pct = typeof prog?.percent === 'number' ? prog.percent : -1;

  if (dom.traceLoadMessage) {
    dom.traceLoadMessage.textContent = prog?.message || 'Fetching trace headers…';
  }
  if (dom.traceLoadPct) {
    dom.traceLoadPct.textContent = pct >= 0 ? `${pct}%` : `${elapsedSec}s`;
  }
  if (dom.traceLoadCancel) {
    dom.traceLoadCancel.textContent = prog?.spans_fetched > 0 ? 'Stop & Checkpoint' : 'Cancel';
  }
  if (dom.traceLoadFill) {
    if (pct >= 0) {
      dom.traceLoadFill.classList.remove('indeterminate');
      dom.traceLoadFill.style.width = `${Math.min(100, Math.max(2, pct))}%`;
    } else {
      dom.traceLoadFill.classList.add('indeterminate');
      dom.traceLoadFill.style.width = '';
    }
  }
  if (dom.traceLoadMeta) {
    const parts = [];
    if (prog?.pages_fetched > 0) {
      parts.push(prog.total_pages > 0 ? `Pages: ${prog.pages_fetched}/${prog.total_pages}` : `Pages: ${prog.pages_fetched}`);
    }
    if (prog?.spans_fetched > 0) {
      parts.push(prog.total_spans > 0 ? `Spans: ${prog.spans_fetched.toLocaleString()}/${prog.total_spans.toLocaleString()}` : `Spans: ${prog.spans_fetched.toLocaleString()}`);
    }
    if (prog?.page_size > 0) {
      parts.push(`Page size: ${prog.page_size}`);
    }
    parts.push(`Elapsed: ${formatETASec(elapsedSec)}`);
    if (prog?.eta_seconds > 0) {
      parts.push(`ETA: ~${formatETASec(prog.eta_seconds)}`);
    }
    if (elapsedSec >= 5 && !prog?.cache_hit) {
      parts.push('Upstream backend is taking time — progress is checkpointed');
    }
    dom.traceLoadMeta.textContent = parts.join(' · ');
  }
}

function stopLoadProgressPolling() {
  if (state.loadPollTimer) {
    clearInterval(state.loadPollTimer);
    state.loadPollTimer = null;
  }
  state.loadAbortCtrl = null;
  if (dom.traceLoadProgress) dom.traceLoadProgress.classList.add('hidden');
}

function showPartialTraceBanner(traceId, spanCount, expectedSpans = 0) {
  recordClientDiagnostic({
    kind: 'partial_load',
    routeOrCmd: '/api/profile',
    message: `Partial trace loaded (${spanCountBucket(spanCount)} spans${expectedSpans > 0 ? `, expected ${spanCountBucket(expectedSpans)}` : ''})`,
  });
  if (!dom.statusBanner) return;
  if (state.bannerTimer) {
    clearTimeout(state.bannerTimer);
    state.bannerTimer = null;
  }
  dom.statusBanner.classList.remove('hidden', 'error', 'success');
  dom.statusBanner.classList.add('warning');
  let detail;
  if (expectedSpans > 0) {
    const pct = Math.min(99, Math.max(1, Math.floor((spanCount * 100) / expectedSpans)));
    detail = `${spanCount.toLocaleString()} / ${expectedSpans.toLocaleString()} spans (${pct}%) loaded & checkpointed`;
  } else {
    detail = `${spanCount.toLocaleString()} spans loaded & checkpointed`;
  }
  const msg = el('span', 'banner-text', `Partial trace ${traceId} (${detail}).`);
  const btn = el('button', 'btn btn-subtle btn-xs', 'Continue Loading');
  btn.type = 'button';
  btn.addEventListener('click', () => {
    openConnectModal();
    loadRemoteTrace(traceId);
  });
  const reportBtn = el('button', 'btn btn-subtle btn-xs', 'Report issue');
  reportBtn.type = 'button';
  reportBtn.addEventListener('click', () => {
    dom.statusBanner.classList.add('hidden');
    openFeedbackModal('report');
  });
  dom.statusBanner.replaceChildren(msg, btn, reportBtn);
}

async function loadRemoteTrace(traceId, opts = {}) {
  const id = String(traceId || '').trim();
  const isFast = Boolean(opts.fast);
  if (!id) {
    setConnectError('Enter a trace ID to load.');
    return;
  }
  setConnectError('');
  if (state.loadAbortCtrl) {
    state.loadAbortCtrl.abort();
  }
  const ctrl = new AbortController();
  state.loadAbortCtrl = ctrl;
  const startedAtMs = Date.now();

  if (dom.traceIdLoadBtn) {
    dom.traceIdLoadBtn.disabled = true;
    dom.traceIdLoadBtn.textContent = isFast ? 'Load Trace' : 'Loading…';
  }
  if (dom.traceIdFastBtn) {
    dom.traceIdFastBtn.disabled = true;
    dom.traceIdFastBtn.textContent = isFast ? 'Scanning…' : 'Fast (~3s)';
  }
  dom.tracePickerList?.querySelectorAll('button').forEach((b) => {
    b.disabled = true;
  });
  if (dom.traceLoadProgress) {
    dom.traceLoadProgress.classList.remove('hidden');
    renderLoadProgress({ message: isFast ? `Running fast triage for ${id}…` : `Connecting for trace ${id}…`, percent: -1, elapsed_ms: 0 }, startedAtMs);
  }

  let pollInFlight = false;
  state.loadPollTimer = setInterval(async () => {
    if (pollInFlight) return;
    pollInFlight = true;
    try {
      const prog = await apiFetch('/api/traces/progress');
      if (prog && (prog.active || prog.trace_id === id)) {
        renderLoadProgress(prog, startedAtMs);
      } else {
        renderLoadProgress({ message: `Fetching trace ${id}…`, percent: -1 }, startedAtMs);
      }
    } catch (_) {
      renderLoadProgress({ message: `Fetching trace ${id}…`, percent: -1 }, startedAtMs);
    } finally {
      pollInFlight = false;
    }
  }, 350);

  try {
    const summary = await apiFetch('/api/traces/load', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ trace_id: id, fast: isFast }),
      signal: ctrl.signal,
    });
    stopLoadProgressPolling();
    if (isFast && summary.approximate) {
      const errIds = (summary.anomalies || []).filter((a) => a.span_id).map((a) => `${a.kind}:${a.span_id}`).slice(0, 3);
      const detail = errIds.length > 0 ? ` · bookmarks: ${errIds.join(', ')}` : '';
      showBanner(`Fast triage ${id}: ${(summary.span_count || 0).toLocaleString()} spans · ${summary.error_count || 0} errors · ${formatUSD(summary.cost_usd || 0)}${detail}`);
      return;
    }
    state.activeEpisodeId = null;
    state.flameMode = 'time';
    state.flameModeUserSet = false;
    state.flameLoaded = false;
    state.flameLoadedKey = null;
    state.flowLoadedKey = null;
    state.connection.has_trace = (summary.span_count || 0) > 0;
    state.connection.trace_id = id;
    closeConnectModal();
    closeInspector();
    await loadAll();
    if (summary.partial) {
      showPartialTraceBanner(id, summary.span_count || 0, summary.expected_spans || 0);
    } else {
      showBanner(`Loaded trace ${id} (${summary.span_count || 0} spans)`);
    }
  } catch (err) {
    stopLoadProgressPolling();
    if (err && err.name === 'AbortError') {
      showBanner(`Stopped loading trace ${id} — fetched pages remain checkpointed on disk.`, 'warning');
    } else {
      setConnectError(`Failed to load trace ${id}: ${err.message}`);
    }
  } finally {
    stopLoadProgressPolling();
    if (dom.traceIdLoadBtn) {
      dom.traceIdLoadBtn.disabled = false;
      dom.traceIdLoadBtn.textContent = 'Load Trace';
    }
    if (dom.traceIdFastBtn) {
      dom.traceIdFastBtn.disabled = false;
      dom.traceIdFastBtn.textContent = 'Fast (~3s)';
    }
    dom.tracePickerList?.querySelectorAll('button').forEach((b) => {
      b.disabled = false;
    });
  }
}

async function disconnectBackend(forget, backend) {
  setConnectError('');
  try {
    const res = await apiFetch('/api/disconnect', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ forget: Boolean(forget), backend: backend || '' }),
    });
    state.connection = res;
    if (!res.connected) {
      state.remoteTraces = [];
    }
    renderConnectState();
    showBanner(forget ? 'Disconnected and removed saved credentials.' : 'Disconnected from backend.');
  } catch (err) {
    setConnectError(err.message || 'Disconnect failed');
  }
}

function safeOpenGitHub(url) {
  const target = String(url || '').trim();
  if (!target.startsWith(`${GITHUB_REPO_URL}/`)) {
    showBanner('Refused to open non-repository URL.', true);
    return;
  }
  window.open(target, '_blank', 'noopener,noreferrer');
}

async function copyTextToClipboard(text, successMsg) {
  try {
    if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
      await navigator.clipboard.writeText(text);
    } else {
      const ta = el('textarea', 'hidden');
      ta.value = text;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      ta.remove();
    }
    showBanner(successMsg || 'Copied to clipboard.');
  } catch (err) {
    showBanner(`Copy failed: ${err.message}`, true);
  }
}

function downloadJSONFile(filename, data) {
  try {
    const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  } catch (err) {
    showBanner(`Download failed: ${err.message}`, true);
  }
}

function formatByteSize(text) {
  const bytes = new Blob([text]).size;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${bytes} B`;
}

function buildEffectiveDiagBundle() {
  const note = sanitizeDiagMessage(dom.reportNote?.value || '', 1000);
  if (state.diagBundle) {
    const serverEvents = Array.isArray(state.diagBundle.events) ? state.diagBundle.events : [];
    const newerClient = state.clientDiagnostics.filter((ev) => (clientEventSeq.get(ev) || 0) > state.diagBundleClientSeq);
    const events = serverEvents.length > 0 ? serverEvents.concat(newerClient) : state.clientDiagnostics.slice();
    return {
      ...state.diagBundle,
      user_note: note,
      events,
    };
  }
  return {
    schema: 'seismo.diagnostics/v1',
    generated_at: new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'),
    env: {},
    user_note: note,
    events: state.clientDiagnostics.slice(),
    latest_crash: null,
    crash_count: 0,
    github_issue_url: `${GITHUB_REPO_URL}/issues/new?template=bug_report.md&labels=bug`,
  };
}

function buildClientGitHubIssueURL(bundle) {
  const note = String(bundle?.user_note || '').trim();
  const serverURL = String(bundle?.github_issue_url || '');
  if (!note && serverURL.startsWith(`${GITHUB_REPO_URL}/`) && serverURL.length <= GITHUB_ISSUE_MAX_URL) {
    return serverURL;
  }
  const events = Array.isArray(bundle?.events) ? bundle.events : [];
  const latest = events[events.length - 1] || null;
  const titleBase = stripTrailingHighSurrogate(
    (latest ? `[Bug] ${latest.kind}: ${latest.message}` : '[Bug] Issue report').slice(0, 90)
  );
  const env = bundle?.env || {};
  const lines = [
    '### Summary',
    note || '(No additional notes provided.)',
    '',
    '### Environment',
    `- Version: ${env.version || 'unknown'} (${env.commit || 'dev'})`,
    `- Platform: ${env.os || 'unknown'}/${env.arch || 'unknown'} · Go ${env.go_version || 'unknown'}`,
    `- Schema: ${bundle?.schema || 'seismo.diagnostics/v1'}`,
  ];
  if (bundle?.crash_count > 0 && bundle?.latest_crash) {
    lines.push(
      '',
      '### Latest Crash',
      `- Surface: ${bundle.latest_crash.surface || 'unknown'} (${bundle.latest_crash.command || ''})`,
      `- Message: ${bundle.latest_crash.message || ''}`
    );
  }
  if (events.length > 0) {
    lines.push('', `### Recent Events (${events.length})`);
    events.slice(-8).forEach((ev) => {
      lines.push(`- \`${ev.timestamp || ''}\` [${ev.surface || ''}/${ev.kind || ''}] ${ev.route_or_cmd || ''}: ${ev.message || ''}`);
    });
  }
  const basePrefix = `${GITHUB_REPO_URL}/issues/new?template=bug_report.md&labels=bug&title=${encodeURIComponent(titleBase)}&body=`;
  const remaining = Math.max(0, GITHUB_ISSUE_MAX_URL - basePrefix.length);
  const suffix = '\n\n_(truncated — attach downloaded JSON for full details)_';
  let content = lines.join('\n');
  let body = content;
  while (encodeURIComponent(body).length > remaining && content.length > 40) {
    content = stripTrailingHighSurrogate(content.slice(0, Math.floor(content.length * 0.85)));
    body = `${content}${suffix}`;
  }
  return `${basePrefix}${encodeURIComponent(body)}`;
}

function openFeedbackModal(tab = 'report') {
  if (!dom.feedbackModal) return;
  dom.feedbackModal.classList.remove('hidden');
  setFeedbackTab(tab === 'analytics' ? 'analytics' : 'report');
}

function closeFeedbackModal() {
  if (!dom.feedbackModal) return;
  dom.feedbackModal.classList.add('hidden');
}

function setFeedbackTab(tab) {
  state.feedbackTab = tab === 'analytics' ? 'analytics' : 'report';
  const isReport = state.feedbackTab === 'report';
  if (dom.feedbackTabReport) {
    dom.feedbackTabReport.classList.toggle('active', isReport);
    dom.feedbackTabReport.setAttribute('aria-selected', isReport ? 'true' : 'false');
  }
  if (dom.feedbackTabAnalytics) {
    dom.feedbackTabAnalytics.classList.toggle('active', !isReport);
    dom.feedbackTabAnalytics.setAttribute('aria-selected', !isReport ? 'true' : 'false');
  }
  if (dom.feedbackPanelReport) dom.feedbackPanelReport.classList.toggle('hidden', !isReport);
  if (dom.feedbackPanelAnalytics) dom.feedbackPanelAnalytics.classList.toggle('hidden', isReport);

  if (isReport) {
    renderReportTab();
    loadDiagnosticsBundle();
  } else {
    renderAnalyticsTab();
    loadAnalyticsSummary();
  }
}

async function loadDiagnosticsBundle() {
  if (state.diagLoading) return;
  state.diagLoading = true;
  const fetchStartSeq = state.clientDiagSeq;
  try {
    const bundle = await apiFetch('/api/diagnostics/bundle');
    state.diagBundle = bundle;
    state.diagBundleClientSeq = fetchStartSeq;
    if ((bundle?.events?.length || 0) > 0 || (bundle?.crash_count || 0) > 0) {
      state.hasSessionDiagEvent = true;
      updateFeedbackDot();
    }
  } catch (_) {
    // Keep local clientDiagnostics fallback when server bundle is unreachable.
  } finally {
    state.diagLoading = false;
    if (dom.feedbackModal && !dom.feedbackModal.classList.contains('hidden') && state.feedbackTab === 'report') {
      renderReportTab();
    }
  }
}

function renderReportTab() {
  const bundle = buildEffectiveDiagBundle();
  const events = Array.isArray(bundle.events) ? bundle.events : [];

  if (dom.reportCrashBanner) {
    if (bundle.crash_count > 0 && bundle.latest_crash) {
      dom.reportCrashBanner.textContent = `${bundle.crash_count} saved crash report(s) found — latest: ${bundle.latest_crash.command || bundle.latest_crash.surface || 'unknown'}: ${bundle.latest_crash.message || ''}`;
      dom.reportCrashBanner.classList.remove('hidden');
    } else {
      dom.reportCrashBanner.classList.add('hidden');
      dom.reportCrashBanner.textContent = '';
    }
  }

  if (dom.reportEventsCount) {
    dom.reportEventsCount.textContent = `${events.length} event${events.length === 1 ? '' : 's'}`;
  }

  if (dom.reportEventsList) {
    if (events.length === 0) {
      dom.reportEventsList.replaceChildren(
        el('div', 'empty-state', 'No errors recorded in this session — you can still share feedback.')
      );
    } else {
      dom.reportEventsList.replaceChildren(
        ...events.slice().reverse().map((ev) => {
          const row = el('div', `diag-event-row kind-${ev.kind || 'js_error'}`);
          const top = el('div', 'diag-event-top');
          const badges = el('div', 'diag-event-badges');
          badges.append(
            el('span', ev.kind === 'partial_load' ? 'badge badge-warn' : 'badge badge-error', ev.kind || 'error'),
            el('span', 'mono-pill', ev.surface || 'ui-client')
          );
          if (ev.route_or_cmd) badges.append(el('span', 'mono-pill', ev.route_or_cmd));
          top.append(badges, el('span', 'muted-hint mono', ev.timestamp || ''));
          row.append(top, el('div', 'diag-event-msg', ev.message || '(no message)'));
          return row;
        })
      );
    }
  }

  const jsonText = JSON.stringify(bundle, null, 2);
  if (dom.reportPreview) dom.reportPreview.textContent = jsonText;
  if (dom.reportPreviewMeta) dom.reportPreviewMeta.textContent = formatByteSize(jsonText);
}

async function clearDiagnosticsEvents() {
  state.clientDiagnostics = [];
  state.diagBundleClientSeq = state.clientDiagSeq;
  state.hasSessionDiagEvent = false;
  updateFeedbackDot();
  try {
    await apiFetch('/api/diagnostics/clear', { method: 'POST' });
    state.diagBundle = null;
    await loadDiagnosticsBundle();
    showBanner('Cleared diagnostic events.');
  } catch (err) {
    state.diagBundle = null;
    renderReportTab();
    showBanner(`Cleared local events (server clear failed: ${err.message})`, 'warning');
  }
}

async function loadAnalyticsSummary() {
  if (state.analyticsLoading) return;
  state.analyticsLoading = true;
  try {
    state.analyticsResp = await apiFetch('/api/analytics/summary');
  } catch (err) {
    showBanner(`Failed to load tool analytics: ${err.message}`, true);
  } finally {
    state.analyticsLoading = false;
    if (dom.feedbackModal && !dom.feedbackModal.classList.contains('hidden') && state.feedbackTab === 'analytics') {
      renderAnalyticsTab();
    }
  }
}

async function toggleAnalyticsEnabled(enabled) {
  const prev = Boolean(state.analyticsResp?.status?.enabled);
  try {
    const res = await apiFetch('/api/analytics/settings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ enabled: Boolean(enabled) }),
    });
    if (state.analyticsResp) {
      state.analyticsResp.status = res.status;
    } else {
      state.analyticsResp = { shared_mode: Boolean(res.shared_mode), status: res.status, summary: null };
    }
    showBanner(enabled ? 'Local tool analytics recording enabled.' : 'Local tool analytics recording paused.');
    await loadAnalyticsSummary();
  } catch (err) {
    if (dom.analyticsEnabledChk) dom.analyticsEnabledChk.checked = prev;
    showBanner(`Failed to update analytics setting: ${err.message}`, true);
  }
}

async function clearAnalyticsHistory() {
  try {
    const res = await apiFetch('/api/analytics/clear', { method: 'POST' });
    showBanner(`Cleared tool analytics history (${res.removed || 0} file(s) removed).`);
    await loadAnalyticsSummary();
  } catch (err) {
    showBanner(`Failed to clear analytics history: ${err.message}`, true);
  }
}

function renderAnalyticsTab() {
  const resp = state.analyticsResp;
  const status = resp?.status || {};
  const shared = Boolean(resp?.shared_mode);
  const summary = resp?.summary || null;

  if (dom.analyticsEnabledChk) {
    dom.analyticsEnabledChk.checked = Boolean(status.enabled);
    dom.analyticsEnabledChk.disabled = shared || Boolean(status.env_disabled);
  }
  if (dom.analyticsEnvBadge) {
    if (shared) {
      dom.analyticsEnvBadge.textContent = 'Shared mode (disabled)';
      dom.analyticsEnvBadge.classList.remove('hidden');
    } else if (status.env_disabled) {
      dom.analyticsEnvBadge.textContent = `Disabled by ${status.env_reason || 'environment'}`;
      dom.analyticsEnvBadge.classList.remove('hidden');
    } else {
      dom.analyticsEnvBadge.classList.add('hidden');
      dom.analyticsEnvBadge.textContent = '';
    }
  }
  if (dom.analyticsClearBtn) {
    dom.analyticsClearBtn.disabled = shared;
  }
  if (dom.analyticsSharedNotice) {
    dom.analyticsSharedNotice.classList.toggle('hidden', !shared);
  }
  if (dom.analyticsDashboard) {
    dom.analyticsDashboard.classList.toggle('hidden', shared);
  }
  if (dom.analyticsShareSection) {
    dom.analyticsShareSection.classList.toggle('hidden', shared);
  }
  if (shared) return;

  if (!summary) {
    if (dom.analyticsKpis) dom.analyticsKpis.replaceChildren(el('div', 'empty-state', state.analyticsLoading ? 'Loading local tool analytics…' : 'No analytics summary available.'));
    if (dom.analyticsToolsList) dom.analyticsToolsList.replaceChildren();
    if (dom.analyticsTransitionsList) dom.analyticsTransitionsList.replaceChildren();
    if (dom.analyticsSequencesList) dom.analyticsSequencesList.replaceChildren();
    if (dom.analyticsPreview) dom.analyticsPreview.textContent = '';
    if (dom.analyticsPreviewMeta) dom.analyticsPreviewMeta.textContent = '0 B';
    if (dom.analyticsGithubBtn) dom.analyticsGithubBtn.disabled = true;
    return;
  }

  const unusedTools = Array.isArray(summary.unused_tools) ? summary.unused_tools : [];
  if (dom.analyticsKpis) {
    const kpis = [
      { label: 'Sessions', value: String(summary.total_sessions || 0), sub: `MCP ${summary.mcp_sessions || 0} · CLI ${summary.cli_sessions || 0}` },
      { label: 'Total Calls', value: String(summary.total_calls || 0), sub: status.enabled ? 'recording locally' : 'recording paused' },
      { label: 'Avg Calls / Session', value: Number(summary.avg_calls_per_session || 0).toFixed(1), sub: 'last 100 exported' },
      { label: 'Unused Tools', value: String(unusedTools.length), sub: `of ${(summary.by_tool || []).length || 10} tools` },
    ];
    dom.analyticsKpis.replaceChildren(
      ...kpis.map((k) => {
        const card = el('div', 'analytics-kpi-card');
        card.append(
          el('span', 'kpi-label', k.label),
          el('span', 'analytics-kpi-value', k.value),
          el('span', 'analytics-kpi-sub', k.sub)
        );
        return card;
      })
    );
  }

  if (dom.analyticsUnusedMeta) {
    dom.analyticsUnusedMeta.textContent = unusedTools.length > 0
      ? `${unusedTools.length} unused`
      : 'All tools used';
  }

  if (dom.analyticsToolsList) {
    const tools = Array.isArray(summary.by_tool) ? summary.by_tool : [];
    const maxCalls = Math.max(1, ...tools.map((t) => Number(t.calls || 0)));
    if (tools.length === 0) {
      dom.analyticsToolsList.replaceChildren(el('div', 'empty-state', 'No tool calls recorded yet.'));
    } else {
      dom.analyticsToolsList.replaceChildren(
        ...tools.map((t) => {
          const calls = Number(t.calls || 0);
          const unused = calls === 0;
          const row = el('div', unused ? 'analytics-tool-row unused' : 'analytics-tool-row');
          const bar = document.createElement('progress');
          bar.className = 'analytics-tool-bar';
          bar.max = maxCalls;
          bar.value = calls;

          const meta = el('div', 'analytics-tool-meta');
          if (unused) {
            meta.append(el('span', 'badge', 'unused'), el('span', '', '0'));
          } else {
            const parts = [`${calls} (${Number(t.session_pct || 0).toFixed(0)}%)`];
            if (t.avg_duration_ms > 0) parts.push(formatDurationMs(t.avg_duration_ms));
            meta.append(el('span', '', parts.join(' · ')));
            if ((t.error_count || 0) > 0) {
              meta.append(el('span', 'badge badge-error', `${t.error_count} err`));
            }
          }
          row.append(el('span', 'analytics-tool-name', t.tool || ''), bar, meta);
          return row;
        })
      );
    }
  }

  if (dom.analyticsTransitionsList) {
    const transitions = Array.isArray(summary.top_transitions) ? summary.top_transitions : [];
    if (transitions.length === 0) {
      dom.analyticsTransitionsList.replaceChildren(el('div', 'empty-state', 'No transitions yet.'));
    } else {
      dom.analyticsTransitionsList.replaceChildren(
        ...transitions.map((tr) => {
          const row = el('div', 'analytics-compact-row');
          row.append(
            el('span', 'analytics-compact-label', `${tr.from || ''} → ${tr.to || ''}`),
            el('span', 'mono-pill', String(tr.count || 0))
          );
          return row;
        })
      );
    }
  }

  if (dom.analyticsSequencesList) {
    const sequences = Array.isArray(summary.top_sequences) ? summary.top_sequences : [];
    if (sequences.length === 0) {
      dom.analyticsSequencesList.replaceChildren(el('div', 'empty-state', 'No sequences yet.'));
    } else {
      dom.analyticsSequencesList.replaceChildren(
        ...sequences.map((seq) => {
          const row = el('div', 'analytics-compact-row');
          row.append(
            el('span', 'analytics-compact-label', seq.sequence || ''),
            el('span', 'mono-pill', String(seq.count || 0))
          );
          return row;
        })
      );
    }
  }

  const jsonText = JSON.stringify(summary, null, 2);
  if (dom.analyticsPreview) dom.analyticsPreview.textContent = jsonText;
  if (dom.analyticsPreviewMeta) dom.analyticsPreviewMeta.textContent = formatByteSize(jsonText);
  if (dom.analyticsGithubBtn) dom.analyticsGithubBtn.disabled = !summary.share_url;
}

function renderBootFallback(err) {
  recordClientDiagnostic({
    kind: 'js_error',
    routeOrCmd: 'init',
    message: err?.message || String(err || 'UI failed to initialize'),
    stack: err?.stack || '',
  });
  const panel = el('div', 'boot-error-panel');
  panel.setAttribute('role', 'alert');
  panel.append(
    el('h1', 'boot-error-title', 'seismo failed to initialize'),
    el('p', 'boot-error-msg', sanitizeDiagMessage(err?.message || String(err || 'Unknown bootstrap error'), 400))
  );
  const actions = el('div', 'boot-error-actions');
  const reportBtn = el('button', 'btn btn-primary', 'Report issue');
  reportBtn.type = 'button';
  reportBtn.addEventListener('click', () => {
    if (dom.feedbackModal) {
      openFeedbackModal('report');
    } else {
      downloadJSONFile('seismo-diagnostics.json', buildEffectiveDiagBundle());
    }
  });
  const reloadBtn = el('button', 'btn btn-subtle', 'Reload');
  reloadBtn.type = 'button';
  reloadBtn.addEventListener('click', () => window.location.reload());
  actions.append(reportBtn, reloadBtn);
  panel.append(actions);
  document.body.prepend(panel);
}

function registerGlobalErrorHandlers() {
  window.addEventListener('error', (event) => {
    recordClientDiagnostic({
      kind: 'js_error',
      routeOrCmd: event?.filename || 'window',
      message: event?.message || event?.error?.message || 'Uncaught script error',
      stack: event?.error?.stack || '',
    });
  });
  window.addEventListener('unhandledrejection', (event) => {
    const reason = event?.reason;
    recordClientDiagnostic({
      kind: 'unhandled_rejection',
      routeOrCmd: 'promise',
      message: reason?.message || String(reason || 'Unhandled promise rejection'),
      stack: reason?.stack || '',
    });
  });
}

function isTypingTarget(target) {
  if (!target) return false;
  const tag = target.tagName;
  return tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || target.isContentEditable;
}

function bindEvents() {
  if (dom.tabNav) {
    dom.tabNav.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-tab]');
      if (btn) setActiveTab(btn.dataset.tab);
    });
  }

  if (dom.graphModeState) {
    dom.graphModeState.addEventListener('click', () => setGraphMode('state'));
  }
  if (dom.graphModeFlow) {
    dom.graphModeFlow.addEventListener('click', () => setGraphMode('flow'));
  }
  if (dom.flowFoldChk) {
    dom.flowFoldChk.addEventListener('change', () => {
      state.flowFold = Boolean(dom.flowFoldChk.checked);
      loadContextFlow({ force: true });
    });
  }
  if (dom.flowResetBtn) {
    dom.flowResetBtn.addEventListener('click', () => {
      if (state.flowCtrl && typeof state.flowCtrl.resetZoom === 'function') {
        state.flowCtrl.resetZoom();
      }
    });
  }

  document.querySelectorAll('[data-currency]').forEach((btn) => {
    btn.addEventListener('click', () => setFlameMode(btn.dataset.currency));
  });

  if (dom.flameResetBtn) {
    dom.flameResetBtn.addEventListener('click', () => {
      if (state.flameCtrl && typeof state.flameCtrl.resetZoom === 'function') {
        state.flameCtrl.resetZoom();
      }
    });
  }

  document.querySelectorAll('[data-metric]').forEach((btn) => {
    btn.addEventListener('click', () => selectHotspotMetric(btn.dataset.metric));
  });

  if (dom.clearEpisodeBtn) {
    dom.clearEpisodeBtn.addEventListener('click', () => selectEpisode(null, { userCleared: true }));
  }

  if (dom.sqlRunBtn) {
    dom.sqlRunBtn.addEventListener('click', () => runSQLQuery());
  }

  if (dom.sqlInput) {
    dom.sqlInput.addEventListener('keydown', (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
        e.preventDefault();
        runSQLQuery();
      }
    });
  }

  if (dom.inspectorClose) {
    dom.inspectorClose.addEventListener('click', () => closeInspector());
  }

  if (dom.sliceLoadBtn) {
    dom.sliceLoadBtn.addEventListener('click', () => loadSpanSlice());
  }

  if (dom.themeToggle) {
    dom.themeToggle.addEventListener('click', () => {
      applyTheme(state.theme === 'dark' ? 'light' : 'dark');
    });
  }

  if (dom.feedbackBtn) {
    dom.feedbackBtn.addEventListener('click', () => openFeedbackModal(state.feedbackTab));
  }
  if (dom.feedbackClose) {
    dom.feedbackClose.addEventListener('click', () => closeFeedbackModal());
  }
  if (dom.feedbackDoneBtn) {
    dom.feedbackDoneBtn.addEventListener('click', () => closeFeedbackModal());
  }
  if (dom.feedbackModal) {
    dom.feedbackModal.addEventListener('click', (e) => {
      if (e.target === dom.feedbackModal) closeFeedbackModal();
    });
  }
  if (dom.feedbackTabs) {
    dom.feedbackTabs.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-feedback-tab]');
      if (btn) setFeedbackTab(btn.dataset.feedbackTab);
    });
  }
  if (dom.reportNote) {
    dom.reportNote.addEventListener('input', () => {
      const bundle = buildEffectiveDiagBundle();
      const jsonText = JSON.stringify(bundle, null, 2);
      if (dom.reportPreview) dom.reportPreview.textContent = jsonText;
      if (dom.reportPreviewMeta) dom.reportPreviewMeta.textContent = formatByteSize(jsonText);
    });
  }
  if (dom.reportGithubBtn) {
    dom.reportGithubBtn.addEventListener('click', () => {
      safeOpenGitHub(buildClientGitHubIssueURL(buildEffectiveDiagBundle()));
    });
  }
  if (dom.reportCopyBtn) {
    dom.reportCopyBtn.addEventListener('click', () => {
      copyTextToClipboard(JSON.stringify(buildEffectiveDiagBundle(), null, 2), 'Diagnostic report copied to clipboard.');
    });
  }
  if (dom.reportDownloadBtn) {
    dom.reportDownloadBtn.addEventListener('click', () => {
      downloadJSONFile('seismo-diagnostics.json', buildEffectiveDiagBundle());
    });
  }
  if (dom.reportClearBtn) {
    dom.reportClearBtn.addEventListener('click', () => clearDiagnosticsEvents());
  }
  if (dom.analyticsEnabledChk) {
    dom.analyticsEnabledChk.addEventListener('change', () => {
      toggleAnalyticsEnabled(Boolean(dom.analyticsEnabledChk.checked));
    });
  }
  if (dom.analyticsClearBtn) {
    dom.analyticsClearBtn.addEventListener('click', () => clearAnalyticsHistory());
  }
  if (dom.analyticsGithubBtn) {
    dom.analyticsGithubBtn.addEventListener('click', () => {
      const url = state.analyticsResp?.summary?.share_url;
      if (url) safeOpenGitHub(url);
    });
  }
  if (dom.analyticsCopyBtn) {
    dom.analyticsCopyBtn.addEventListener('click', () => {
      const summary = state.analyticsResp?.summary;
      if (!summary) return;
      copyTextToClipboard(JSON.stringify(summary, null, 2), 'Anonymized analytics JSON copied to clipboard.');
    });
  }
  if (dom.analyticsDownloadBtn) {
    dom.analyticsDownloadBtn.addEventListener('click', () => {
      const summary = state.analyticsResp?.summary;
      if (!summary) return;
      downloadJSONFile('seismo-tool-analytics.json', summary);
    });
  }

  if (dom.connectBtn) {
    dom.connectBtn.addEventListener('click', () => {
      openConnectModal();
      if (state.connection.connected && state.remoteTraces.length === 0) {
        refreshRemoteTraces();
      }
    });
  }
  if (dom.connectClose) {
    dom.connectClose.addEventListener('click', () => closeConnectModal());
  }
  if (dom.connectModal) {
    dom.connectModal.addEventListener('click', (e) => {
      if (e.target === dom.connectModal && state.connection.has_trace) {
        closeConnectModal();
      }
    });
  }
  if (dom.connectBackendTabs) {
    dom.connectBackendTabs.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-connect-backend]');
      if (btn) selectConnectBackend(btn.dataset.connectBackend);
    });
  }
  if (dom.connectForm) {
    dom.connectForm.addEventListener('submit', submitConnect);
  }
  if (dom.connUrl) {
    dom.connUrl.addEventListener('input', updateConnectSavedHint);
  }
  if (dom.connectRefreshBtn) {
    dom.connectRefreshBtn.addEventListener('click', () => refreshRemoteTraces());
  }
  if (dom.connectDisconnectBtn) {
    dom.connectDisconnectBtn.addEventListener('click', () => disconnectBackend(false, state.connection.backend));
  }
  if (dom.connectForgetBtn) {
    dom.connectForgetBtn.addEventListener('click', () => disconnectBackend(true, state.connection.backend));
  }
  if (dom.connSavedForgetBtn) {
    dom.connSavedForgetBtn.addEventListener('click', () => disconnectBackend(true, state.connectBackend));
  }
  if (dom.traceIdLoadBtn) {
    dom.traceIdLoadBtn.addEventListener('click', () => loadRemoteTrace(dom.traceIdInput?.value));
  }
  if (dom.traceIdFastBtn) {
    dom.traceIdFastBtn.addEventListener('click', () => loadRemoteTrace(dom.traceIdInput?.value, { fast: true }));
  }
  if (dom.traceLoadCancel) {
    dom.traceLoadCancel.addEventListener('click', () => {
      if (state.loadAbortCtrl) state.loadAbortCtrl.abort();
    });
  }
  if (dom.traceIdInput) {
    dom.traceIdInput.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        e.preventDefault();
        loadRemoteTrace(dom.traceIdInput.value);
      }
    });
  }
  if (dom.traceFilterInput) {
    dom.traceFilterInput.addEventListener('input', () => {
      state.remoteTracesFilter = dom.traceFilterInput.value;
      renderTracePicker();
    });
  }
  if (dom.connectUploadBtn && dom.uploadInput) {
    dom.connectUploadBtn.addEventListener('click', () => dom.uploadInput.click());
  }

  if (dom.uploadBtn && dom.uploadInput) {
    dom.uploadBtn.addEventListener('click', () => dom.uploadInput.click());
    dom.uploadInput.addEventListener('change', () => {
      const file = dom.uploadInput.files?.[0];
      if (file) uploadTraceFile(file);
      dom.uploadInput.value = '';
    });
  }

  document.body.addEventListener('dragover', (e) => {
    e.preventDefault();
    document.body.classList.add('drag-over');
  });
  document.body.addEventListener('dragleave', (e) => {
    if (e.target === document.body) {
      document.body.classList.remove('drag-over');
    }
  });
  document.body.addEventListener('drop', (e) => {
    e.preventDefault();
    document.body.classList.remove('drag-over');
    const file = e.dataTransfer?.files?.[0];
    if (file) uploadTraceFile(file);
  });

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      if (dom.feedbackModal && !dom.feedbackModal.classList.contains('hidden')) {
        closeFeedbackModal();
        return;
      }
      if (dom.connectModal && !dom.connectModal.classList.contains('hidden') && state.connection.has_trace) {
        closeConnectModal();
        return;
      }
      closeInspector();
      return;
    }
    if (e.metaKey || e.ctrlKey || e.altKey || isTypingTarget(e.target)) {
      return;
    }
    if (dom.feedbackModal && !dom.feedbackModal.classList.contains('hidden')) {
      return;
    }
    if (e.key >= '1' && e.key <= '6') {
      const idx = Number(e.key) - 1;
      if (TABS[idx]) setActiveTab(TABS[idx]);
      return;
    }
    if ((e.key === 't' || e.key === 'T') && state.activeTab === 'flamegraph') {
      const nextIdx = (CURRENCIES.indexOf(state.flameMode) + 1) % CURRENCIES.length;
      setFlameMode(CURRENCIES[nextIdx]);
    }
  });
}

function cacheDom() {
  dom.traceBadge = $('trace-badge');
  dom.kpiBar = $('kpi-bar');
  dom.connectBtn = $('connect-btn');
  dom.connectDot = $('connect-dot');
  dom.connectBtnLabel = $('connect-btn-label');
  dom.connectModal = $('connect-modal');
  dom.connectClose = $('connect-close');
  dom.connectStatusBar = $('connect-status-bar');
  dom.connectActiveBackend = $('connect-active-backend');
  dom.connectActiveUrl = $('connect-active-url');
  dom.connectActiveHint = $('connect-active-hint');
  dom.connectRefreshBtn = $('connect-refresh-btn');
  dom.connectDisconnectBtn = $('connect-disconnect-btn');
  dom.connectForgetBtn = $('connect-forget-btn');
  dom.connectBackendTabs = $('connect-backend-tabs');
  dom.connectForm = $('connect-form');
  dom.connUrl = $('conn-url');
  dom.connProject = $('conn-project');
  dom.connProjectId = $('conn-project-id');
  dom.connExperiment = $('conn-experiment');
  dom.connDatabase = $('conn-database');
  dom.connTable = $('conn-table');
  dom.connUser = $('conn-user');
  dom.connRemember = $('conn-remember');
  dom.connSavedHint = $('conn-saved-hint');
  dom.connSavedHintText = $('conn-saved-hint-text');
  dom.connSavedForgetBtn = $('conn-saved-forget-btn');
  dom.connectSubmit = $('connect-submit');
  dom.connectError = $('connect-error');
  dom.tracePickerSection = $('trace-picker-section');
  dom.traceIdInput = $('trace-id-input');
  dom.traceIdLoadBtn = $('trace-id-load-btn');
  dom.traceIdFastBtn = $('trace-id-fast-btn');
  dom.traceLoadProgress = $('trace-load-progress');
  dom.traceLoadMessage = $('trace-load-message');
  dom.traceLoadPct = $('trace-load-pct');
  dom.traceLoadCancel = $('trace-load-cancel');
  dom.traceLoadFill = $('trace-load-fill');
  dom.traceLoadMeta = $('trace-load-meta');
  dom.traceFilterInput = $('trace-filter-input');
  dom.tracePickerList = $('trace-picker-list');
  dom.connectUploadBtn = $('connect-upload-btn');
  dom.uploadBtn = $('upload-btn');
  dom.uploadInput = $('upload-input');
  dom.feedbackBtn = $('feedback-btn');
  dom.feedbackDot = $('feedback-dot');
  dom.feedbackModal = $('feedback-modal');
  dom.feedbackClose = $('feedback-close');
  dom.feedbackDoneBtn = $('feedback-done-btn');
  dom.feedbackTabs = $('feedback-tabs');
  dom.feedbackTabReport = $('feedback-tab-report');
  dom.feedbackTabAnalytics = $('feedback-tab-analytics');
  dom.feedbackPanelReport = $('feedback-panel-report');
  dom.feedbackPanelAnalytics = $('feedback-panel-analytics');
  dom.reportCrashBanner = $('report-crash-banner');
  dom.reportEventsCount = $('report-events-count');
  dom.reportEventsList = $('report-events-list');
  dom.reportNote = $('report-note');
  dom.reportPreviewMeta = $('report-preview-meta');
  dom.reportPreview = $('report-preview');
  dom.reportGithubBtn = $('report-github-btn');
  dom.reportCopyBtn = $('report-copy-btn');
  dom.reportDownloadBtn = $('report-download-btn');
  dom.reportClearBtn = $('report-clear-btn');
  dom.analyticsEnabledChk = $('analytics-enabled-chk');
  dom.analyticsEnvBadge = $('analytics-env-badge');
  dom.analyticsClearBtn = $('analytics-clear-btn');
  dom.analyticsSharedNotice = $('analytics-shared-notice');
  dom.analyticsDashboard = $('analytics-dashboard');
  dom.analyticsKpis = $('analytics-kpis');
  dom.analyticsUnusedMeta = $('analytics-unused-meta');
  dom.analyticsToolsList = $('analytics-tools-list');
  dom.analyticsTransitionsList = $('analytics-transitions-list');
  dom.analyticsSequencesList = $('analytics-sequences-list');
  dom.analyticsShareSection = $('analytics-share-section');
  dom.analyticsPreviewMeta = $('analytics-preview-meta');
  dom.analyticsPreview = $('analytics-preview');
  dom.analyticsGithubBtn = $('analytics-github-btn');
  dom.analyticsCopyBtn = $('analytics-copy-btn');
  dom.analyticsDownloadBtn = $('analytics-download-btn');
  dom.themeToggle = $('theme-toggle');
  dom.mriCanvas = $('mri-canvas');
  dom.mriGaps = $('mri-gaps');
  dom.mriAnomalies = $('mri-anomalies');
  dom.episodeFilterPill = $('episode-filter-pill');
  dom.clearEpisodeBtn = $('clear-episode-btn');
  dom.tabNav = $('tab-nav');
  dom.episodesGrid = $('episodes-grid');
  dom.episodesControls = $('episodes-controls');
  dom.episodesFooter = $('episodes-footer');
  dom.criticalPathBar = $('critical-path-bar');
  dom.breakdownsContainer = $('breakdowns-container');
  dom.graphModeState = $('graph-mode-state');
  dom.graphModeFlow = $('graph-mode-flow');
  dom.graphToolbarHint = $('graph-toolbar-hint');
  dom.graphStatePanel = $('graph-state-panel');
  dom.graphFlowPanel = $('graph-flow-panel');
  dom.graphStats = $('graph-stats');
  dom.graphCanvas = $('graph-canvas');
  dom.graphEdgesTable = $('graph-edges-table');
  dom.flowControls = $('flow-controls');
  dom.flowStats = $('flow-stats');
  dom.flowFoldChk = $('flow-fold-chk');
  dom.flowResetBtn = $('flow-reset-btn');
  dom.flowCanvas = $('flow-canvas');
  dom.flameLodBanner = $('flame-lod-banner');
  dom.flameResetBtn = $('flame-reset-btn');
  dom.flameScopeLabel = $('flame-scope-label');
  dom.flameCanvas = $('flame-canvas');
  dom.hotspotsTable = $('hotspots-table');
  dom.errorsList = $('errors-list');
  dom.sqlPresets = $('sql-presets');
  dom.sqlInput = $('sql-input');
  dom.sqlRunBtn = $('sql-run-btn');
  dom.sqlStatus = $('sql-status');
  dom.sqlResults = $('sql-results');
  dom.cardsToolbar = $('cards-toolbar');
  dom.cardsGrid = $('cards-grid');
  dom.inspectorDrawer = $('inspector-drawer');
  dom.inspectorTitle = $('inspector-title');
  dom.inspectorClose = $('inspector-close');
  dom.inspectorBody = $('inspector-body');
  dom.sliceLoadBtn = $('slice-load-btn');
  dom.sliceNoRedactChk = $('slice-noredact-chk');
  dom.sliceOutput = $('slice-output');
  dom.canvasTooltip = $('canvas-tooltip');
  dom.statusBanner = $('status-banner');
}

async function init() {
  try {
    cacheDom();
    applyTheme(state.theme);
    renderSQLPresets();
    setSQLResultsVisible(false);
    bindEvents();
    setActiveTab('overview');
    const conn = await fetchConnectionState();
    if (conn.has_trace) {
      loadAll();
    } else {
      if (dom.traceBadge) dom.traceBadge.textContent = 'No trace loaded';
      openConnectModal();
      if (conn.connected) {
        refreshRemoteTraces();
      }
    }
  } catch (err) {
    renderBootFallback(err);
  }
}

registerGlobalErrorHandlers();

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', init);
} else {
  init();
}
