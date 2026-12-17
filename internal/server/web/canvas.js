// 60fps DPI-aware HTML5 Canvas2D visualization engine for seismo ui.

const CLEANUP_MAP = new WeakMap();

const KIND_COLORS = {
  llm: { dark: '#38BDF8', light: '#0284C7' },
  tool: { dark: '#818CF8', light: '#4F46E5' },
  agent: { dark: '#C084FC', light: '#9333EA' },
  workflow: { dark: '#A78BFA', light: '#7C3AED' },
  retrieval: { dark: '#2DD4BF', light: '#0D9488' },
  guardrail: { dark: '#94A3B8', light: '#475569' },
  wait: { dark: '#64748B', light: '#475569' },
  unknown: { dark: '#64748B', light: '#475569' },
};

function readCSSVar(style, names, fallback) {
  for (const name of names) {
    const v = style.getPropertyValue(name).trim();
    if (v) return v;
  }
  return fallback;
}

function getTheme() {
  const root = document.documentElement;
  const isLight = root.getAttribute('data-theme') === 'light';
  const s = getComputedStyle(root);
  return {
    isLight,
    bg: readCSSVar(s, ['--bg', '--bg-primary'], isLight ? '#F8FAFC' : '#0B0E14'),
    surface: readCSSVar(s, ['--surface', '--bg-surface', '--surface-1'], isLight ? '#FFFFFF' : '#111621'),
    elevated: readCSSVar(s, ['--elevated', '--bg-elevated', '--surface-2'], isLight ? '#F1F5F9' : '#161C2A'),
    border: readCSSVar(s, ['--border', '--border-color'], isLight ? '#CBD5E1' : '#1E2636'),
    text: readCSSVar(s, ['--text', '--text-primary'], isLight ? '#0F172A' : '#E6EDF3'),
    muted: readCSSVar(s, ['--muted', '--text-muted'], isLight ? '#64748B' : '#8B949E'),
    cyan: readCSSVar(s, ['--cyan', '--accent', '--accent-cyan'], isLight ? '#0284C7' : '#38BDF8'),
    amber: readCSSVar(s, ['--amber', '--accent-amber'], isLight ? '#B45309' : '#F59E0B'),
    rose: readCSSVar(s, ['--rose', '--accent-rose', '--danger'], isLight ? '#E11D48' : '#FB7185'),
    emerald: readCSSVar(s, ['--emerald', '--accent-emerald', '--success'], isLight ? '#059669' : '#34D399'),
    fontSans: readCSSVar(s, ['--font-sans'], 'system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif'),
    fontMono: readCSSVar(s, ['--font-mono'], 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace'),
  };
}

function cleanupCanvas(canvas) {
  const prev = CLEANUP_MAP.get(canvas);
  if (typeof prev === 'function') {
    prev();
    CLEANUP_MAP.delete(canvas);
  }
}

function setupCanvas(canvas, fallbackHeight) {
  const rect = canvas.getBoundingClientRect();
  const parentW = canvas.parentElement ? canvas.parentElement.clientWidth : 0;
  const width = Math.max(1, Math.floor(rect.width || parentW || canvas.clientWidth || 640));
  const height = Math.max(1, Math.floor(rect.height || canvas.clientHeight || fallbackHeight || 160));
  const dpr = Math.min(window.devicePixelRatio || 1, 3);
  const targetW = Math.floor(width * dpr);
  const targetH = Math.floor(height * dpr);
  if (canvas.width !== targetW || canvas.height !== targetH) {
    canvas.width = targetW;
    canvas.height = targetH;
  }
  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  return { ctx, width, height, dpr };
}

function fmtTokens(n) {
  const v = Number(n) || 0;
  if (Math.abs(v) >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
  if (Math.abs(v) >= 1e3) return `${(v / 1e3).toFixed(1)}k`;
  return String(Math.round(v));
}

function fmtMs(ms) {
  const v = Number(ms) || 0;
  if (v >= 60000) return `${(v / 60000).toFixed(2)}m`;
  if (v >= 1000) return `${(v / 1000).toFixed(2)}s`;
  if (v >= 1) return `${v.toFixed(1)}ms`;
  if (v > 0) return `${(v * 1000).toFixed(0)}µs`;
  return '0ms';
}

function fmtCost(usd) {
  const v = Number(usd) || 0;
  if (v === 0) return '$0.00';
  if (v < 0.0001) return `$${v.toFixed(6)}`;
  if (v < 0.01) return `$${v.toFixed(4)}`;
  return `$${v.toFixed(3)}`;
}

function fmtPct(ratio) {
  const v = Number(ratio) || 0;
  return `${(Math.max(0, Math.min(1, v)) * 100).toFixed(1)}%`;
}

function truncateText(ctx, text, maxWidth) {
  if (!text || maxWidth <= 8) return '';
  if (ctx.measureText(text).width <= maxWidth) return text;
  const ell = '…';
  const ellW = ctx.measureText(ell).width;
  if (ellW >= maxWidth) return '';
  let lo = 0;
  let hi = text.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (ctx.measureText(text.slice(0, mid)).width + ellW <= maxWidth) lo = mid;
    else hi = mid - 1;
  }
  return lo > 0 ? text.slice(0, lo) + ell : '';
}

function roundRectPath(ctx, x, y, w, h, r) {
  const rad = Math.max(0, Math.min(r, w / 2, h / 2));
  ctx.beginPath();
  ctx.moveTo(x + rad, y);
  ctx.lineTo(x + w - rad, y);
  ctx.quadraticCurveTo(x + w, y, x + w, y + rad);
  ctx.lineTo(x + w, y + h - rad);
  ctx.quadraticCurveTo(x + w, y + h, x + w - rad, y + h);
  ctx.lineTo(x + rad, y + h);
  ctx.quadraticCurveTo(x, y + h, x, y + h - rad);
  ctx.lineTo(x, y + rad);
  ctx.quadraticCurveTo(x, y, x + rad, y);
  ctx.closePath();
}

function showTooltip(tooltipEl, clientX, clientY, title, rows) {
  if (!tooltipEl) return;
  tooltipEl.textContent = '';

  const titleEl = document.createElement('div');
  titleEl.className = 'tt-title';
  titleEl.style.fontWeight = '600';
  titleEl.style.marginBottom = '4px';
  titleEl.textContent = title;
  tooltipEl.appendChild(titleEl);

  for (const [k, v] of rows) {
    const row = document.createElement('div');
    row.className = 'tt-row';
    row.style.display = 'flex';
    row.style.justifyContent = 'space-between';
    row.style.gap = '14px';
    const kEl = document.createElement('span');
    kEl.className = 'tt-key';
    kEl.style.opacity = '0.72';
    kEl.textContent = k;
    const vEl = document.createElement('span');
    vEl.className = 'tt-val';
    vEl.style.fontWeight = '500';
    vEl.textContent = String(v);
    row.appendChild(kEl);
    row.appendChild(vEl);
    tooltipEl.appendChild(row);
  }

  tooltipEl.classList.remove('hidden');
  const pad = 14;
  const tw = tooltipEl.offsetWidth || 220;
  const th = tooltipEl.offsetHeight || 110;
  let left = clientX + pad;
  let top = clientY + pad;
  if (left + tw > window.innerWidth - 8) left = Math.max(8, clientX - tw - pad);
  if (top + th > window.innerHeight - 8) top = Math.max(8, clientY - th - pad);
  tooltipEl.style.left = `${left}px`;
  tooltipEl.style.top = `${top}px`;
}

function hideTooltip(tooltipEl) {
  if (!tooltipEl) return;
  tooltipEl.classList.add('hidden');
}

function drawEmptyState(ctx, width, height, theme, message) {
  ctx.fillStyle = theme.surface;
  ctx.fillRect(0, 0, width, height);
  ctx.fillStyle = theme.muted;
  ctx.font = `12px ${theme.fontSans}`;
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  ctx.fillText(message, width / 2, height / 2);
}

function spanColor(kind, status, theme) {
  if (status === 'error') return theme.rose;
  const entry = KIND_COLORS[kind] || KIND_COLORS.unknown;
  return theme.isLight ? entry.light : entry.dark;
}

function findEpisodeForBucket(bucket, episodes) {
  if (!bucket || !Array.isArray(episodes) || episodes.length === 0) return null;
  const bStart = Date.parse(bucket.start);
  const bEnd = Date.parse(bucket.end);
  if (Number.isNaN(bStart)) return null;
  for (const ep of episodes) {
    const eStart = Date.parse(ep.start);
    const eEnd = Date.parse(ep.end);
    if (!Number.isNaN(eStart) && !Number.isNaN(eEnd) && bStart <= eEnd && (Number.isNaN(bEnd) ? bStart >= eStart : bEnd >= eStart)) {
      return ep;
    }
  }
  return null;
}

export function renderMRIStrip(canvas, profile, opts = {}) {
  if (!canvas) return { destroy() {} };
  cleanupCanvas(canvas);

  const strips = Array.isArray(profile?.strips) ? profile.strips : [];
  const episodes = Array.isArray(profile?.summary?.episodes) ? profile.summary.episodes : [];
  const activeEpisodeId = opts.activeEpisodeId || null;
  const onSelectBucket = typeof opts.onSelectBucket === 'function' ? opts.onSelectBucket : null;
  const tooltipEl = opts.tooltipEl || null;

  let hoverIdx = -1;
  let rafId = 0;

  const padL = 8;
  const padR = 8;
  const padT = 12;
  const padB = 10;

  let maxTokens = 1;
  let maxContext = 1;
  let maxErrors = 1;
  for (const b of strips) {
    if ((b.token_burn || 0) > maxTokens) maxTokens = b.token_burn;
    if ((b.max_context_input || 0) > maxContext) maxContext = b.max_context_input;
    if ((b.error_count || 0) > maxErrors) maxErrors = b.error_count;
  }

  let activeEp = null;
  if (activeEpisodeId) {
    activeEp = episodes.find((e) => e.id === activeEpisodeId) || null;
  }
  const activeStart = activeEp ? Date.parse(activeEp.start) : NaN;
  const activeEnd = activeEp ? Date.parse(activeEp.end) : NaN;

  function draw() {
    rafId = 0;
    const theme = getTheme();
    const { ctx, width, height } = setupCanvas(canvas, 88);

    if (strips.length === 0) {
      drawEmptyState(ctx, width, height, theme, 'No activity strips available');
      return;
    }

    const innerW = Math.max(1, width - padL - padR);
    const innerH = Math.max(1, height - padT - padB);
    const step = innerW / strips.length;
    const barGap = step > 4 ? 1.5 : 0.5;
    const barW = Math.max(1, step - barGap);

    ctx.fillStyle = theme.surface;
    ctx.fillRect(0, 0, width, height);

    // Subtle horizontal gridlines
    ctx.strokeStyle = theme.border;
    ctx.lineWidth = 1;
    ctx.globalAlpha = theme.isLight ? 0.6 : 0.45;
    for (const frac of [0.25, 0.5, 0.75, 1.0]) {
      const gy = Math.round(padT + innerH * frac) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padL, gy);
      ctx.lineTo(width - padR, gy);
      ctx.stroke();
    }
    ctx.globalAlpha = 1;

    // Highlight active episode range if selected
    if (!Number.isNaN(activeStart) && !Number.isNaN(activeEnd)) {
      let firstIdx = -1;
      let lastIdx = -1;
      for (let i = 0; i < strips.length; i++) {
        const bs = Date.parse(strips[i].start);
        const be = Date.parse(strips[i].end);
        if (!Number.isNaN(bs) && bs <= activeEnd && (Number.isNaN(be) ? bs >= activeStart : be >= activeStart)) {
          if (firstIdx === -1) firstIdx = i;
          lastIdx = i;
        }
      }
      if (firstIdx !== -1) {
        const rx = padL + firstIdx * step;
        const rw = (lastIdx - firstIdx + 1) * step;
        ctx.fillStyle = theme.cyan;
        ctx.globalAlpha = theme.isLight ? 0.12 : 0.14;
        ctx.fillRect(rx, 0, rw, height);
        ctx.globalAlpha = 0.9;
        ctx.fillRect(rx, 0, rw, 2);
        ctx.globalAlpha = 1;
      }
    }

    // Token burn bars
    for (let i = 0; i < strips.length; i++) {
      const b = strips[i];
      const burn = b.token_burn || 0;
      const ratio = burn / maxTokens;
      const bh = burn > 0 ? Math.max(2, ratio * (innerH - 4)) : 0;
      const bx = padL + i * step;
      const by = padT + innerH - bh;
      const isHot = ratio >= 0.65 || (b.loop_density || 0) >= 0.5;

      if (bh > 0) {
        ctx.fillStyle = isHot ? theme.amber : theme.cyan;
        ctx.globalAlpha = i === hoverIdx ? 0.98 : 0.72;
        ctx.fillRect(bx, by, barW, bh);
      }

      // Error tick spikes along top edge
      if ((b.error_count || 0) > 0) {
        const errH = Math.min(10, 4 + Math.round((b.error_count / maxErrors) * 6));
        ctx.fillStyle = theme.rose;
        ctx.globalAlpha = 0.95;
        ctx.fillRect(bx, 1, Math.max(2, barW), errH);
      }
    }
    ctx.globalAlpha = 1;

    // Context-growth overlay curve
    let hasContext = false;
    for (const b of strips) {
      if ((b.max_context_input || 0) > 0) {
        hasContext = true;
        break;
      }
    }
    if (hasContext) {
      ctx.beginPath();
      for (let i = 0; i < strips.length; i++) {
        const cx = padL + i * step + barW / 2;
        const cy = padT + innerH - ((strips[i].max_context_input || 0) / maxContext) * (innerH - 6) - 2;
        if (i === 0) ctx.moveTo(cx, cy);
        else ctx.lineTo(cx, cy);
      }
      ctx.strokeStyle = theme.emerald;
      ctx.lineWidth = 1.6;
      ctx.lineJoin = 'round';
      ctx.globalAlpha = 0.9;
      ctx.stroke();
      ctx.globalAlpha = 1;
    }

    // Hover crosshair
    if (hoverIdx >= 0 && hoverIdx < strips.length) {
      const cx = Math.round(padL + hoverIdx * step + barW / 2) + 0.5;
      ctx.strokeStyle = theme.text;
      ctx.lineWidth = 1;
      ctx.globalAlpha = 0.55;
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(cx, 0);
      ctx.lineTo(cx, height);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.globalAlpha = 1;
    }
  }

  function scheduleDraw() {
    if (!rafId) rafId = requestAnimationFrame(draw);
  }

  function indexAtClientX(clientX) {
    const rect = canvas.getBoundingClientRect();
    const x = clientX - rect.left;
    const innerW = Math.max(1, rect.width - padL - padR);
    if (x < padL || x > rect.width - padR) return -1;
    const idx = Math.floor(((x - padL) / innerW) * strips.length);
    return idx >= 0 && idx < strips.length ? idx : -1;
  }

  function onMouseMove(e) {
    if (strips.length === 0) return;
    const idx = indexAtClientX(e.clientX);
    if (idx !== hoverIdx) {
      hoverIdx = idx;
      scheduleDraw();
    }
    if (idx >= 0) {
      const b = strips[idx];
      const title = `Bucket #${(b.index ?? idx) + 1} (${b.span_count || 0} spans)`;
      showTooltip(tooltipEl, e.clientX, e.clientY, title, [
        ['Tokens', fmtTokens(b.token_burn)],
        ['Max Context', fmtTokens(b.max_context_input)],
        ['P95 Latency', fmtMs(b.p95_latency_ms)],
        ['Errors', String(b.error_count || 0)],
        ['Cache Hit', fmtPct(b.cache_hit_ratio)],
      ]);
      canvas.style.cursor = 'pointer';
    } else {
      hideTooltip(tooltipEl);
      canvas.style.cursor = 'default';
    }
  }

  function onMouseLeave() {
    if (hoverIdx !== -1) {
      hoverIdx = -1;
      scheduleDraw();
    }
    hideTooltip(tooltipEl);
    canvas.style.cursor = 'default';
  }

  function onClick(e) {
    if (!onSelectBucket || strips.length === 0) return;
    const idx = indexAtClientX(e.clientX);
    if (idx >= 0) {
      const bucket = strips[idx];
      const ep = findEpisodeForBucket(bucket, episodes);
      onSelectBucket(bucket, ep);
    }
  }

  canvas.addEventListener('mousemove', onMouseMove);
  canvas.addEventListener('mouseleave', onMouseLeave);
  canvas.addEventListener('click', onClick);

  const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(scheduleDraw) : null;
  if (ro) ro.observe(canvas.parentElement || canvas);

  function destroy() {
    if (rafId) cancelAnimationFrame(rafId);
    canvas.removeEventListener('mousemove', onMouseMove);
    canvas.removeEventListener('mouseleave', onMouseLeave);
    canvas.removeEventListener('click', onClick);
    if (ro) ro.disconnect();
    hideTooltip(tooltipEl);
  }

  CLEANUP_MAP.set(canvas, destroy);
  draw();
  return { redraw: scheduleDraw, destroy };
}

function groupItemsByDepth(items, maxDepth) {
  const buckets = Array.from({ length: maxDepth + 1 }, () => []);
  for (let i = 0; i < items.length; i++) {
    const it = items[i];
    const d = it.depth >= 0 ? it.depth : 0;
    while (buckets.length <= d) buckets.push([]);
    buckets[d].push(it);
  }
  return buckets;
}

function buildFlameLayout(nodes, mode) {
  if (!Array.isArray(nodes) || nodes.length === 0) {
    return { items: [], itemsByDepth: [], maxDepth: 0, totalMetric: 0, foldedGaps: [] };
  }

  let maxDepth = 0;
  for (let i = 0; i < nodes.length; i++) {
    const d = Math.max(0, Math.floor(Number(nodes[i].depth) || 0));
    if (d > maxDepth) maxDepth = d;
  }

  if (mode === 'time') {
    const intervals = new Array(nodes.length);
    let minStart = Infinity;
    let maxEnd = -Infinity;
    for (let i = 0; i < nodes.length; i++) {
      const s = Number(nodes[i].start_offset_ms) || 0;
      const e = s + Math.max(0, Number(nodes[i].duration_ms) || 0);
      if (s < minStart) minStart = s;
      if (e > maxEnd) maxEnd = e;
      intervals[i] = { s, e };
    }
    if (!Number.isFinite(minStart)) minStart = 0;
    const totalWall = Math.max(maxEnd - minStart, 1e-6);

    // Merge intervals into active clusters to detect and fold huge idle gaps (> 5% of wall time).
    const sorted = intervals.slice().sort((a, b) => a.s - b.s);
    const clusters = [];
    for (const iv of sorted) {
      if (clusters.length === 0 || iv.s > clusters[clusters.length - 1].e) {
        clusters.push({ s: iv.s, e: iv.e });
      } else if (iv.e > clusters[clusters.length - 1].e) {
        clusters[clusters.length - 1].e = iv.e;
      }
    }

    const gapThreshold = totalWall * 0.05;
    let hasBigGap = false;
    let activeSum = 0;
    for (let i = 0; i < clusters.length; i++) {
      activeSum += Math.max(0, clusters[i].e - clusters[i].s);
      if (i > 0 && clusters[i].s - clusters[i - 1].e > gapThreshold) {
        hasBigGap = true;
      }
    }

    if (!hasBigGap) {
      const items = new Array(nodes.length);
      for (let i = 0; i < nodes.length; i++) {
        const n = nodes[i];
        const s = intervals[i].s;
        const d = Math.max(0, Number(n.duration_ms) || 0);
        const depth = Math.max(0, Math.floor(Number(n.depth) || 0));
        const x0 = (s - minStart) / totalWall;
        const x1 = x0 + d / totalWall;
        items[i] = { node: n, x0, x1, depth, metric: d };
      }
      const itemsByDepth = groupItemsByDepth(items, maxDepth);
      return { items, itemsByDepth, maxDepth, totalMetric: maxEnd - minStart, foldedGaps: [] };
    }

    const gapVisual = Math.max(activeSum * 0.028, 1);
    const rawGaps = [];
    let cursor = 0;
    for (let i = 0; i < clusters.length; i++) {
      if (i > 0) {
        const rawGap = clusters[i].s - clusters[i - 1].e;
        if (rawGap > gapThreshold) {
          rawGaps.push({ mid: cursor + gapVisual / 2, gapMs: rawGap });
          cursor += gapVisual;
        } else {
          cursor += rawGap;
        }
      }
      clusters[i].foldedStart = cursor;
      cursor += Math.max(0, clusters[i].e - clusters[i].s);
    }

    const totalFolded = Math.max(cursor, 1e-6);
    const foldedGaps = rawGaps.map((g) => ({ x: g.mid / totalFolded, gapMs: g.gapMs }));

    const mapTime = (t) => {
      let lo = 0;
      let hi = clusters.length - 1;
      while (lo < hi) {
        const mid = (lo + hi + 1) >> 1;
        if (clusters[mid].s <= t) lo = mid;
        else hi = mid - 1;
      }
      const c = clusters[lo];
      return c.foldedStart + Math.max(0, Math.min(c.e - c.s, t - c.s));
    };

    const items = new Array(nodes.length);
    for (let i = 0; i < nodes.length; i++) {
      const n = nodes[i];
      const s = intervals[i].s;
      const d = Math.max(0, Number(n.duration_ms) || 0);
      const depth = Math.max(0, Math.floor(Number(n.depth) || 0));
      const fs = mapTime(s);
      const x0 = fs / totalFolded;
      const x1 = (fs + d) / totalFolded;
      items[i] = { node: n, x0, x1, depth, metric: d };
    }
    const itemsByDepth = groupItemsByDepth(items, maxDepth);
    return { items, itemsByDepth, maxDepth, totalMetric: activeSum, foldedGaps };
  }

  // Packed proportional layout for tokens or cost using iterative stacks for 100k-span safety.
  const byId = new Map();
  const childrenMap = new Map();
  for (let i = 0; i < nodes.length; i++) {
    const n = nodes[i];
    byId.set(n.span_id, n);
    childrenMap.set(n.span_id, []);
  }

  const roots = [];
  for (let i = 0; i < nodes.length; i++) {
    const n = nodes[i];
    const pid = n.parent_span_id;
    if (pid && byId.has(pid) && pid !== n.span_id) {
      childrenMap.get(pid).push(n);
    } else {
      roots.push(n);
    }
  }

  const sortByTime = (a, b) => (a.start_offset_ms || 0) - (b.start_offset_ms || 0);
  roots.sort(sortByTime);
  for (const list of childrenMap.values()) {
    if (list.length > 1) list.sort(sortByTime);
  }

  const rawMetric = (n) => (mode === 'cost' ? Math.max(0, Number(n.cost_usd) || 0) : Math.max(0, Number(n.total_tokens) || 0));
  const weightMap = new Map();
  const subtreeCount = new Map();

  // Iterative post-order traversal avoids call-stack overflow on deep chains.
  const visited = new Set();
  const order = [];
  const weightStack = [];
  for (let i = roots.length - 1; i >= 0; i--) {
    const r = roots[i];
    if (!visited.has(r.span_id)) {
      visited.add(r.span_id);
      weightStack.push(r);
    }
  }
  while (weightStack.length > 0) {
    const cur = weightStack.pop();
    order.push(cur);
    const kids = childrenMap.get(cur.span_id);
    if (kids && kids.length > 0) {
      for (let i = kids.length - 1; i >= 0; i--) {
        const k = kids[i];
        if (!visited.has(k.span_id)) {
          visited.add(k.span_id);
          weightStack.push(k);
        }
      }
    }
  }
  for (let i = order.length - 1; i >= 0; i--) {
    const n = order[i];
    const kids = childrenMap.get(n.span_id);
    let kidsW = 0;
    let count = 1;
    if (kids && kids.length > 0) {
      for (let j = 0; j < kids.length; j++) {
        const kidId = kids[j].span_id;
        kidsW += weightMap.get(kidId) || 0;
        count += subtreeCount.get(kidId) || 1;
      }
    }
    const own = rawMetric(n);
    weightMap.set(n.span_id, Math.max(own, kidsW));
    subtreeCount.set(n.span_id, count);
  }

  let totalWeight = 0;
  for (let i = 0; i < roots.length; i++) totalWeight += weightMap.get(roots[i].span_id) || 0;
  const useFallbackCount = totalWeight <= 0;
  if (useFallbackCount) {
    totalWeight = 0;
    for (let i = 0; i < roots.length; i++) totalWeight += subtreeCount.get(roots[i].span_id) || 1;
  }

  const items = [];
  const placed = new Set();
  const placeStack = [];
  const rootFrames = [];
  let rootCursor = 0;
  for (let i = 0; i < roots.length; i++) {
    const r = roots[i];
    const rw = useFallbackCount ? subtreeCount.get(r.span_id) || 1 : weightMap.get(r.span_id) || 0;
    const w = totalWeight > 0 ? rw / totalWeight : 0;
    if (w > 0) {
      rootFrames.push({ node: r, x0: rootCursor, spanW: w, depth: Math.max(0, Math.floor(Number(r.depth) || 0)) });
      rootCursor += w;
    }
  }
  for (let i = rootFrames.length - 1; i >= 0; i--) placeStack.push(rootFrames[i]);

  while (placeStack.length > 0) {
    const { node, x0, spanW, depth } = placeStack.pop();
    if (placed.has(node.span_id)) continue;
    placed.add(node.span_id);

    const ownW = useFallbackCount ? subtreeCount.get(node.span_id) || 1 : weightMap.get(node.span_id) || 0;
    items.push({
      node,
      x0,
      x1: x0 + spanW,
      depth,
      metric: rawMetric(node),
    });
    if (depth > maxDepth) maxDepth = depth;

    const kids = childrenMap.get(node.span_id);
    if (!kids || kids.length === 0 || spanW <= 0) continue;

    let kidsSum = 0;
    for (let i = 0; i < kids.length; i++) {
      const kidId = kids[i].span_id;
      kidsSum += useFallbackCount ? subtreeCount.get(kidId) || 1 : weightMap.get(kidId) || 0;
    }
    const denom = Math.max(ownW, kidsSum, 1e-12);
    let cursor = x0;
    const childFrames = [];
    for (let i = 0; i < kids.length; i++) {
      const k = kids[i];
      const kw = useFallbackCount ? subtreeCount.get(k.span_id) || 1 : weightMap.get(k.span_id) || 0;
      const cw = spanW * (kw / denom);
      if (cw > 0) {
        childFrames.push({ node: k, x0: cursor, spanW: cw, depth: depth + 1 });
        cursor += cw;
      }
    }
    for (let i = childFrames.length - 1; i >= 0; i--) placeStack.push(childFrames[i]);
  }

  const itemsByDepth = groupItemsByDepth(items, maxDepth);
  return { items, itemsByDepth, maxDepth, totalMetric: useFallbackCount ? 0 : totalWeight, foldedGaps: [] };
}

export function renderFlamegraph(canvas, nodes, opts = {}) {
  const noop = { setMode() {}, setSelected() {}, redraw() {}, resetZoom() {}, destroy() {} };
  if (!canvas) return noop;
  cleanupCanvas(canvas);

  const safeNodes = Array.isArray(nodes) ? nodes : [];
  let mode = opts.mode || 'time';
  let selectedSpanId = opts.selectedSpanId || null;
  const onSelectSpan = typeof opts.onSelectSpan === 'function' ? opts.onSelectSpan : null;
  const tooltipEl = opts.tooltipEl || null;

  let layout = buildFlameLayout(safeNodes, mode);
  let viewStart = 0;
  let viewEnd = 1;
  let scrollY = 0;
  let hoverItem = null;
  let rafId = 0;

  let isDragging = false;
  let dragMoved = false;
  let dragStartX = 0;
  let dragStartY = 0;
  let dragViewStart = 0;
  let dragViewEnd = 1;
  let dragScrollY = 0;

  const ROW_H = 22;
  const ROW_GAP = 2;
  const STEP_Y = ROW_H + ROW_GAP;
  const PAD_X = 8;
  const PAD_TOP = 24;
  const PAD_BOTTOM = 12;

  function maxScrollY(height) {
    const contentH = PAD_TOP + (layout.maxDepth + 1) * STEP_Y + PAD_BOTTOM;
    return Math.max(0, contentH - height);
  }

  function draw() {
    rafId = 0;
    const theme = getTheme();
    const { ctx, width, height } = setupCanvas(canvas, 340);

    if (layout.items.length === 0) {
      drawEmptyState(ctx, width, height, theme, 'No spans to display');
      return;
    }

    const innerW = Math.max(1, width - PAD_X * 2);
    const viewSpan = Math.max(1e-7, viewEnd - viewStart);
    scrollY = Math.max(0, Math.min(scrollY, maxScrollY(height)));

    ctx.fillStyle = theme.surface;
    ctx.fillRect(0, 0, width, height);

    // Subtle header ruler bar
    ctx.fillStyle = theme.elevated;
    ctx.fillRect(0, 0, width, PAD_TOP - 2);
    ctx.strokeStyle = theme.border;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(0, PAD_TOP - 1.5);
    ctx.lineTo(width, PAD_TOP - 1.5);
    ctx.stroke();

    ctx.fillStyle = theme.muted;
    ctx.font = `10px ${theme.fontMono}`;
    ctx.textBaseline = 'middle';
    const zoomPct = Math.round((1 / viewSpan) * 100);
    const hasFolded = mode === 'time' && Array.isArray(layout.foldedGaps) && layout.foldedGaps.length > 0;
    const modeLabel = mode === 'tokens' ? 'TOKENS' : mode === 'cost' ? 'COST USD' : hasFolded ? 'TIME (idle folded)' : 'TIME';
    ctx.textAlign = 'left';
    ctx.fillText(`${modeLabel} · ${layout.items.length} spans`, PAD_X, (PAD_TOP - 2) / 2);
    ctx.textAlign = 'right';
    ctx.fillText(`Zoom ${zoomPct}% · Scroll to pan, ⌘/Ctrl+scroll to zoom, dbl-click bar`, width - PAD_X, (PAD_TOP - 2) / 2);

    // Clip span area below ruler
    ctx.save();
    ctx.beginPath();
    ctx.rect(0, PAD_TOP, width, Math.max(0, height - PAD_TOP));
    ctx.clip();

    if (hasFolded) {
      ctx.save();
      ctx.strokeStyle = theme.amber;
      ctx.lineWidth = 1;
      ctx.globalAlpha = 0.45;
      ctx.setLineDash([4, 3]);
      for (const fg of layout.foldedGaps) {
        if (fg.x <= viewStart || fg.x >= viewEnd) continue;
        const gx = Math.round(PAD_X + ((fg.x - viewStart) / viewSpan) * innerW) + 0.5;
        ctx.beginPath();
        ctx.moveTo(gx, PAD_TOP);
        ctx.lineTo(gx, height);
        ctx.stroke();
      }
      ctx.restore();
    }

    ctx.font = `11px ${theme.fontSans}`;
    ctx.textAlign = 'left';
    ctx.textBaseline = 'middle';

    const minDepth = Math.max(0, Math.floor((scrollY - ROW_H) / STEP_Y));
    const maxVisDepth = Math.min(
      layout.itemsByDepth.length - 1,
      Math.ceil((height - PAD_TOP + scrollY) / STEP_Y)
    );
    for (let d = minDepth; d <= maxVisDepth; d++) {
      const row = layout.itemsByDepth[d];
      if (!row || row.length === 0) continue;
      const py = PAD_TOP + d * STEP_Y - scrollY;
      if (py + ROW_H < PAD_TOP || py > height) continue;

      for (let i = 0; i < row.length; i++) {
        const it = row[i];
        if (it.x1 <= viewStart || it.x0 >= viewEnd) continue;

        const rawX0 = PAD_X + ((it.x0 - viewStart) / viewSpan) * innerW;
        const rawX1 = PAD_X + ((it.x1 - viewStart) / viewSpan) * innerW;
        const barWidth = rawX1 - rawX0;
        if (barWidth < 0.5) continue;

        const drawX = Math.max(PAD_X, rawX0);
        const drawRight = Math.min(width - PAD_X, rawX1);
        const drawW = drawRight - drawX;
        if (drawW < 0.5) continue;

        const n = it.node;
        const isSelected = selectedSpanId && n.span_id === selectedSpanId;
        const isHover = hoverItem === it;
        const fill = spanColor(n.kind, n.status, theme);

        ctx.fillStyle = fill;
        ctx.globalAlpha = isSelected ? 1.0 : isHover ? 0.96 : theme.isLight ? 0.88 : 0.78;
        if (drawW >= 4) {
          roundRectPath(ctx, drawX, py, drawW, ROW_H, 3);
          ctx.fill();
        } else {
          ctx.fillRect(drawX, py, drawW, ROW_H);
        }
        ctx.globalAlpha = 1;

        if (isSelected || isHover) {
          ctx.strokeStyle = theme.text;
          ctx.lineWidth = isSelected ? 1.8 : 1.2;
          roundRectPath(ctx, drawX + 0.5, py + 0.5, Math.max(1, drawW - 1), ROW_H - 1, 3);
          ctx.stroke();
        }

        if (drawW >= 28) {
          const suffix =
            mode === 'tokens'
              ? ` · ${fmtTokens(n.total_tokens)}`
              : mode === 'cost'
                ? ` · ${fmtCost(n.cost_usd)}`
                : ` · ${fmtMs(n.duration_ms)}`;
          const label = truncateText(ctx, `${n.name || n.span_id}${drawW >= 96 ? suffix : ''}`, drawW - 8);
          if (label) {
            ctx.fillStyle = theme.isLight ? '#FFFFFF' : '#0B0E14';
            ctx.fillText(label, drawX + 4, py + ROW_H / 2 + 0.5);
          }
        }
      }
    }

    ctx.restore();
  }

  function scheduleDraw() {
    if (!rafId) rafId = requestAnimationFrame(draw);
  }

  function hitTest(clientX, clientY) {
    const rect = canvas.getBoundingClientRect();
    const mx = clientX - rect.left;
    const my = clientY - rect.top;
    if (my < PAD_TOP || mx < PAD_X || mx > rect.width - PAD_X) return null;

    const targetDepth = Math.floor((my - PAD_TOP + scrollY) / STEP_Y);
    if (targetDepth < 0 || targetDepth >= layout.itemsByDepth.length) return null;
    const localY = (my - PAD_TOP + scrollY) % STEP_Y;
    if (localY > ROW_H) return null;

    const innerW = Math.max(1, rect.width - PAD_X * 2);
    const viewSpan = Math.max(1e-7, viewEnd - viewStart);
    const normX = viewStart + ((mx - PAD_X) / innerW) * viewSpan;

    const row = layout.itemsByDepth[targetDepth];
    if (!row || row.length === 0) return null;
    for (let i = row.length - 1; i >= 0; i--) {
      const it = row[i];
      if (normX >= it.x0 && normX <= it.x1) return it;
    }
    return null;
  }

  function onWheel(e) {
    if (layout.items.length === 0) return;
    const rect = canvas.getBoundingClientRect();
    const innerW = Math.max(1, rect.width - PAD_X * 2);

    if (e.ctrlKey || e.metaKey) {
      e.preventDefault();
      const mx = Math.max(0, Math.min(innerW, e.clientX - rect.left - PAD_X));
      const anchorFrac = mx / innerW;
      const curSpan = viewEnd - viewStart;
      const anchorNorm = viewStart + anchorFrac * curSpan;

      const factor = Math.exp(e.deltaY * 0.0015);
      const nextSpan = Math.max(1e-5, Math.min(1, curSpan * factor));
      let nextStart = anchorNorm - anchorFrac * nextSpan;
      let nextEnd = nextStart + nextSpan;
      if (nextStart < 0) {
        nextEnd -= nextStart;
        nextStart = 0;
      }
      if (nextEnd > 1) {
        nextStart = Math.max(0, nextStart - (nextEnd - 1));
        nextEnd = 1;
      }
      viewStart = nextStart;
      viewEnd = nextEnd;
      scheduleDraw();
      return;
    }

    // Plain wheel / two-finger trackpad swipe pans horizontally and scrolls vertically.
    const maxY = maxScrollY(rect.height || 340);
    const curSpan = viewEnd - viewStart;
    let changed = false;

    if (Math.abs(e.deltaX) > 0 && curSpan < 1) {
      const shift = (e.deltaX / innerW) * curSpan;
      let nextStart = viewStart + shift;
      let nextEnd = viewEnd + shift;
      if (nextStart < 0) {
        nextEnd -= nextStart;
        nextStart = 0;
      }
      if (nextEnd > 1) {
        nextStart = Math.max(0, nextStart - (nextEnd - 1));
        nextEnd = 1;
      }
      if (nextStart !== viewStart || nextEnd !== viewEnd) {
        viewStart = nextStart;
        viewEnd = nextEnd;
        changed = true;
      }
    }

    if (Math.abs(e.deltaY) > 0 && maxY > 0) {
      const nextY = Math.max(0, Math.min(maxY, scrollY + e.deltaY));
      if (nextY !== scrollY) {
        scrollY = nextY;
        changed = true;
      }
    }

    if (changed) {
      e.preventDefault();
      hideTooltip(tooltipEl);
      scheduleDraw();
    }
  }

  function onMouseDown(e) {
    if (e.button !== 0) return;
    isDragging = true;
    dragMoved = false;
    dragStartX = e.clientX;
    dragStartY = e.clientY;
    dragViewStart = viewStart;
    dragViewEnd = viewEnd;
    dragScrollY = scrollY;
    canvas.style.cursor = 'grabbing';
  }

  function onMouseMove(e) {
    if (isDragging) {
      const dx = e.clientX - dragStartX;
      const dy = e.clientY - dragStartY;
      if (Math.abs(dx) > 4 || Math.abs(dy) > 4) dragMoved = true;

      const rect = canvas.getBoundingClientRect();
      const innerW = Math.max(1, rect.width - PAD_X * 2);
      const span = dragViewEnd - dragViewStart;
      const shift = (-dx / innerW) * span;
      let nextStart = dragViewStart + shift;
      let nextEnd = dragViewEnd + shift;
      if (nextStart < 0) {
        nextEnd -= nextStart;
        nextStart = 0;
      }
      if (nextEnd > 1) {
        nextStart = Math.max(0, nextStart - (nextEnd - 1));
        nextEnd = 1;
      }
      viewStart = nextStart;
      viewEnd = nextEnd;
      scrollY = Math.max(0, Math.min(dragScrollY - dy, maxScrollY(rect.height || 340)));
      hideTooltip(tooltipEl);
      scheduleDraw();
      return;
    }

    if (e.target !== canvas) return;

    const hit = hitTest(e.clientX, e.clientY);
    if (hit !== hoverItem) {
      hoverItem = hit;
      scheduleDraw();
    }
    if (hit) {
      const n = hit.node;
      canvas.style.cursor = 'pointer';
      showTooltip(tooltipEl, e.clientX, e.clientY, n.name || n.span_id, [
        ['Kind', n.kind || 'unknown'],
        ['Duration', fmtMs(n.duration_ms)],
        ['Self Time', fmtMs(n.self_duration_ms)],
        ['Tokens', fmtTokens(n.total_tokens)],
        ['Cost', fmtCost(n.cost_usd)],
        ['Status', n.status || 'ok'],
      ]);
    } else {
      canvas.style.cursor = 'grab';
      hideTooltip(tooltipEl);
    }
  }

  function onMouseUp(e) {
    if (!isDragging) return;
    isDragging = false;
    canvas.style.cursor = hoverItem ? 'pointer' : 'grab';
    if (!dragMoved) {
      const hit = hitTest(e.clientX, e.clientY);
      if (hit) {
        selectedSpanId = hit.node.span_id;
        hideTooltip(tooltipEl);
        scheduleDraw();
        if (onSelectSpan) onSelectSpan(hit.node.span_id);
      }
    }
  }

  function onDoubleClick(e) {
    const hit = hitTest(e.clientX, e.clientY);
    if (hit && hit.x1 > hit.x0) {
      const pad = Math.min(0.02, (hit.x1 - hit.x0) * 0.08);
      viewStart = Math.max(0, hit.x0 - pad);
      viewEnd = Math.min(1, hit.x1 + pad);
    } else {
      viewStart = 0;
      viewEnd = 1;
      scrollY = 0;
    }
    scheduleDraw();
  }

  function onMouseLeave() {
    if (hoverItem !== null) {
      hoverItem = null;
      scheduleDraw();
    }
    hideTooltip(tooltipEl);
  }

  canvas.addEventListener('wheel', onWheel, { passive: false });
  canvas.addEventListener('mousedown', onMouseDown);
  window.addEventListener('mousemove', onMouseMove);
  window.addEventListener('mouseup', onMouseUp);
  canvas.addEventListener('dblclick', onDoubleClick);
  canvas.addEventListener('mouseleave', onMouseLeave);

  const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(scheduleDraw) : null;
  if (ro) ro.observe(canvas.parentElement || canvas);

  function setMode(nextMode) {
    if (nextMode !== 'time' && nextMode !== 'tokens' && nextMode !== 'cost') return;
    mode = nextMode;
    layout = buildFlameLayout(safeNodes, mode);
    viewStart = 0;
    viewEnd = 1;
    scrollY = 0;
    hoverItem = null;
    scheduleDraw();
  }

  function setSelected(spanId) {
    const next = spanId || null;
    if (selectedSpanId === next) return;
    selectedSpanId = next;
    scheduleDraw();
  }

  function redraw() {
    scheduleDraw();
  }

  function resetZoom() {
    viewStart = 0;
    viewEnd = 1;
    scrollY = 0;
    scheduleDraw();
  }

  function destroy() {
    if (rafId) cancelAnimationFrame(rafId);
    canvas.removeEventListener('wheel', onWheel);
    canvas.removeEventListener('mousedown', onMouseDown);
    window.removeEventListener('mousemove', onMouseMove);
    window.removeEventListener('mouseup', onMouseUp);
    canvas.removeEventListener('dblclick', onDoubleClick);
    canvas.removeEventListener('mouseleave', onMouseLeave);
    if (ro) ro.disconnect();
    hideTooltip(tooltipEl);
  }

  CLEANUP_MAP.set(canvas, destroy);
  draw();
  return { setMode, setSelected, redraw, resetZoom, destroy };
}

function quadPoint(p0, p1, p2, t) {
  const u = 1 - t;
  return {
    x: u * u * p0.x + 2 * u * t * p1.x + t * t * p2.x,
    y: u * u * p0.y + 2 * u * t * p1.y + t * t * p2.y,
  };
}

function cubicPoint(p0, p1, p2, p3, t) {
  const u = 1 - t;
  return {
    x: u * u * u * p0.x + 3 * u * u * t * p1.x + 3 * u * t * t * p2.x + t * t * t * p3.x,
    y: u * u * u * p0.y + 3 * u * u * t * p1.y + 3 * u * t * t * p2.y + t * t * t * p3.y,
  };
}

function drawArrowhead(ctx, tipX, tipY, angle, size, color) {
  ctx.fillStyle = color;
  ctx.beginPath();
  ctx.moveTo(tipX, tipY);
  ctx.lineTo(tipX - size * Math.cos(angle - 0.42), tipY - size * Math.sin(angle - 0.42));
  ctx.lineTo(tipX - size * Math.cos(angle + 0.42), tipY - size * Math.sin(angle + 0.42));
  ctx.closePath();
  ctx.fill();
}

export function renderStateGraph(canvas, edges, opts = {}) {
  if (!canvas) return { destroy() {} };
  cleanupCanvas(canvas);

  const safeEdges = Array.isArray(edges) ? edges : [];
  const onSelectEdge = typeof opts.onSelectEdge === 'function' ? opts.onSelectEdge : null;
  const tooltipEl = opts.tooltipEl || null;

  let hoverEdgeIdx = -1;
  let rafId = 0;
  let renderedEdges = [];

  // Aggregate deterministic node list and stats
  const nodeMap = new Map();
  const inDegree = new Map();
  const edgePairSet = new Set();

  for (const e of safeEdges) {
    const from = e.from || 'unknown';
    const to = e.to || 'unknown';
    edgePairSet.add(`${from}\u0000${to}`);
    if (!nodeMap.has(from)) {
      nodeMap.set(from, { id: from, count: 0, tokens: 0, errors: 0 });
      inDegree.set(from, 0);
    }
    if (!nodeMap.has(to)) {
      nodeMap.set(to, { id: to, count: 0, tokens: 0, errors: 0 });
      inDegree.set(to, 0);
    }
    const fn = nodeMap.get(from);
    fn.count += e.count || 0;
    fn.tokens += e.total_tokens || 0;
    fn.errors += e.error_count || 0;
    if (from !== to) {
      inDegree.set(to, (inDegree.get(to) || 0) + 1);
      const tn = nodeMap.get(to);
      tn.errors += e.error_count || 0;
    }
  }

  // Deterministic ordering: lowest in-degree first, then highest traffic, then name
  const nodes = Array.from(nodeMap.values()).sort((a, b) => {
    const da = inDegree.get(a.id) || 0;
    const db = inDegree.get(b.id) || 0;
    if (da !== db) return da - db;
    if (b.count !== a.count) return b.count - a.count;
    return a.id.localeCompare(b.id);
  });

  let maxWeight = 1;
  for (const e of safeEdges) {
    const w = (e.total_tokens || 0) > 0 ? e.total_tokens : e.count || 1;
    if (w > maxWeight) maxWeight = w;
  }

  function computeNodePositions(width, height) {
    const cx = width / 2;
    const cy = height / 2;
    const rx = Math.max(80, width / 2 - 96);
    const ry = Math.max(70, height / 2 - 54);
    const pos = new Map();

    if (nodes.length === 1) {
      pos.set(nodes[0].id, { x: cx, y: cy + 16 });
      return pos;
    }
    if (nodes.length === 2) {
      pos.set(nodes[0].id, { x: cx - rx * 0.55, y: cy });
      pos.set(nodes[1].id, { x: cx + rx * 0.55, y: cy });
      return pos;
    }
    for (let i = 0; i < nodes.length; i++) {
      const angle = Math.PI + (i / nodes.length) * Math.PI * 2;
      pos.set(nodes[i].id, {
        x: cx + Math.cos(angle) * rx,
        y: cy + Math.sin(angle) * ry,
      });
    }
    return pos;
  }

  const targetGraphH = Math.max(460, Math.min(720, nodes.length * 28));
  canvas.style.height = `${targetGraphH}px`;

  function draw() {
    rafId = 0;
    const theme = getTheme();
    const { ctx, width, height } = setupCanvas(canvas, targetGraphH);

    if (safeEdges.length === 0 || nodes.length === 0) {
      renderedEdges = [];
      drawEmptyState(ctx, width, height, theme, 'No state transitions recorded');
      return;
    }

    ctx.fillStyle = theme.surface;
    ctx.fillRect(0, 0, width, height);

    const posMap = computeNodePositions(width, height);
    const pillH = 28;
    const nodeBoxes = new Map();

    ctx.font = `600 11px ${theme.fontSans}`;
    for (const n of nodes) {
      const p = posMap.get(n.id);
      const shortLabel = n.id.length > 16 ? `${n.id.slice(0, 15)}…` : n.id;
      const badgeText = n.tokens > 0 ? `${n.count}·${fmtTokens(n.tokens)}` : `×${n.count}`;
      const labelW = Math.min(104, ctx.measureText(shortLabel).width);
      ctx.font = `10px ${theme.fontMono}`;
      const badgeW = ctx.measureText(badgeText).width + 10;
      ctx.font = `600 11px ${theme.fontSans}`;
      const w = Math.max(76, Math.min(164, labelW + badgeW + 20));
      nodeBoxes.set(n.id, { x: p.x, y: p.y, w, h: pillH, node: n, shortLabel, badgeText });
    }

    const cx = width / 2;
    const cy = height / 2;
    renderedEdges = [];

    // Draw edges first so node pills sit cleanly on top
    for (let i = 0; i < safeEdges.length; i++) {
      const e = safeEdges[i];
      const fromBox = nodeBoxes.get(e.from || 'unknown');
      const toBox = nodeBoxes.get(e.to || 'unknown');
      if (!fromBox || !toBox) continue;

      const weight = (e.total_tokens || 0) > 0 ? e.total_tokens : e.count || 1;
      const thickness = 1.5 + 4.8 * Math.sqrt(weight / maxWeight);
      const hasErr = (e.error_count || 0) > 0;
      const isHover = i === hoverEdgeIdx;
      const strokeColor = hasErr ? theme.rose : isHover ? theme.amber : theme.cyan;

      ctx.strokeStyle = strokeColor;
      ctx.lineWidth = isHover ? thickness + 1.5 : thickness;
      ctx.globalAlpha = isHover ? 1.0 : hasErr ? 0.9 : 0.68;

      const samples = [];
      let labelPos = null;

      if (e.from === e.to) {
        // Prominent self-loop arc pointing outward from graph center
        let dx = fromBox.x - cx;
        let dy = fromBox.y - cy;
        const len = Math.hypot(dx, dy);
        if (len < 1) {
          dx = 0;
          dy = -1;
        } else {
          dx /= len;
          dy /= len;
        }
        const px = -dy;
        const py = dx;
        const anchorDist = Math.abs(dx) > Math.abs(dy) ? fromBox.w / 2 : fromBox.h / 2;
        const p0 = { x: fromBox.x + dx * (anchorDist * 0.7) + px * 14, y: fromBox.y + dy * (anchorDist * 0.7) + py * 14 };
        const p3 = { x: fromBox.x + dx * (anchorDist * 0.7) - px * 14, y: fromBox.y + dy * (anchorDist * 0.7) - py * 14 };
        const loopReach = 46 + Math.min(26, Math.log10((e.count || 1) + 1) * 10);
        const spread = 34;
        const p1 = { x: p0.x + dx * loopReach + px * spread, y: p0.y + dy * loopReach + py * spread };
        const p2 = { x: p3.x + dx * loopReach - px * spread, y: p3.y + dy * loopReach - py * spread };

        ctx.beginPath();
        ctx.moveTo(p0.x, p0.y);
        ctx.bezierCurveTo(p1.x, p1.y, p2.x, p2.y, p3.x, p3.y);
        ctx.stroke();

        const preTip = cubicPoint(p0, p1, p2, p3, 0.92);
        const angle = Math.atan2(p3.y - preTip.y, p3.x - preTip.x);
        ctx.globalAlpha = 1;
        drawArrowhead(ctx, p3.x, p3.y, angle, 7 + thickness * 0.4, strokeColor);

        for (let s = 0; s <= 16; s++) samples.push(cubicPoint(p0, p1, p2, p3, s / 16));
        labelPos = cubicPoint(p0, p1, p2, p3, 0.5);
      } else {
        const dx = toBox.x - fromBox.x;
        const dy = toBox.y - fromBox.y;
        const dist = Math.max(1, Math.hypot(dx, dy));
        const ux = dx / dist;
        const uy = dy / dist;
        const nx = -uy;
        const ny = ux;

        const hasReverse = edgePairSet.has(`${e.to}\u0000${e.from}`);
        const curveOffset = hasReverse ? Math.min(48, dist * 0.24) : Math.min(26, dist * 0.12);

        const startTrim = Math.min(dist * 0.35, Math.abs(ux) * (fromBox.w / 2) + Math.abs(uy) * (fromBox.h / 2) + 4);
        const endTrim = Math.min(dist * 0.35, Math.abs(ux) * (toBox.w / 2) + Math.abs(uy) * (toBox.h / 2) + 8);
        const p0 = { x: fromBox.x + ux * startTrim, y: fromBox.y + uy * startTrim };
        const p2 = { x: toBox.x - ux * endTrim, y: toBox.y - uy * endTrim };
        const p1 = { x: (p0.x + p2.x) / 2 + nx * curveOffset, y: (p0.y + p2.y) / 2 + ny * curveOffset };

        ctx.beginPath();
        ctx.moveTo(p0.x, p0.y);
        ctx.quadraticCurveTo(p1.x, p1.y, p2.x, p2.y);
        ctx.stroke();

        const angle = Math.atan2(p2.y - p1.y, p2.x - p1.x);
        ctx.globalAlpha = 1;
        drawArrowhead(ctx, p2.x, p2.y, angle, 7 + thickness * 0.4, strokeColor);

        for (let s = 0; s <= 14; s++) samples.push(quadPoint(p0, p1, p2, s / 14));
        labelPos = quadPoint(p0, p1, p2, 0.5);
      }

      // Edge count pill badge for self-loops, errors, hovered edges, or high-count edges
      if (labelPos && (e.from === e.to || isHover || hasErr || (e.count || 0) >= 3)) {
        const tag = `×${e.count || 0}`;
        ctx.font = `600 10px ${theme.fontMono}`;
        const tw = ctx.measureText(tag).width + 10;
        const th = 16;
        ctx.fillStyle = hasErr ? theme.rose : e.from === e.to ? theme.amber : theme.elevated;
        ctx.globalAlpha = 0.95;
        roundRectPath(ctx, labelPos.x - tw / 2, labelPos.y - th / 2, tw, th, 8);
        ctx.fill();
        if (!hasErr && e.from !== e.to) {
          ctx.strokeStyle = isHover ? theme.amber : theme.border;
          ctx.lineWidth = 1;
          ctx.stroke();
        }
        ctx.fillStyle = hasErr || e.from === e.to ? '#0B0E14' : theme.text;
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText(tag, labelPos.x, labelPos.y + 0.5);
        ctx.globalAlpha = 1;
      }

      renderedEdges.push({ edge: e, index: i, samples });
    }

    // Draw crisp rounded node pills
    for (const box of nodeBoxes.values()) {
      const left = box.x - box.w / 2;
      const top = box.y - box.h / 2;
      const hasErr = box.node.errors > 0;

      ctx.fillStyle = theme.elevated;
      roundRectPath(ctx, left, top, box.w, box.h, 8);
      ctx.fill();
      ctx.strokeStyle = hasErr ? theme.rose : theme.border;
      ctx.lineWidth = hasErr ? 1.5 : 1;
      ctx.stroke();

      ctx.font = `600 11px ${theme.fontSans}`;
      ctx.fillStyle = theme.text;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      const badgeFont = `10px ${theme.fontMono}`;
      ctx.font = badgeFont;
      const badgeW = ctx.measureText(box.badgeText).width + 10;
      ctx.font = `600 11px ${theme.fontSans}`;
      const nameText = truncateText(ctx, box.shortLabel, box.w - badgeW - 16);
      ctx.fillText(nameText, left + 8, box.y + 0.5);

      const bx = left + box.w - badgeW - 6;
      const by = box.y - 9;
      ctx.fillStyle = theme.bg;
      roundRectPath(ctx, bx, by, badgeW, 18, 5);
      ctx.fill();
      ctx.font = badgeFont;
      ctx.fillStyle = theme.muted;
      ctx.textAlign = 'center';
      ctx.fillText(box.badgeText, bx + badgeW / 2, box.y + 0.5);
    }
  }

  function scheduleDraw() {
    if (!rafId) rafId = requestAnimationFrame(draw);
  }

  function hitTestEdge(clientX, clientY) {
    const rect = canvas.getBoundingClientRect();
    const mx = clientX - rect.left;
    const my = clientY - rect.top;
    let bestIdx = -1;
    let bestDist = 11;

    for (const re of renderedEdges) {
      for (const pt of re.samples) {
        const d = Math.hypot(pt.x - mx, pt.y - my);
        if (d < bestDist) {
          bestDist = d;
          bestIdx = re.index;
        }
      }
    }
    return bestIdx;
  }

  function onMouseMove(e) {
    const idx = hitTestEdge(e.clientX, e.clientY);
    if (idx !== hoverEdgeIdx) {
      hoverEdgeIdx = idx;
      scheduleDraw();
    }
    if (idx >= 0) {
      const edge = safeEdges[idx];
      const tag = edge.from === edge.to ? ' (self-loop)' : '';
      canvas.style.cursor = 'pointer';
      showTooltip(tooltipEl, e.clientX, e.clientY, `${edge.from} → ${edge.to}${tag}`, [
        ['Count', String(edge.count || 0)],
        ['Tokens', fmtTokens(edge.total_tokens)],
        ['Cost', fmtCost(edge.total_cost_usd)],
        ['P95 Latency', fmtMs(edge.p95_duration_ms)],
        ['Errors', String(edge.error_count || 0)],
      ]);
    } else {
      canvas.style.cursor = 'default';
      hideTooltip(tooltipEl);
    }
  }

  function onMouseLeave() {
    if (hoverEdgeIdx !== -1) {
      hoverEdgeIdx = -1;
      scheduleDraw();
    }
    hideTooltip(tooltipEl);
    canvas.style.cursor = 'default';
  }

  function onClick(e) {
    if (!onSelectEdge) return;
    const idx = hitTestEdge(e.clientX, e.clientY);
    if (idx >= 0) {
      hideTooltip(tooltipEl);
      onSelectEdge(safeEdges[idx]);
    }
  }

  canvas.addEventListener('mousemove', onMouseMove);
  canvas.addEventListener('mouseleave', onMouseLeave);
  canvas.addEventListener('click', onClick);

  const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(scheduleDraw) : null;
  if (ro) ro.observe(canvas.parentElement || canvas);

  function destroy() {
    if (rafId) cancelAnimationFrame(rafId);
    canvas.removeEventListener('mousemove', onMouseMove);
    canvas.removeEventListener('mouseleave', onMouseLeave);
    canvas.removeEventListener('click', onClick);
    if (ro) ro.disconnect();
    hideTooltip(tooltipEl);
  }

  CLEANUP_MAP.set(canvas, destroy);
  draw();
  return { redraw: scheduleDraw, destroy };
}

export function renderMiniChart(canvas, items, opts = {}) {
  if (!canvas) return { destroy() {} };
  cleanupCanvas(canvas);

  const safeItems = Array.isArray(items) ? items.slice(0, 8) : [];
  const customColor = opts.color || null;
  const formatValue = typeof opts.formatValue === 'function' ? opts.formatValue : (v) => fmtTokens(v);
  let rafId = 0;

  function draw() {
    rafId = 0;
    const theme = getTheme();
    const defaultH = Math.max(120, safeItems.length * 28 + 16);
    const { ctx, width, height } = setupCanvas(canvas, defaultH);

    if (safeItems.length === 0) {
      drawEmptyState(ctx, width, height, theme, 'No data');
      return;
    }

    ctx.fillStyle = theme.surface;
    ctx.fillRect(0, 0, width, height);

    let maxVal = 0;
    for (const it of safeItems) {
      const v = Math.max(0, Number(it.value) || 0);
      if (v > maxVal) maxVal = v;
    }
    if (maxVal <= 0) maxVal = 1;

    const padX = 8;
    const padY = 8;
    const usableH = Math.max(1, height - padY * 2);
    const rowH = usableH / safeItems.length;
    const barH = Math.max(5, Math.min(8, rowH * 0.28));
    const barColor = customColor || theme.cyan;
    const innerW = Math.max(1, width - padX * 2);

    for (let i = 0; i < safeItems.length; i++) {
      const it = safeItems[i];
      const val = Math.max(0, Number(it.value) || 0);
      const valText = String(formatValue(val));
      const yTop = padY + i * rowH;

      ctx.font = `11px ${theme.fontMono}`;
      const valW = ctx.measureText(valText).width;
      ctx.fillStyle = theme.text;
      ctx.textAlign = 'right';
      ctx.textBaseline = 'top';
      ctx.fillText(valText, width - padX, yTop + 1);

      ctx.font = `11px ${theme.fontSans}`;
      ctx.fillStyle = theme.muted;
      ctx.textAlign = 'left';
      const label = truncateText(ctx, String(it.label || 'unknown'), Math.max(20, innerW - valW - 12));
      ctx.fillText(label, padX, yTop + 1);

      const trackY = yTop + Math.min(16, rowH - barH - 2);
      ctx.fillStyle = theme.elevated;
      roundRectPath(ctx, padX, trackY, innerW, barH, barH / 2);
      ctx.fill();

      const fillW = val > 0 ? Math.max(3, (val / maxVal) * innerW) : 0;
      if (fillW > 0) {
        ctx.fillStyle = barColor;
        roundRectPath(ctx, padX, trackY, fillW, barH, barH / 2);
        ctx.fill();
      }
    }
  }

  function scheduleDraw() {
    if (!rafId) rafId = requestAnimationFrame(draw);
  }

  const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(scheduleDraw) : null;
  if (ro) ro.observe(canvas.parentElement || canvas);

  function destroy() {
    if (rafId) cancelAnimationFrame(rafId);
    if (ro) ro.disconnect();
  }

  CLEANUP_MAP.set(canvas, destroy);
  draw();
  return { redraw: scheduleDraw, destroy };
}

export function renderContextFlow(canvas, flow, opts = {}) {
  const noop = { setSelected() {}, redraw() {}, resetZoom() {}, destroy() {} };
  if (!canvas) return noop;
  cleanupCanvas(canvas);

  const rawNodes = Array.isArray(flow?.nodes) ? flow.nodes : [];
  const rawEdges = Array.isArray(flow?.edges) ? flow.edges : [];
  let selectedSpanId = opts.selectedSpanId || null;
  const onSelectSpan = typeof opts.onSelectSpan === 'function' ? opts.onSelectSpan : null;
  const tooltipEl = opts.tooltipEl || null;

  const HUD_H = 24;
  const NODE_W = 196;
  const NODE_H = 42;
  const COL_STEP = 36;
  const ROW_STEP = 56;
  const PAD_X = 24;
  const PAD_Y = 18;

  const sortedNodes = rawNodes
    .map((n, idx) => ({ n, idx }))
    .sort((a, b) => {
      const sa = Number.isFinite(Number(a.n.seq)) ? Number(a.n.seq) : a.idx;
      const sb = Number.isFinite(Number(b.n.seq)) ? Number(b.n.seq) : b.idx;
      return sa !== sb ? sa - sb : a.idx - b.idx;
    })
    .map((entry) => entry.n);

  let maxDepth = 0;
  const laidOutNodes = new Array(sortedNodes.length);
  const nodeById = new Map();
  for (let i = 0; i < sortedNodes.length; i++) {
    const n = sortedNodes[i];
    const depth = Math.max(0, Math.floor(Number(n.depth) || 0));
    if (depth > maxDepth) maxDepth = depth;
    const x = PAD_X + depth * COL_STEP;
    const y = PAD_Y + i * ROW_STEP;
    const entry = { node: n, rowIndex: i, depth, x, y };
    laidOutNodes[i] = entry;
    const key = n.id != null ? n.id : n.span_id;
    if (key != null) nodeById.set(key, entry);
    if (n.span_id && !nodeById.has(n.span_id)) nodeById.set(n.span_id, entry);
  }

  const spawnGroupsMap = new Map();
  const adjacentNextEdges = [];
  for (let i = 0; i < rawEdges.length; i++) {
    const e = rawEdges[i];
    const from = nodeById.get(e.from);
    const to = nodeById.get(e.to);
    if (!from || !to) continue;
    if (e.kind === 'spawn') {
      let grp = spawnGroupsMap.get(from);
      if (!grp) {
        grp = { parent: from, children: [] };
        spawnGroupsMap.set(from, grp);
      }
      grp.children.push({ edge: e, child: to });
    } else if (to.rowIndex === from.rowIndex + 1 && to.depth === from.depth) {
      adjacentNextEdges.push({ edge: e, from, to });
    }
  }
  const spawnGroups = [];
  for (const grp of spawnGroupsMap.values()) {
    grp.children.sort((a, b) => a.child.rowIndex - b.child.rowIndex);
    let maxChildX = grp.parent.x + NODE_W;
    let lastChildMidY = grp.parent.y + NODE_H;
    for (let i = 0; i < grp.children.length; i++) {
      const c = grp.children[i].child;
      if (c.x > maxChildX) maxChildX = c.x;
      const midY = c.y + NODE_H / 2;
      if (midY > lastChildMidY) lastChildMidY = midY;
    }
    grp.maxChildX = maxChildX;
    grp.lastChildMidY = lastChildMidY;
    spawnGroups.push(grp);
  }

  const worldW = PAD_X * 2 + maxDepth * COL_STEP + NODE_W;
  const worldH = PAD_Y * 2 + Math.max(0, laidOutNodes.length - 1) * ROW_STEP + NODE_H;

  let scale = 1;
  let panX = 0;
  let panY = HUD_H;
  let hasAutoFit = false;
  let hoverNode = null;
  let rafId = 0;

  let isDragging = false;
  let dragMoved = false;
  let dragStartX = 0;
  let dragStartY = 0;
  let dragPanX = 0;
  let dragPanY = 0;

  function applyAutoFit(width, height) {
    const viewW = Math.max(1, width);
    const viewH = Math.max(1, height - HUD_H);
    const fitW = (viewW - 24) / Math.max(worldW, 1);
    const fitH = (viewH - 24) / Math.max(worldH, 1);
    // Keep initial view left-aligned and readable on tall trees without shrinking into specks.
    scale = Math.min(fitW, fitH) >= 0.72 ? Math.min(1.0, fitW, fitH) : Math.max(0.72, Math.min(1.0, fitW));
    panX = 24 - PAD_X * scale;
    panY = HUD_H + 12 - PAD_Y * scale;
    hasAutoFit = true;
  }

  function draw() {
    rafId = 0;
    const theme = getTheme();
    const { ctx, width, height } = setupCanvas(canvas, 440);

    if (laidOutNodes.length === 0) {
      drawEmptyState(ctx, width, height, theme, 'No context flow recorded');
      return;
    }

    if (!hasAutoFit) applyAutoFit(width, height);

    ctx.fillStyle = theme.surface;
    ctx.fillRect(0, 0, width, height);

    // Clip and transform world viewport below HUD header
    ctx.save();
    ctx.beginPath();
    ctx.rect(0, HUD_H, width, Math.max(0, height - HUD_H));
    ctx.clip();

    const visMinX = (0 - panX) / scale;
    const visMaxX = (width - panX) / scale;
    const visMinY = (HUD_H - panY) / scale;
    const visMaxY = (height - panY) / scale;

    ctx.translate(panX, panY);
    ctx.scale(scale, scale);

    // Draw orthogonal trunk-and-branch spawn connectors per parent so edges never stack into a cable.
    for (let i = 0; i < spawnGroups.length; i++) {
      const grp = spawnGroups[i];
      const p = grp.parent;
      const trunkX = p.x + 14;
      const trunkStartY = p.y + NODE_H;
      if (grp.lastChildMidY < visMinY - 40 || trunkStartY > visMaxY + 40 || grp.maxChildX < visMinX - 40 || trunkX > visMaxX + 40) {
        continue;
      }

      const parentActive =
        hoverNode === p || (selectedSpanId && p.node.span_id === selectedSpanId);

      // Single vertical trunk rail from parent's bottom-left anchor to its last child's Y midpoint
      let trunkEndY = trunkStartY;
      for (let j = 0; j < grp.children.length; j++) {
        const c = grp.children[j].child;
        if (c.x > trunkX) trunkEndY = Math.max(trunkEndY, c.y + NODE_H / 2);
      }
      if (trunkEndY > trunkStartY) {
        const y0 = Math.max(trunkStartY, visMinY - 24);
        const y1 = Math.min(trunkEndY - 6, visMaxY + 24);
        if (y1 > y0) {
          ctx.strokeStyle = parentActive ? theme.cyan : theme.border;
          ctx.lineWidth = 1.5;
          ctx.globalAlpha = parentActive ? 0.85 : 0.75;
          ctx.setLineDash([]);
          ctx.beginPath();
          ctx.moveTo(trunkX, y0);
          ctx.lineTo(trunkX, y1);
          ctx.stroke();
        }
      }

      // Rounded horizontal branch stub + arrowhead into each visible child's left edge
      for (let j = 0; j < grp.children.length; j++) {
        const { edge: e, child: c } = grp.children[j];
        const midY = c.y + NODE_H / 2;
        if (midY < visMinY - 24 || midY > visMaxY + 24) continue;
        if (c.x <= trunkX) continue;

        const isError = Boolean(e.is_error);
        const isGrowth = (Number(e.context_delta) || 0) > 2000;
        const isRelated =
          parentActive || hoverNode === c || (selectedSpanId && c.node.span_id === selectedSpanId);
        const color = isError ? theme.rose : isGrowth ? theme.amber : theme.cyan;
        const r = Math.min(7, Math.max(2, midY - trunkStartY), Math.max(2, c.x - trunkX - 6));
        const tipX = c.x - 1;

        ctx.strokeStyle = color;
        ctx.lineWidth = isRelated ? 1.8 : isError || isGrowth ? 1.6 : 1.3;
        ctx.globalAlpha = isRelated ? 0.95 : isError || isGrowth ? 0.9 : 0.6;
        ctx.setLineDash([]);
        ctx.beginPath();
        ctx.moveTo(trunkX, midY - r);
        ctx.quadraticCurveTo(trunkX, midY, trunkX + r, midY);
        ctx.lineTo(tipX, midY);
        ctx.stroke();

        ctx.globalAlpha = isRelated || isError || isGrowth ? 0.95 : 0.75;
        drawArrowhead(ctx, tipX, midY, 0, 5.5, color);
      }
    }

    // Draw subtle dashed "next" connectors only between adjacent sibling rows
    for (let i = 0; i < adjacentNextEdges.length; i++) {
      const { edge: e, from, to } = adjacentNextEdges[i];
      if (to.y < visMinY - 24 || from.y + NODE_H > visMaxY + 24 || from.x + NODE_W < visMinX || from.x > visMaxX) {
        continue;
      }
      const isError = Boolean(e.is_error);
      const isGrowth = (Number(e.context_delta) || 0) > 2000;
      const isRelated =
        (hoverNode && (hoverNode === from || hoverNode === to)) ||
        (selectedSpanId && (from.node.span_id === selectedSpanId || to.node.span_id === selectedSpanId));
      const color = isError ? theme.rose : isGrowth ? theme.amber : theme.muted;
      const cx = from.x + NODE_W / 2;
      const y0 = from.y + NODE_H;
      const y1 = to.y - 1;

      ctx.strokeStyle = color;
      ctx.lineWidth = isRelated ? 1.6 : 1.1;
      ctx.globalAlpha = isRelated ? 0.9 : isError || isGrowth ? 0.85 : 0.42;
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(cx, y0);
      ctx.lineTo(cx, y1);
      ctx.stroke();

      ctx.setLineDash([]);
      ctx.globalAlpha = isRelated || isError || isGrowth ? 0.9 : 0.55;
      drawArrowhead(ctx, cx, y1, Math.PI / 2, 4.5, color);
    }
    ctx.globalAlpha = 1;
    ctx.setLineDash([]);

    // Draw only node cards visible in current vertical viewport
    const minRow = Math.max(0, Math.floor((visMinY - PAD_Y - NODE_H) / ROW_STEP));
    const maxRow = Math.min(laidOutNodes.length - 1, Math.ceil((visMaxY - PAD_Y) / ROW_STEP));

    for (let i = minRow; i <= maxRow; i++) {
      const entry = laidOutNodes[i];
      if (entry.x + NODE_W < visMinX || entry.x > visMaxX) continue;

      const n = entry.node;
      const x = entry.x;
      const y = entry.y;
      const hasErr = n.status === 'error' || (Number(n.error_count) || 0) > 0;
      const isSelected = selectedSpanId && n.span_id === selectedSpanId;
      const isHover = hoverNode === entry;
      const kindColor = spanColor(n.kind, n.status, theme);

      ctx.fillStyle = theme.elevated;
      roundRectPath(ctx, x, y, NODE_W, NODE_H, 7);
      ctx.fill();

      if (hasErr) {
        ctx.save();
        ctx.clip();
        ctx.fillStyle = theme.rose;
        ctx.fillRect(x, y, 3, NODE_H);
        ctx.restore();
      }

      ctx.strokeStyle = hasErr ? theme.rose : isSelected ? theme.cyan : isHover ? theme.text : theme.border;
      ctx.lineWidth = isSelected ? 2 : hasErr || isHover ? 1.5 : 1;
      roundRectPath(ctx, x + 0.5, y + 0.5, NODE_W - 1, NODE_H - 1, 7);
      ctx.stroke();

      // Top line: #seq, kind dot, truncated name, optional ×N repeat badge
      const topY = y + 14;
      const seqTag = `#${n.seq ?? i + 1}`;
      ctx.font = `10px ${theme.fontMono}`;
      const seqW = ctx.measureText(seqTag).width;
      ctx.fillStyle = theme.muted;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      ctx.fillText(seqTag, x + 8, topY);

      const dotX = x + 8 + seqW + 8;
      ctx.fillStyle = kindColor;
      ctx.beginPath();
      ctx.arc(dotX, topY, 3.5, 0, Math.PI * 2);
      ctx.fill();

      const repeatCount = Number(n.repeat_count) || 1;
      let rightLimit = x + NODE_W - 8;
      if (repeatCount > 1) {
        const badge = `×${repeatCount}`;
        ctx.font = `600 9.5px ${theme.fontMono}`;
        const bw = ctx.measureText(badge).width + 8;
        const bh = 14;
        const bx = rightLimit - bw;
        const by = topY - bh / 2;
        ctx.fillStyle = theme.amber;
        roundRectPath(ctx, bx, by, bw, bh, 4);
        ctx.fill();
        ctx.fillStyle = theme.isLight ? '#FFFFFF' : '#0B0E14';
        ctx.textAlign = 'center';
        ctx.fillText(badge, bx + bw / 2, topY + 0.5);
        rightLimit = bx - 5;
      }

      const nameX = dotX + 7;
      ctx.font = `600 11px ${theme.fontSans}`;
      ctx.fillStyle = theme.text;
      ctx.textAlign = 'left';
      const label = truncateText(ctx, n.name || n.span_id || 'span', rightLimit - nameX);
      if (label) ctx.fillText(label, nameX, topY + 0.5);

      // Bottom metrics sub-line: in/out tok, +Δ context delta, duration
      const subY = y + 30;
      const inTok = Number(n.input_tokens) || 0;
      const outTok = Number(n.output_tokens) || 0;
      const delta = Number(n.context_delta) || 0;
      const durText = fmtMs(n.duration_ms);
      const tokText = inTok === 0 && outTok === 0 ? '—' : `${fmtTokens(inTok)}/${fmtTokens(outTok)} tok`;

      ctx.font = `9.5px ${theme.fontMono}`;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';

      let curX = x + 8;
      const maxSubX = x + NODE_W - 8;

      const tokFit = truncateText(ctx, tokText, maxSubX - curX);
      if (tokFit) {
        ctx.fillStyle = theme.muted;
        ctx.fillText(tokFit, curX, subY);
        curX += ctx.measureText(tokFit).width;
      }

      if (delta > 0 && maxSubX - curX > 24) {
        const deltaStr = ` · +Δ${fmtTokens(delta)}`;
        const deltaFit = truncateText(ctx, deltaStr, maxSubX - curX);
        if (deltaFit) {
          ctx.fillStyle = delta > 2000 ? theme.amber : theme.muted;
          ctx.fillText(deltaFit, curX, subY);
          curX += ctx.measureText(deltaFit).width;
        }
      }

      if (maxSubX - curX > 20) {
        const durStr = ` · ${durText}`;
        const durFit = truncateText(ctx, durStr, maxSubX - curX);
        if (durFit) {
          ctx.fillStyle = theme.muted;
          ctx.fillText(durFit, curX, subY);
        }
      }
    }

    ctx.restore();

    // Fixed HUD header bar
    ctx.fillStyle = theme.elevated;
    ctx.fillRect(0, 0, width, HUD_H - 2);
    ctx.strokeStyle = theme.border;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(0, HUD_H - 1.5);
    ctx.lineTo(width, HUD_H - 1.5);
    ctx.stroke();

    ctx.fillStyle = theme.muted;
    ctx.font = `10px ${theme.fontMono}`;
    ctx.textBaseline = 'middle';
    const foldedPart = (flow?.folded_spans || 0) > 0 ? ` · ${flow.folded_spans} folded` : '';
    const truncPart = flow?.truncated ? ' · truncated' : '';
    ctx.textAlign = 'left';
    ctx.fillText(`CONTEXT FLOW · ${laidOutNodes.length} nodes${foldedPart}${truncPart}`, 8, (HUD_H - 2) / 2);
    ctx.textAlign = 'right';
    ctx.fillText(`Zoom ${Math.round(scale * 100)}% · Scroll/drag to pan, ⌘/Ctrl+scroll to zoom, click card`, width - 8, (HUD_H - 2) / 2);
  }

  function scheduleDraw() {
    if (!rafId) rafId = requestAnimationFrame(draw);
  }

  function hitTestNode(clientX, clientY) {
    if (laidOutNodes.length === 0) return null;
    const rect = canvas.getBoundingClientRect();
    const mx = clientX - rect.left;
    const my = clientY - rect.top;
    if (my < HUD_H) return null;

    const wx = (mx - panX) / scale;
    const wy = (my - panY) / scale;
    const row = Math.floor((wy - PAD_Y) / ROW_STEP);
    if (row < 0 || row >= laidOutNodes.length) return null;

    const entry = laidOutNodes[row];
    if (wx >= entry.x && wx <= entry.x + NODE_W && wy >= entry.y && wy <= entry.y + NODE_H) {
      return entry;
    }
    return null;
  }

  function onWheel(e) {
    if (laidOutNodes.length === 0) return;
    e.preventDefault();
    const rect = canvas.getBoundingClientRect();
    const mx = e.clientX - rect.left;
    const my = e.clientY - rect.top;

    if (e.ctrlKey || e.metaKey) {
      const wx = (mx - panX) / scale;
      const wy = (my - panY) / scale;
      const factor = Math.exp(-e.deltaY * 0.0015);
      const nextScale = Math.max(0.15, Math.min(2.5, scale * factor));
      panX = mx - wx * nextScale;
      panY = my - wy * nextScale;
      scale = nextScale;
      scheduleDraw();
      return;
    }

    // Plain wheel / two-finger trackpad swipe pans smoothly in X/Y.
    panX -= e.deltaX;
    panY -= e.deltaY;
    hideTooltip(tooltipEl);
    scheduleDraw();
  }

  function onMouseDown(e) {
    if (e.button !== 0) return;
    isDragging = true;
    dragMoved = false;
    dragStartX = e.clientX;
    dragStartY = e.clientY;
    dragPanX = panX;
    dragPanY = panY;
    canvas.style.cursor = 'grabbing';
  }

  function onMouseMove(e) {
    if (isDragging) {
      const dx = e.clientX - dragStartX;
      const dy = e.clientY - dragStartY;
      if (Math.abs(dx) > 4 || Math.abs(dy) > 4) dragMoved = true;
      panX = dragPanX + dx;
      panY = dragPanY + dy;
      hideTooltip(tooltipEl);
      scheduleDraw();
      return;
    }

    if (e.target !== canvas) return;

    const hit = hitTestNode(e.clientX, e.clientY);
    if (hit !== hoverNode) {
      hoverNode = hit;
      scheduleDraw();
    }
    if (hit) {
      const n = hit.node;
      const delta = Number(n.context_delta) || 0;
      const rows = [
        ['Seq', `#${n.seq ?? hit.rowIndex + 1}`],
        ['Kind', n.kind || 'unknown'],
        ['Model', n.model || '—'],
        ['Repeat', `×${n.repeat_count || 1}`],
        ['Tokens', `${fmtTokens(n.input_tokens)} in / ${fmtTokens(n.output_tokens)} out`],
        ['Context Δ', `${delta >= 0 ? '+' : ''}${fmtTokens(delta)}`],
        ['Cache Hit', fmtPct(n.cache_hit_ratio)],
        ['Duration', fmtMs(n.duration_ms)],
        ['Cost', fmtCost(n.cost_usd)],
      ];
      if (n.status === 'error' || (Number(n.error_count) || 0) > 0) {
        rows.push(['Errors', String(n.error_count || 1)]);
      }
      canvas.style.cursor = 'pointer';
      showTooltip(tooltipEl, e.clientX, e.clientY, n.name || n.span_id || 'span', rows);
    } else {
      canvas.style.cursor = 'grab';
      hideTooltip(tooltipEl);
    }
  }

  function onMouseUp(e) {
    if (!isDragging) return;
    isDragging = false;
    canvas.style.cursor = hoverNode ? 'pointer' : 'grab';
    if (!dragMoved) {
      const hit = hitTestNode(e.clientX, e.clientY);
      if (hit && hit.node.span_id) {
        selectedSpanId = hit.node.span_id;
        hideTooltip(tooltipEl);
        scheduleDraw();
        if (onSelectSpan) onSelectSpan(hit.node.span_id);
      }
    }
  }

  function onDoubleClick() {
    resetZoom();
  }

  function onMouseLeave() {
    if (hoverNode !== null) {
      hoverNode = null;
      scheduleDraw();
    }
    hideTooltip(tooltipEl);
  }

  canvas.addEventListener('wheel', onWheel, { passive: false });
  canvas.addEventListener('mousedown', onMouseDown);
  window.addEventListener('mousemove', onMouseMove);
  window.addEventListener('mouseup', onMouseUp);
  canvas.addEventListener('dblclick', onDoubleClick);
  canvas.addEventListener('mouseleave', onMouseLeave);

  const ro = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(scheduleDraw) : null;
  if (ro) ro.observe(canvas.parentElement || canvas);

  function setSelected(spanId) {
    const next = spanId || null;
    if (selectedSpanId === next) return;
    selectedSpanId = next;
    scheduleDraw();
  }

  function redraw() {
    scheduleDraw();
  }

  function resetZoom() {
    hasAutoFit = false;
    scheduleDraw();
  }

  function destroy() {
    if (rafId) cancelAnimationFrame(rafId);
    canvas.removeEventListener('wheel', onWheel);
    canvas.removeEventListener('mousedown', onMouseDown);
    window.removeEventListener('mousemove', onMouseMove);
    window.removeEventListener('mouseup', onMouseUp);
    canvas.removeEventListener('dblclick', onDoubleClick);
    canvas.removeEventListener('mouseleave', onMouseLeave);
    if (ro) ro.disconnect();
    hideTooltip(tooltipEl);
  }

  CLEANUP_MAP.set(canvas, destroy);
  draw();
  return { setSelected, redraw, resetZoom, destroy };
}
