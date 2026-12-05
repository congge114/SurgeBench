"use strict";

const byId = (id) => document.getElementById(id);
const integer = new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 });
const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
const percent = new Intl.NumberFormat(undefined, { style: "percent", maximumFractionDigits: 2 });
const clock = new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit", second: "2-digit" });
const palette = getComputedStyle(document.documentElement);
const recent = [];
const historyLimit = 120;
const windowMs = 60_000;

const activity = {
  canvas: byId("activity-chart"),
  axes: ["QPS", "VUs"],
  series: [
    { key: "window_qps", color: "--mint", axis: 0 },
    { key: "active_vus", color: "--blue", axis: 1 },
  ],
};
const latency = {
  canvas: byId("latency-chart"),
  axes: ["ms"],
  series: [
    { key: "p50_ms", color: "--mint", axis: 0 },
    { key: "p90_ms", color: "--blue", axis: 0 },
    { key: "p95_ms", color: "--violet", axis: 0 },
    { key: "p99_ms", color: "--amber", axis: 0 },
    { key: "p999_ms", color: "--pink", axis: 0 },
  ],
};

const errorLabels = {
  timeout: "Timeout",
  conn_refused: "Connection refused",
  eof_reset: "EOF or connection reset",
  dns_error: "DNS error",
  tls_error: "TLS error",
  chaos_dropped: "Chaos drop",
  other: "Other",
};

function setConnection(state, label) {
  const badge = byId("connection");
  badge.dataset.state = state;
  badge.textContent = label;
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function showStatuses(statuses) {
  const panel = byId("statuses");
  const codes = Object.entries(statuses).sort(([a], [b]) => Number(a) - Number(b));
  if (!codes.length) {
    panel.replaceChildren(element("li", "No status codes recorded", "empty"));
    return;
  }
  const total = codes.reduce((sum, [, count]) => sum + count, 0);
  panel.replaceChildren(...codes.map(([code, count]) => {
    const share = total > 0 ? count / total : 0;
    const row = element("li", "", "status-row status-" + code[0]);
    const track = element("span", "", "bar");
    track.setAttribute("aria-hidden", "true");
    const fill = element("span");
    fill.style.width = (share * 100) + "%";
    track.append(fill);
    row.append(element("span", code), track,
      element("span", integer.format(count) + " · " + percent.format(share), "status-count"));
    return row;
  }));
}

function showErrors(errors) {
  const panel = byId("errors");
  const sorted = Object.entries(errors).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
  if (!sorted.length) {
    const row = element("tr");
    const message = element("td", "No errors recorded", "empty");
    message.colSpan = 2;
    row.append(message);
    panel.replaceChildren(row);
    return;
  }
  panel.replaceChildren(...sorted.map(([key, count]) => {
    const row = element("tr");
    row.append(element("td", Object.hasOwn(errorLabels, key) ? errorLabels[key] : key),
      element("td", integer.format(count)));
    return row;
  }));
}

function renderSnapshot(sample) {
  const snap = sample.snapshot;
  byId("active-vus").textContent = integer.format(snap.active_vus);
  byId("qps").textContent = decimal.format(snap.window_qps);
  byId("success-rate").textContent = percent.format(snap.success_rate);
  byId("throughput").textContent = decimal.format(snap.throughput_mbps);
  byId("total-requests").textContent = integer.format(snap.total_requests);
  byId("chaos-count").textContent = integer.format(snap.chaos_count);
  byId("last-update").textContent = "Last update " + clock.format(sample.time);
  showStatuses(snap.status_codes || {});
  showErrors(snap.error_breakdown || {});
}

function axisStep(maximum, integerOnly) {
  if (!(maximum > 0)) return integerOnly ? 1 : 0.25;
  const raw = Math.max(maximum / 4, integerOnly ? 1 : 0.001);
  const power = 10 ** Math.floor(Math.log10(raw));
  const scale = raw / power;
  const step = (scale <= 1 ? 1 : scale <= 2 ? 2 : scale <= 2.5 ? 2.5 : scale <= 5 ? 5 : 10) * power;
  return integerOnly ? Math.ceil(step) : step;
}

function drawChart(chart) {
  const { width, height } = chart.canvas.getBoundingClientRect();
  const ctx = chart.canvas.getContext("2d");
  if (!ctx || width < 100 || height < 100) return;
  const ratio = window.devicePixelRatio || 1;
  chart.canvas.width = Math.round(width * ratio);
  chart.canvas.height = Math.round(height * ratio);
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);

  const left = 48;
  const right = width - (chart.axes.length > 1 ? 46 : 14);
  const top = 27;
  const bottom = height - 28;
  const end = recent.at(-1)?.time ?? 0;
  const points = recent.filter((sample) => sample.time >= end - windowMs);
  const steps = chart.axes.map((axis, index) => {
    let maximum = 0;
    for (const point of points) {
      for (const line of chart.series) {
        if (line.axis === index) maximum = Math.max(maximum, point.values[line.key] || 0);
      }
    }
    return axisStep(maximum, axis === "VUs");
  });
  const x = (time) => left + (time - end + windowMs) / windowMs * (right - left);
  const y = (value, axis) => bottom - value / (steps[axis] * 4) * (bottom - top);
  const compact = new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 3 });
  ctx.font = "12px system-ui, sans-serif";
  ctx.fillStyle = "#a4b0c4";
  ctx.strokeStyle = "#2b374a";
  ctx.lineWidth = 1;

  ctx.textAlign = "left";
  ctx.fillText(chart.axes[0], left, 14);
  if (chart.axes.length > 1) {
    ctx.textAlign = "right";
    ctx.fillText(chart.axes[1], right, 14);
  }
  ctx.textBaseline = "middle";
  for (let level = 0; level <= 4; level++) {
    const row = bottom - (bottom - top) * level / 4;
    ctx.beginPath();
    ctx.moveTo(left, row);
    ctx.lineTo(right, row);
    ctx.stroke();
    ctx.textAlign = "right";
    ctx.fillText(compact.format(steps[0] * level), left - 7, row);
    if (chart.axes.length > 1) {
      ctx.textAlign = "left";
      ctx.fillText(compact.format(steps[1] * level), right + 7, row);
    }
  }

  ctx.textBaseline = "top";
  ctx.textAlign = "center";
  for (const seconds of (width < 360 ? [60, 30, 0] : [60, 45, 30, 15, 0])) {
    ctx.fillText(seconds ? "−" + seconds + "s" : "0s", x(end - seconds * 1000), bottom + 9);
  }
  if (!points.length) {
    ctx.fillText("Waiting for telemetry", (left + right) / 2, (top + bottom) / 2);
    return;
  }

  ctx.lineWidth = 2;
  ctx.lineJoin = "round";
  ctx.lineCap = "round";
  for (const line of chart.series) {
    const color = palette.getPropertyValue(line.color).trim();
    ctx.strokeStyle = color;
    ctx.fillStyle = color;
    ctx.beginPath();
    let previous = null;
    for (const point of points) {
      const px = x(point.time);
      const py = y(point.values[line.key] || 0, line.axis);
      if (previous) ctx.lineTo(px, py);
      else ctx.moveTo(px, py);
      previous = { px, py };
    }
    ctx.stroke();
    ctx.beginPath();
    ctx.arc(previous.px, previous.py, 3, 0, 2 * Math.PI);
    ctx.fill();
  }
}

let pendingDraw = false;
function scheduleDraw() {
  if (pendingDraw) return;
  pendingDraw = true;
  window.requestAnimationFrame(() => {
    pendingDraw = false;
    drawChart(activity);
    drawChart(latency);
  });
}

const source = new EventSource("/events");
source.onopen = () => setConnection("connected", "Connected");
source.onerror = () => setConnection("reconnecting", "Reconnecting");
source.addEventListener("metrics", (event) => {
  let snapshot;
  try {
    snapshot = JSON.parse(event.data);
  } catch {
    return;
  }
  if (!snapshot || !Number.isSafeInteger(snapshot.event_id)) return;
  const id = snapshot.event_id;
  const time = Date.parse(snapshot.timestamp);
  if (!Number.isFinite(time) || recent.some((sample) => sample.id === id)) return;
  const values = {
    ...snapshot.window_latency,
    active_vus: snapshot.active_vus,
    window_qps: snapshot.window_qps,
  };
  recent.push({ id, time, values, snapshot });
  recent.sort((a, b) => a.id - b.id);
  if (recent.length > historyLimit) recent.shift();

  const latest = recent.at(-1);
  renderSnapshot(latest);
  scheduleDraw();
  if (latest.snapshot.finished) {
    source.close();
    setConnection("finished", "Benchmark Finished");
  }
});

const resize = new ResizeObserver(scheduleDraw);
resize.observe(activity.canvas);
resize.observe(latency.canvas);
scheduleDraw();
