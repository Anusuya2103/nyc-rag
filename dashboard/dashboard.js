const palette = {
  ink: "#1d3029",
  muted: "#84918a",
  grid: "#e8eeea",
  green: "#2b8062",
  coral: "#d87651",
  blue: "#638bad",
};

const numberFormat = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const currencyFormat = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
  maximumFractionDigits: 2,
});
const compactFormat = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 1,
});

let dashboardData = null;
let toastTimer = null;
let refreshInProgress = false;

function showToast(message) {
  const toast = document.getElementById("toast");
  toast.textContent = message;
  toast.classList.add("is-visible");
  window.clearTimeout(toastTimer);
  toastTimer = window.setTimeout(() => toast.classList.remove("is-visible"), 3800);
}

function setServiceStatus(health) {
  const dot = document.getElementById("data-status-dot");
  const label = document.getElementById("data-status");
  const isReady = health.data === "ok";
  dot.classList.toggle("is-ready", isReady);
  dot.classList.toggle("is-error", !isReady);
  label.textContent = isReady ? "Gold tables ready" : "Data tables unavailable";
  document.querySelector(".live-indicator").innerHTML = health.api === "ok"
    ? "<i></i> API ONLINE"
    : "<i></i> API OFFLINE";
  document.querySelector(".live-indicator").classList.toggle("is-offline", health.api !== "ok");
}

function getCanvasContext(canvas) {
  const bounds = canvas.getBoundingClientRect();
  const ratio = window.devicePixelRatio || 1;
  const width = Math.max(bounds.width, 120);
  const height = Math.max(bounds.height, 140);
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  const context = canvas.getContext("2d");
  context.scale(ratio, ratio);
  context.clearRect(0, 0, width, height);
  context.font = "10px 'DM Mono', Consolas, monospace";
  context.fillStyle = palette.muted;
  return { context, width, height };
}

function drawEmpty(canvas, message = "No records for this selection") {
  const { context, width, height } = getCanvasContext(canvas);
  context.textAlign = "center";
  context.textBaseline = "middle";
  context.fillStyle = palette.muted;
  context.fillText(message, width / 2, height / 2);
}

function drawDailyChart(rows) {
  const canvas = document.getElementById("daily-chart");
  if (!rows.length) return drawEmpty(canvas);
  const { context, width, height } = getCanvasContext(canvas);
  const margin = { top: 10, right: 12, bottom: 28, left: 44 };
  const plotWidth = width - margin.left - margin.right;
  const plotHeight = height - margin.top - margin.bottom;
  const maxValue = Math.max(...rows.map((row) => Number(row.trips) || 0), 1);
  const gridMax = Math.ceil(maxValue / 10000) * 10000 || maxValue;

  context.textAlign = "right";
  context.textBaseline = "middle";
  for (let tick = 0; tick <= 4; tick += 1) {
    const value = (gridMax * tick) / 4;
    const y = margin.top + plotHeight - (plotHeight * tick) / 4;
    context.strokeStyle = palette.grid;
    context.lineWidth = 1;
    context.beginPath();
    context.moveTo(margin.left, y);
    context.lineTo(width - margin.right, y);
    context.stroke();
    context.fillStyle = palette.muted;
    context.fillText(compactFormat.format(value), margin.left - 7, y);
  }

  const points = rows.map((row, index) => ({
    x: margin.left + (rows.length === 1 ? plotWidth / 2 : (plotWidth * index) / (rows.length - 1)),
    y: margin.top + plotHeight - (Number(row.trips) / gridMax) * plotHeight,
  }));
  const area = context.createLinearGradient(0, margin.top, 0, margin.top + plotHeight);
  area.addColorStop(0, "rgba(43, 128, 98, 0.21)");
  area.addColorStop(1, "rgba(43, 128, 98, 0.015)");
  context.beginPath();
  context.moveTo(points[0].x, margin.top + plotHeight);
  points.forEach((point) => context.lineTo(point.x, point.y));
  context.lineTo(points[points.length - 1].x, margin.top + plotHeight);
  context.closePath();
  context.fillStyle = area;
  context.fill();

  context.beginPath();
  points.forEach((point, index) => {
    if (index === 0) context.moveTo(point.x, point.y);
    else context.lineTo(point.x, point.y);
  });
  context.strokeStyle = palette.green;
  context.lineWidth = 2.3;
  context.lineJoin = "round";
  context.stroke();

  const labelIndexes = new Set([0, Math.floor((rows.length - 1) / 2), rows.length - 1]);
  context.textAlign = "center";
  context.textBaseline = "top";
  context.fillStyle = palette.muted;
  labelIndexes.forEach((index) => {
    if (index < 0 || !rows[index]) return;
    const date = String(rows[index].pickup_date).slice(5);
    context.fillText(date, points[index].x, height - margin.bottom + 9);
  });
}

function drawHorizontalBars(canvas, rows, labelKey, valueKey, color, limit = 8) {
  const data = rows.slice(0, limit);
  if (!data.length) return drawEmpty(canvas);
  const { context, width, height } = getCanvasContext(canvas);
  const margin = { top: 7, right: 45, bottom: 7, left: Math.min(132, width * 0.43) };
  const plotWidth = Math.max(50, width - margin.left - margin.right);
  const plotHeight = height - margin.top - margin.bottom;
  const gap = Math.min(10, plotHeight * 0.04);
  const barHeight = Math.max(8, (plotHeight - gap * (data.length - 1)) / data.length);
  const maxValue = Math.max(...data.map((row) => Number(row[valueKey]) || 0), 1);

  data.forEach((row, index) => {
    const y = margin.top + index * (barHeight + gap);
    const value = Number(row[valueKey]) || 0;
    const barWidth = (value / maxValue) * plotWidth;
    context.textAlign = "right";
    context.textBaseline = "middle";
    context.fillStyle = palette.ink;
    const label = String(row[labelKey] ?? "Unknown");
    context.fillText(label.length > 19 ? `${label.slice(0, 18)}…` : label, margin.left - 8, y + barHeight / 2);
    context.fillStyle = color;
    context.beginPath();
    context.roundRect(margin.left, y, Math.max(2, barWidth), barHeight, 2);
    context.fill();
    context.textAlign = "left";
    context.fillStyle = palette.muted;
    context.fillText(compactFormat.format(value), margin.left + barWidth + 7, y + barHeight / 2);
  });
}

function drawHourlyChart(rows) {
  const canvas = document.getElementById("hourly-chart");
  if (!rows.length) return drawEmpty(canvas);
  const { context, width, height } = getCanvasContext(canvas);
  const margin = { top: 12, right: 8, bottom: 27, left: 37 };
  const plotWidth = width - margin.left - margin.right;
  const plotHeight = height - margin.top - margin.bottom;
  const maxValue = Math.max(...rows.map((row) => Number(row.trips) || 0), 1);
  const gap = Math.max(2, Math.min(6, plotWidth / rows.length / 4));
  const barWidth = (plotWidth - gap * (rows.length - 1)) / rows.length;

  for (let tick = 0; tick <= 3; tick += 1) {
    const y = margin.top + plotHeight - (plotHeight * tick) / 3;
    context.strokeStyle = palette.grid;
    context.beginPath();
    context.moveTo(margin.left, y);
    context.lineTo(width - margin.right, y);
    context.stroke();
  }

  rows.forEach((row, index) => {
    const value = Number(row.trips) || 0;
    const barHeight = (value / maxValue) * plotHeight;
    const x = margin.left + index * (barWidth + gap);
    const y = margin.top + plotHeight - barHeight;
    context.fillStyle = index >= 7 && index <= 10 ? palette.coral : palette.blue;
    context.beginPath();
    context.roundRect(x, y, Math.max(1, barWidth), barHeight, [2, 2, 0, 0]);
    context.fill();
    if (index % 3 === 0) {
      context.textAlign = "center";
      context.textBaseline = "top";
      context.fillStyle = palette.muted;
      context.fillText(String(row.pickup_hour).padStart(2, "0"), x + barWidth / 2, height - margin.bottom + 9);
    }
  });
}

function groupRows(rows, key) {
  const grouped = new Map();
  rows.forEach((row) => {
    const label = String(row[key] ?? "Unknown");
    const current = grouped.get(label) || { label, trips: 0, revenue: 0, weightedFare: 0 };
    const trips = Number(row.trips) || 0;
    current.trips += trips;
    current.revenue += Number(row.total_revenue) || 0;
    current.weightedFare += (Number(row.avg_fare) || 0) * trips;
    grouped.set(label, current);
  });
  return [...grouped.values()].map((row) => ({
    ...row,
    avg_fare: row.trips ? row.weightedFare / row.trips : 0,
  }));
}

function fillSelect(select, values, firstLabel) {
  select.replaceChildren();
  const allOption = document.createElement("option");
  allOption.value = "all";
  allOption.textContent = firstLabel;
  select.append(allOption);
  values.forEach((value) => {
    const option = document.createElement("option");
    option.value = value;
    option.textContent = value;
    select.append(option);
  });
}

function setKpis(dailyRows, zoneRows) {
  const dailyTrips = dailyRows.reduce((total, row) => total + (Number(row.trips) || 0), 0);
  const tripRows = zoneRows.length ? zoneRows : dailyRows;
  const trips = tripRows.reduce((total, row) => total + (Number(row.trips) || 0), 0);
  const revenue = tripRows.reduce((total, row) => total + (Number(row.total_revenue) || 0), 0);
  const weightedFare = tripRows.reduce(
    (total, row) => total + (Number(row.avg_fare) || 0) * (Number(row.trips) || 0),
    0,
  );
  const zones = new Set(zoneRows.map((row) => row.pickup_zone)).size;
  document.getElementById("kpi-trips").textContent = numberFormat.format(trips || dailyTrips);
  document.getElementById("kpi-fare").textContent = currencyFormat.format(trips ? weightedFare / trips : 0);
  document.getElementById("kpi-revenue").textContent = currencyFormat.format(revenue);
  document.getElementById("kpi-zones").textContent = numberFormat.format(zones);
  document.getElementById("kpi-days").textContent = `${dailyRows.length} active days in range`;
}

function renderDashboard() {
  if (!dashboardData) return;
  const from = document.getElementById("date-from").value;
  const to = document.getElementById("date-to").value;
  const selectedMonth = document.getElementById("month-filter").value;
  const selectedBorough = document.getElementById("borough-filter").value;
  const dailyRows = dashboardData.daily.filter((row) => {
    const date = row.pickup_date;
    return date >= from && date <= to && (selectedMonth === "all" || date.slice(0, 7) === selectedMonth);
  });
  const zoneRows = dashboardData.zone_daily.filter((row) => {
    return row.pickup_date >= from
      && row.pickup_date <= to
      && (selectedMonth === "all" || row.pickup_date.slice(0, 7) === selectedMonth)
      && (selectedBorough === "all" || row.borough === selectedBorough);
  });
  const dailyTrend = selectedBorough === "all"
    ? dailyRows
    : groupRows(zoneRows, "pickup_date").map((row) => ({ pickup_date: row.label, trips: row.trips }));
  const topZones = groupRows(zoneRows, "pickup_zone").sort((left, right) => right.trips - left.trips).slice(0, 10);
  const boroughs = groupRows(
    dashboardData.zone_daily.filter((row) => row.pickup_date >= from && row.pickup_date <= to
      && (selectedMonth === "all" || row.pickup_date.slice(0, 7) === selectedMonth)),
    "borough",
  ).sort((left, right) => right.trips - left.trips);

  setKpis(dailyRows, zoneRows);
  drawDailyChart(dailyTrend);
  drawHorizontalBars(document.getElementById("zone-chart"), topZones, "label", "trips", palette.coral, 10);
  drawHorizontalBars(document.getElementById("borough-chart"), boroughs, "label", "trips", palette.green, 8);
  drawHourlyChart(dashboardData.hourly);
  const monthLabel = selectedMonth === "all" ? "ALL AVAILABLE" : selectedMonth;
  document.getElementById("period-chip").textContent = monthLabel.toUpperCase();
  document.getElementById("daily-range").textContent = dailyRows.length
    ? `${dailyRows[0].pickup_date} — ${dailyRows[dailyRows.length - 1].pickup_date}`
    : "No dates in selected range";
}

function showAnswer(result) {
  document.getElementById("answer-state").hidden = true;
  document.getElementById("answer-result").hidden = false;
  document.getElementById("answer-text").textContent = result.answer || "No answer returned.";
  const confidence = Math.max(0, Math.min(1, Number(result.confidence) || 0));
  document.getElementById("confidence-value").textContent = `${Math.round(confidence * 100)}%`;
  document.getElementById("confidence-bar").style.width = `${confidence * 100}%`;
  const list = document.getElementById("source-list");
  list.replaceChildren();
  (result.sources || []).forEach((source) => {
    const item = document.createElement("li");
    item.textContent = source;
    list.append(item);
  });
  if (!result.sources?.length) {
    const empty = document.createElement("li");
    empty.textContent = "No supporting rows";
    list.append(empty);
  }
}

async function submitQuestion(event) {
  event.preventDefault();
  const input = document.getElementById("question-input");
  const button = document.getElementById("ask-button");
  const question = input.value.trim();
  if (!question) return;
  button.disabled = true;
  button.querySelector("span").textContent = "…";
  document.getElementById("answer-state").hidden = false;
  document.getElementById("answer-state").textContent = "Checking SQL and indexed context…";
  document.getElementById("answer-result").hidden = true;
  try {
    const response = await fetch("/ask", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ q: question }),
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.detail?.[0]?.msg || "The request could not be completed.");
    showAnswer(result);
  } catch (error) {
    document.getElementById("answer-state").textContent = error.message;
    showToast(error.message);
  } finally {
    button.disabled = false;
    button.querySelector("span").textContent = "Ask";
  }
}

async function loadDashboard() {
  if (refreshInProgress) return;
  refreshInProgress = true;
  try {
    const [dataResponse, healthResponse] = await Promise.all([
      fetch("/dashboard-data", { cache: "no-store" }),
      fetch("/health", { cache: "no-store" }),
    ]);
    if (!dataResponse.ok) throw new Error("Dashboard data could not be loaded.");
    const nextData = await dataResponse.json();
    const health = healthResponse.ok ? await healthResponse.json() : { api: "error", data: "error" };
    setServiceStatus(health);

    const dates = nextData.daily.map((row) => row.pickup_date).filter(Boolean).sort();
    if (!dates.length) throw new Error("No daily Gold records are available.");
    const dateFrom = document.getElementById("date-from");
    const dateTo = document.getElementById("date-to");
    const initialLoad = dashboardData === null;
    dateFrom.min = dates[0];
    dateFrom.max = dates[dates.length - 1];
    dateTo.min = dates[0];
    dateTo.max = dates[dates.length - 1];

    const months = [...new Set(nextData.zones.map((row) => row.month).filter(Boolean))].sort();
    const monthFilter = document.getElementById("month-filter");
    const selectedMonth = monthFilter.value;
    fillSelect(monthFilter, months, "All months");
    monthFilter.value = !initialLoad && months.includes(selectedMonth)
      ? selectedMonth
      : (months[months.length - 1] || "all");
    const boroughs = [...new Set(nextData.zone_daily.map((row) => row.borough).filter(Boolean))].sort();
    const boroughFilter = document.getElementById("borough-filter");
    const selectedBorough = boroughFilter.value;
    fillSelect(boroughFilter, boroughs, "All boroughs");
    boroughFilter.value = !initialLoad && boroughs.includes(selectedBorough) ? selectedBorough : "all";

    if (initialLoad) {
      dateFrom.value = dates[0];
      dateTo.value = dates[dates.length - 1];
    } else {
      if (!dates.includes(dateFrom.value)) dateFrom.value = dates[0];
      if (!dates.includes(dateTo.value)) dateTo.value = dates[dates.length - 1];
    }

    dashboardData = nextData;
    document.getElementById("updated-at").textContent = `Updated ${new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}`;
    renderDashboard();
  } catch (error) {
    document.getElementById("data-status").textContent = "Data unavailable";
    document.getElementById("data-status-dot").classList.add("is-error");
    document.getElementById("updated-at").textContent = "Could not load data";
    ["daily-chart", "zone-chart", "hourly-chart", "borough-chart"].forEach((id) => {
      drawEmpty(document.getElementById(id), "Gold data unavailable");
    });
    showToast(error.message);
  } finally {
    refreshInProgress = false;
  }
}

document.querySelectorAll(".nav-link").forEach((link) => {
  link.addEventListener("click", () => {
    document.querySelectorAll(".nav-link").forEach((item) => item.classList.remove("is-active"));
    link.classList.add("is-active");
  });
});

["date-from", "date-to", "month-filter", "borough-filter"].forEach((id) => {
  document.getElementById(id).addEventListener("change", renderDashboard);
});

document.getElementById("reset-filters").addEventListener("click", () => {
  if (!dashboardData) return;
  const dates = dashboardData.daily.map((row) => row.pickup_date).filter(Boolean).sort();
  document.getElementById("date-from").value = dates[0];
  document.getElementById("date-to").value = dates[dates.length - 1];
  document.getElementById("month-filter").value = "all";
  document.getElementById("borough-filter").value = "all";
  renderDashboard();
});

document.getElementById("ask-form").addEventListener("submit", submitQuestion);
window.addEventListener("resize", renderDashboard);
loadDashboard();
window.setInterval(loadDashboard, 15000);