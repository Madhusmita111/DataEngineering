const brl = (val) =>
  new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "BRL",
    maximumFractionDigits: 2,
  }).format(val);

const num = (val) => new Intl.NumberFormat("en-US").format(val);

let rawData = null;
let simulatedOrders = [];
const charts = {};

const STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "PE"];
const PAYMENTS = ["credit_card", "boleto", "voucher", "debit_card"];
const STATUSES = ["created", "approved", "processing", "shipped", "delivered"];

function computeFilteredSources() {
  const filter = document.getElementById("sourceFilter").value;
  const baseSystems = rawData.source_systems.map((s) => ({ ...s }));
  const streamEntry = baseSystems.find((s) => s.source_system === "kinesis_stream");

  if (streamEntry && simulatedOrders.length > 0) {
    const addedTotal = simulatedOrders.reduce((acc, o) => acc + o.payment_total_brl, 0);
    streamEntry.total_orders += simulatedOrders.length;
    streamEntry.total_payment_brl = +(streamEntry.total_payment_brl + addedTotal).toFixed(2);
    streamEntry.avg_order_value_brl = +(
      streamEntry.total_payment_brl / streamEntry.total_orders
    ).toFixed(2);
  }

  return filter === "all"
    ? baseSystems
    : baseSystems.filter((s) => s.source_system === filter);
}

function renderKpis() {
  const systems = computeFilteredSources();
  const totalOrders = systems.reduce((acc, s) => acc + s.total_orders, 0);
  const totalRevenue = systems.reduce((acc, s) => acc + s.total_payment_brl, 0);
  const aov = totalOrders > 0 ? totalRevenue / totalOrders : 0;

  const batch = systems.find((s) => s.source_system === "olist_batch");
  const stream = systems.find((s) => s.source_system === "kinesis_stream");

  document.getElementById("kpiOrders").textContent = num(totalOrders);
  document.getElementById("kpiOrdersSub").textContent = `Batch: ${num(
    batch ? batch.total_orders : 0
  )} · Stream: ${num(stream ? stream.total_orders : 0)}`;

  document.getElementById("kpiRevenue").textContent = brl(totalRevenue);
  document.getElementById("kpiAov").textContent = `Avg Order Value: ${brl(aov)}`;

  document.getElementById("kpiLatePct").textContent = `${rawData.delivery_sla.late_delivery_pct}%`;
  document.getElementById("kpiAvgDays").textContent = `${rawData.delivery_sla.avg_delivery_days} avg days (${num(
    rawData.delivery_sla.late_orders
  )} late)`;

  const dq = rawData.dq_report;
  document.getElementById("kpiQuarantine").textContent = `${dq.overall_quarantine_pct}%`;
  document.getElementById("kpiQuarantineSub").textContent = `${num(
    dq.total_quarantined_rows
  )} rejected / ${num(dq.total_valid_rows)} valid Silver rows`;
}

function renderCharts() {
  const filter = document.getElementById("sourceFilter").value;
  const chartTextColor = "#cbd5e1";
  const gridColor = "rgba(148, 163, 184, 0.14)";

  // 1. Monthly Trend
  const filteredTrend = rawData.monthly_trend.filter(
    (row) => filter === "all" || row.source_system === filter
  );
  const periodMap = new Map();
  for (const row of filteredTrend) {
    const existing = periodMap.get(row.period) || { orders: 0, payment: 0 };
    existing.orders += row.total_orders;
    existing.payment += row.total_payment_brl;
    periodMap.set(row.period, existing);
  }
  if (filter !== "olist_batch" && simulatedOrders.length > 0) {
    const key = "2026-12";
    const existing = periodMap.get(key) || { orders: 0, payment: 0 };
    existing.orders += simulatedOrders.length;
    existing.payment += simulatedOrders.reduce((acc, o) => acc + o.payment_total_brl, 0);
    periodMap.set(key, existing);
  }
  const periods = Array.from(periodMap.keys()).sort();

  if (charts.monthly) charts.monthly.destroy();
  charts.monthly = new Chart(document.getElementById("monthlyChart"), {
    type: "bar",
    data: {
      labels: periods,
      datasets: [
        {
          label: "Payment Volume (BRL)",
          data: periods.map((p) => +periodMap.get(p).payment.toFixed(2)),
          backgroundColor: "rgba(56, 189, 248, 0.55)",
          borderColor: "#38bdf8",
          borderWidth: 1,
          yAxisID: "y",
        },
        {
          label: "Orders",
          type: "line",
          data: periods.map((p) => periodMap.get(p).orders),
          borderColor: "#34d399",
          backgroundColor: "#34d399",
          tension: 0.25,
          yAxisID: "y1",
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: {
        x: { ticks: { color: chartTextColor }, grid: { color: gridColor } },
        y: {
          position: "left",
          ticks: { color: chartTextColor },
          grid: { color: gridColor },
        },
        y1: {
          position: "right",
          ticks: { color: "#34d399" },
          grid: { drawOnChartArea: false },
        },
      },
      plugins: { legend: { labels: { color: chartTextColor } } },
    },
  });

  // 2. Top Categories
  const cats = rawData.top_categories.slice(0, 10);
  if (charts.category) charts.category.destroy();
  charts.category = new Chart(document.getElementById("categoryChart"), {
    type: "bar",
    data: {
      labels: cats.map((c) => c.product_category_en),
      datasets: [
        {
          label: "Total GMV (BRL)",
          data: cats.map((c) => c.total_gmv_brl),
          backgroundColor: "rgba(129, 140, 248, 0.7)",
        },
      ],
    },
    options: {
      indexAxis: "y",
      responsive: true,
      maintainAspectRatio: false,
      scales: {
        x: { ticks: { color: chartTextColor }, grid: { color: gridColor } },
        y: { ticks: { color: chartTextColor }, grid: { color: gridColor } },
      },
      plugins: { legend: { display: false } },
    },
  });

  // 3. Top States
  const topStates = rawData.states.slice(0, 10);
  if (charts.state) charts.state.destroy();
  charts.state = new Chart(document.getElementById("stateChart"), {
    type: "bar",
    data: {
      labels: topStates.map((s) => s.state),
      datasets: [
        {
          label: "Orders",
          data: topStates.map((s) => s.total_orders),
          backgroundColor: "rgba(52, 211, 153, 0.65)",
          yAxisID: "y",
        },
        {
          label: "Late Delivery %",
          type: "line",
          data: topStates.map((s) => s.late_delivery_pct),
          borderColor: "#fbbf24",
          backgroundColor: "#fbbf24",
          yAxisID: "y1",
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      scales: {
        x: { ticks: { color: chartTextColor }, grid: { color: gridColor } },
        y: { ticks: { color: chartTextColor }, grid: { color: gridColor } },
        y1: {
          position: "right",
          ticks: { color: "#fbbf24" },
          grid: { drawOnChartArea: false },
        },
      },
      plugins: { legend: { labels: { color: chartTextColor } } },
    },
  });

  // 4. Customer Segments
  const segs = rawData.customer_segments;
  if (charts.segment) charts.segment.destroy();
  charts.segment = new Chart(document.getElementById("segmentChart"), {
    type: "doughnut",
    data: {
      labels: segs.map((s) => `${s.customer_segment.toUpperCase()} (${num(s.unique_customers)})`),
      datasets: [
        {
          data: segs.map((s) => s.segment_revenue_brl),
          backgroundColor: ["#38bdf8", "#818cf8", "#34d399"],
          borderColor: "#111827",
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: { legend: { position: "bottom", labels: { color: chartTextColor } } },
    },
  });

  // 5. Payment Methods
  const pays = rawData.payment_methods.filter((p) => p.order_count > 10);
  if (charts.payment) charts.payment.destroy();
  charts.payment = new Chart(document.getElementById("paymentChart"), {
    type: "pie",
    data: {
      labels: pays.map((p) => `${p.primary_payment_type} (${num(p.order_count)})`),
      datasets: [
        {
          data: pays.map((p) => p.total_payment_brl),
          backgroundColor: ["#38bdf8", "#fbbf24", "#34d399", "#f87171"],
          borderColor: "#111827",
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: { legend: { position: "bottom", labels: { color: chartTextColor } } },
    },
  });
}

function renderTables() {
  const auditBody = document.getElementById("auditBody");
  auditBody.innerHTML = rawData.pipeline_logs
    .slice(0, 7)
    .map(
      (log) => `
      <tr>
        <td><code>${log.stage}</code></td>
        <td class="status-ok">${log.status}</td>
        <td>${num(log.records_processed)}</td>
        <td class="${log.records_quarantined > 0 ? "status-warn" : ""}">${num(log.records_quarantined)}</td>
        <td>${log.duration_sec}s</td>
      </tr>
    `
    )
    .join("");

  const qBody = document.getElementById("quarantineBody");
  qBody.innerHTML = rawData.quarantine_sample
    .map(
      (row) => `
      <tr>
        <td><code>${row.order_id.slice(0, 14)}...</code></td>
        <td>${row.order_status}</td>
        <td class="status-warn">${row.quarantine_reason}</td>
      </tr>
    `
    )
    .join("");
}

function emitSimulatedOrder() {
  const randomId = Math.random().toString(16).slice(2, 18).padEnd(16, "0");
  const total = +(Math.random() * 850 + 45).toFixed(2);
  const order = {
    order_id: `stream_${randomId}`,
    source_system: "kinesis_stream",
    state: STATES[Math.floor(Math.random() * STATES.length)],
    status: STATUSES[Math.floor(Math.random() * STATUSES.length)],
    payment_type: PAYMENTS[Math.floor(Math.random() * PAYMENTS.length)],
    payment_total_brl: total,
    timestamp: new Date().toISOString(),
  };
  simulatedOrders.unshift(order);
  simulatedOrders = simulatedOrders.slice(0, 20);

  const card = document.getElementById("streamFeedCard");
  card.hidden = false;
  document.getElementById("streamFeedBody").innerHTML = simulatedOrders
    .slice(0, 5)
    .map(
      (o) => `
      <tr>
        <td><code>${o.order_id}</code></td>
        <td><span class="status-ok">${o.source_system}</span></td>
        <td>${o.state}</td>
        <td>${o.status}</td>
        <td>${o.payment_type}</td>
        <td>${brl(o.payment_total_brl)}</td>
        <td>${o.timestamp.slice(11, 19)} UTC</td>
      </tr>
    `
    )
    .join("");

  renderKpis();
  renderCharts();
}

async function init() {
  const resp = await fetch("data/dashboard_data.json");
  rawData = await resp.json();
  renderKpis();
  renderCharts();
  renderTables();

  document.getElementById("sourceFilter").addEventListener("change", () => {
    renderKpis();
    renderCharts();
  });
  document.getElementById("emitOrderBtn").addEventListener("click", emitSimulatedOrder);
}

init();
