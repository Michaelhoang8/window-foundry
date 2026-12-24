const $ = (selector) => document.querySelector(selector);
const NS = "http://www.w3.org/2000/svg";
const YEAR = Date.UTC(2024, 0, 1) / 1000;
const END = Date.UTC(2025, 0, 1) / 1000;
const DAY = 86400;
let observations = [],
  source = null,
  studies = [],
  study = null,
  snapshot = null;
let selectionRevision = 0,
  detailRevision = 0,
  polling = false;
let view = "windows",
  page = 0,
  allDates = false,
  selectedTime = YEAR + 8 * DAY;
let week = YEAR + 7 * DAY;
let chartScale = null,
  overviewScale = null,
  noticeIsProgress = false;

function node(tag, text, attrs = {}) {
  const element = document.createElement(tag);
  if (text !== null && text !== undefined) element.textContent = text;
  for (const [key, value] of Object.entries(attrs))
    element.setAttribute(key, String(value));
  return element;
}
function svg(tag, attrs = {}, text = null) {
  const element = document.createElementNS(NS, tag);
  for (const [key, value] of Object.entries(attrs))
    element.setAttribute(key, String(value));
  if (text !== null) element.textContent = text;
  return element;
}
function time(value, full = true) {
  const iso = new Date(value * 1000).toISOString();
  return full
    ? iso.slice(0, 10) + " " + iso.slice(11, 16) + " UTC"
    : iso.slice(5, 10) + " " + iso.slice(11, 16);
}
function number(value) {
  return Number(value).toLocaleString("en-CA");
}
function temperature(value) {
  return value === null || value === undefined ? "—" : (value / 10).toFixed(1);
}
function notice(message, progress = false) {
  $("#notice").textContent = message;
  noticeIsProgress = progress;
}
async function api(path, body) {
  const response = await fetch(
    path,
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        },
  );
  const value = await response.json();
  if (!response.ok) throw new Error(value.error || `HTTP ${response.status}`);
  return value;
}
function modal(title) {
  detailRevision += 1;
  $("#detail-title").textContent = title;
  $("#detail-content").replaceChildren();
  $("#detail-dialog").showModal();
  return $("#detail-content");
}
function pairs(values) {
  const list = node("dl");
  for (const [key, value] of values)
    list.append(node("dt", key), node("dd", value));
  return list;
}
function rawDetails(value, label = "Raw record") {
  const details = node("details");
  details.append(
    node("summary", label),
    node("pre", JSON.stringify(value, null, 2)),
  );
  return details;
}

async function refreshList() {
  const revision = selectionRevision;
  const data = await api("/api/studies");
  if (revision !== selectionRevision) return;
  studies = data.studies;
  const select = $("#study-select");
  select.replaceChildren(
    ...studies.map((row) =>
      node("option", JSON.parse(row.config).name, { value: row.id }),
    ),
  );
  if (!studies.length) select.append(node("option", "No studies yet"));
  if (study) select.value = study;
  if (!study && studies.length && revision === selectionRevision)
    await selectStudy(studies[0].id);
}
async function selectStudy(id) {
  study = id;
  selectionRevision += 1;
  snapshot = null;
  page = 0;
  notice("");
  $("#study-select").value = id;
  await refreshStudy();
}
async function refreshStudy() {
  if (!study) {
    render();
    return;
  }
  const id = study,
    revision = selectionRevision;
  const value = await api(`/api/studies/${id}`);
  if (id !== study || revision !== selectionRevision) return;
  snapshot = value;
  if (noticeIsProgress) {
    if (value.worker)
      notice(`${value.worker.mode} worker · PID ${value.worker.pid}`, true);
    else notice(value.study.error || `Replay ${value.study.state}.`);
  }
  render();
}
async function worker(mode, limit = 0, rewind = false) {
  if (!study) return;
  const id = study;
  try {
    const result = await api(`/api/studies/${id}/worker`, {
      mode,
      limit,
      rewind,
    });
    if (id !== study) return;
    notice(`${mode} worker · PID ${result.pid}`, true);
    await refreshStudy();
  } catch (error) {
    if (id === study) notice(error.message);
  }
}

function render() {
  const current = snapshot?.study;
  const config = current?.config;
  $("#state").textContent = current?.state || "No replay selected";
  $("#configuration").textContent = config
    ? `${config.window_hours} h windows / ${config.lateness_hours} h grace / ${config.disorder_hours} h watermark delay`
    : "8,777 source observations available";
  const exported = $("#export");
  exported.hidden = !study;
  if (study) {
    exported.href = `/api/studies/${study}/export`;
    exported.download = `window-foundry-${study}.json`;
  }
  const busy = !!snapshot?.worker;
  const published =
    snapshot &&
    snapshot.publication.acknowledged === snapshot.publication.planned;
  $("#publish").disabled = !snapshot || busy || published;
  $("#publish").textContent = published
    ? "Published to Kafka"
    : "Publish to Kafka";
  $("#step").disabled = !published || busy || current?.state === "completed";
  $("#resume").disabled = !published || busy || current?.state === "completed";
  $("#rewind").disabled = !published || busy;
  $("#pause").disabled = !busy || snapshot.worker.study !== study;
  $("#kill").disabled = !busy || snapshot.worker.study !== study;
  $("#worker").textContent = busy
    ? `${snapshot.worker.mode} · PID ${snapshot.worker.pid}`
    : current?.error || "No worker running";
  const watermark = current?.watermark ?? YEAR;
  $("#watermark").replaceChildren(
    node("span", time(watermark).slice(0, 10), { class: "watermark-date" }),
    node("br"),
    node("span", time(watermark).slice(11)),
  );
  $("#watermark-note").textContent = snapshot?.partitions.every(
    (part) => part.closed,
  )
    ? "Both finite replay partitions ended. All windows are final."
    : "The least-advanced open partition holds the shared clock. No idle timeout.";
  const partitions = $("#partitions");
  partitions.replaceChildren();
  for (const part of snapshot?.partitions || [
    { partition: 0, next_offset: 0 },
    { partition: 1, next_offset: 0 },
  ]) {
    const item = node("div", null, { class: "partition" });
    const heading = node("div", null, { class: "partition-title" });
    heading.append(
      node("strong", `Partition ${part.partition}`),
      node(
        "span",
        part.closed ? "ENDED" : part.max_event ? "OPEN" : "WAITING",
        { class: "muted" },
      ),
    );
    item.append(
      heading,
      pairs([
        ["Next offset", number(part.next_offset)],
        [
          "Captured high",
          part.captured_high == null ? "—" : number(part.captured_high),
        ],
        [
          "Broker commit",
          part.broker_commit == null ? "—" : number(part.broker_commit),
        ],
        ["Max event UTC", part.max_event ? time(part.max_event, false) : "—"],
      ]),
    );
    partitions.append(item);
  }
  $("#publish-progress").textContent = snapshot
    ? `${number(snapshot.publication.acknowledged)} / ${number(snapshot.publication.planned)} input records acknowledged`
    : "No records published";
  $("#publication").max = snapshot?.publication.planned || 1;
  $("#publication").value = snapshot?.publication.acknowledged || 0;
  $("#output-progress").textContent = snapshot
    ? `Late topic: ${number(snapshot.late_output.acknowledged)} / ${number(snapshot.late_output.planned)} acknowledged`
    : "Late topic: no records";
  renderChart();
  renderLedger();
}

function setWeek(value) {
  week = Math.max(YEAR, Math.min(END - 7 * DAY, value));
  $("#week").value = new Date(week * 1000).toISOString().slice(0, 10);
  selectedTime = Math.max(week, Math.min(week + 7 * DAY - 3600, selectedTime));
  page = 0;
  renderChart();
  renderLedger();
}
function renderChart() {
  const chart = $("#chart");
  const width = Math.max(300, chart.clientWidth),
    height = chart.clientHeight || 300;
  chart.setAttribute("viewBox", `0 0 ${width} ${height}`);
  chart.replaceChildren();
  const left = 38,
    right = width - 12,
    top = 18,
    bottom = height - 28;
  const items = observations.filter(
    (row) => row.time >= week && row.time < week + 7 * DAY,
  );
  const map = new Map(
    (snapshot?.observations || []).map((row) => [row.source_id, row]),
  );
  const values = items
    .filter((row) => row.temperature !== null)
    .map((row) => row.temperature / 10);
  const low = Math.floor((Math.min(...values, -5) - 3) / 5) * 5;
  const high = Math.ceil((Math.max(...values, 5) + 3) / 5) * 5;
  const x = (t) => left + ((t - week) / (7 * DAY)) * (right - left);
  const y = (v) => bottom - ((v / 10 - low) / (high - low)) * (bottom - top);
  chartScale = { left, right, width };
  const tickStep = Math.max(5, Math.ceil((high - low) / 25) * 5);
  for (let value = low; value <= high; value += tickStep) {
    chart.append(
      svg("line", {
        x1: left,
        x2: right,
        y1: y(value * 10),
        y2: y(value * 10),
        class: "chart-grid",
      }),
    );
    chart.append(
      svg(
        "text",
        { x: left - 9, y: y(value * 10) + 4, "text-anchor": "end" },
        String(value),
      ),
    );
  }
  for (let day = 0; day < 7; day += width < 500 ? 2 : 1) {
    const t = week + day * DAY;
    const label = new Date(t * 1000).toLocaleDateString("en-CA", {
      day: "numeric",
      month: "short",
      timeZone: "UTC",
    });
    chart.append(svg("text", { x: x(t), y: height - 5 }, label));
  }
  const watermark = snapshot?.study.watermark;
  if (watermark && watermark > week) {
    const boundary = Math.min(watermark, week + 7 * DAY);
    chart.append(
      svg("rect", {
        x: left,
        y: top,
        width: x(boundary) - left,
        height: bottom - top,
        fill: "#86b9de08",
      }),
    );
  }
  let path = "",
    previous = null;
  for (const row of items) {
    if (row.temperature === null) {
      previous = null;
      continue;
    }
    path += `${previous !== null && row.time - previous === 3600 ? "L" : "M"}${x(row.time).toFixed(2)},${y(row.temperature).toFixed(2)} `;
    previous = row.time;
  }
  chart.append(svg("path", { d: path, class: "temperature-line" }));
  for (const row of items) {
    if (row.temperature === null) continue;
    const receipt = map.get(row.id);
    const color =
      receipt?.disposition === "expired"
        ? "#f48673"
        : receipt?.disposition === "late"
          ? "#f2bd76"
          : receipt
            ? "#8ce5ce"
            : "#617986";
    chart.append(
      svg("circle", {
        cx: x(row.time),
        cy: y(row.temperature),
        r:
          receipt?.disposition === "expired" || receipt?.disposition === "late"
            ? 3
            : 1.6,
        fill: receipt?.disposition === "expired" ? "#0b171e" : color,
        stroke: color,
        "stroke-width": 1.2,
      }),
    );
  }
  for (const missing of source?.quality.missing_hours || []) {
    const value = Date.parse(missing) / 1000;
    if (value >= week && value < week + 7 * DAY)
      chart.append(
        svg("rect", {
          x: x(value),
          y: top,
          width: Math.max(2, (right - left) / 168),
          height: bottom - top,
          fill: "#f2bd761c",
        }),
      );
  }
  if (watermark >= week && watermark < week + 7 * DAY) {
    chart.append(
      svg("line", {
        x1: x(watermark),
        x2: x(watermark),
        y1: top,
        y2: bottom,
        class: "watermark-line",
      }),
    );
    chart.append(
      svg(
        "text",
        {
          x: Math.min(right - 90, x(watermark) + 5),
          y: top + 2,
          fill: "#86b9de",
        },
        "WATERMARK",
      ),
    );
  }
  const selected = items.find((row) => row.time === selectedTime);
  chart.append(
    svg("line", {
      x1: x(selectedTime),
      x2: x(selectedTime),
      y1: top,
      y2: bottom,
      class: "selected-line",
    }),
  );
  if (selected?.temperature != null)
    chart.append(
      svg("circle", {
        cx: x(selectedTime),
        cy: y(selected.temperature),
        r: 4,
        fill: "#e8eeed",
      }),
    );
  chart.append(
    svg("rect", {
      x: left,
      y: top,
      width: right - left,
      height: bottom - top,
      class: "chart-hit",
    }),
  );
  const reading = $("#reading");
  reading.replaceChildren();
  const decision = selected && map.get(selected.id)?.disposition;
  reading.append(
    node(
      "strong",
      selected
        ? `${temperature(selected.temperature)} °C`
        : "No publisher record",
    ),
    document.createTextNode(` · ${time(selectedTime)}`),
  );
  reading.append(
    node(
      "small",
      selected
        ? `${decision || "Not processed"} · ${selected.id}${selected.flag ? " · flag " + selected.flag : ""}`
        : "Missing hourly slot; no value has been imputed.",
    ),
  );
  $("#chart-title").textContent = new Date(week * 1000).toLocaleDateString(
    "en-CA",
    { month: "long", year: "numeric", timeZone: "UTC" },
  );
  renderOverview();
}
function renderOverview() {
  const plot = $("#overview"),
    width = Math.max(300, plot.clientWidth),
    height = plot.clientHeight || 90;
  plot.setAttribute("viewBox", `0 0 ${width} ${height}`);
  plot.replaceChildren();
  const x = (t) => 1 + ((t - YEAR) / (END - YEAR)) * (width - 2);
  const y = (value) => 6 + ((400 - value) / 850) * (height - 28);
  const daily = [];
  for (let start = 0; start < observations.length; start += 6)
    daily.push(observations[start]);
  plot.append(
    svg("path", {
      d: daily
        .filter((r) => r.temperature !== null)
        .map(
          (row, i) =>
            `${i ? "L" : "M"}${x(row.time).toFixed(1)},${y(row.temperature).toFixed(1)}`,
        )
        .join(" "),
      class: "overview-path",
    }),
  );
  plot.append(
    svg("rect", {
      x: x(week),
      y: 2,
      width: x(week + 7 * DAY) - x(week),
      height: height - 23,
      class: "overview-selection",
    }),
  );
  for (let month = 0; month < 12; month += width < 500 ? 3 : 1)
    plot.append(
      svg(
        "text",
        { x: x(Date.UTC(2024, month, 1) / 1000) + 2, y: height - 4 },
        [
          "Jan",
          "Feb",
          "Mar",
          "Apr",
          "May",
          "Jun",
          "Jul",
          "Aug",
          "Sep",
          "Oct",
          "Nov",
          "Dec",
        ][month],
      ),
    );
  overviewScale = { width };
}

function table(headers, rows, renderRow) {
  const wrap = node("div", null, { class: "table-scroll" }),
    table = node("table"),
    head = node("thead"),
    tr = node("tr"),
    body = node("tbody");
  headers.forEach((text) => tr.append(node("th", text, { scope: "col" })));
  head.append(tr);
  rows.forEach((row) => body.append(renderRow(row)));
  table.append(head, body);
  wrap.append(table);
  return wrap;
}
function cells(values, click) {
  const row = node("tr");
  for (const value of values) {
    const td = node("td");
    td.append(value instanceof Node ? value : document.createTextNode(value));
    row.append(td);
  }
  if (click) {
    row.dataset.click = "true";
    row.tabIndex = 0;
    row.setAttribute("role", "button");
    row.addEventListener("click", click);
    row.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        click();
      }
    });
  }
  return row;
}
function status(value) {
  return node("span", value, { class: `status ${value}` });
}
function renderLedger() {
  const target = $("#ledger-content");
  target.replaceChildren();
  document.querySelectorAll("[data-view]").forEach((button) => {
    button.classList.toggle("selected", button.dataset.view === view);
    button.setAttribute(
      "aria-current",
      button.dataset.view === view ? "page" : "false",
    );
  });
  $("#all-dates").hidden = view !== "windows" && view !== "late";
  $("#all-dates").textContent = allDates ? "Selected week" : "All dates";
  const titles = {
    windows: "Window ledger",
    late: "Late & expired observations",
    receipts: "Broker receipts",
    quarantine: "Quarantine",
    history: "Process history",
  };
  $("#ledger-title").textContent = titles[view];
  if (!snapshot) {
    target.append(
      node(
        "p",
        "Create a replay, publish its records, then read a checkpointed batch.",
        { class: "empty" },
      ),
    );
    $("#ledger-count").textContent = "No study selected";
    $("#page-label").textContent = "";
    return;
  }
  let rows =
    view === "windows"
      ? snapshot.windows
      : view === "late"
        ? snapshot.observations.filter((row) =>
            ["late", "expired"].includes(row.disposition),
          )
        : view === "history"
          ? snapshot.actions
          : view === "quarantine"
            ? snapshot.quarantine
            : snapshot.receipts;
  if (!allDates && (view === "windows" || view === "late"))
    rows = rows.filter(
      (row) =>
        (row.start ?? row.event_time) >= week &&
        (row.start ?? row.event_time) < week + 7 * DAY,
    );
  const total = rows.length,
    pages = Math.max(1, Math.ceil(total / 30));
  page = Math.min(page, pages - 1);
  rows = rows.slice(page * 30, page * 30 + 30);
  $("#page-label").textContent = `${page + 1} / ${pages}`;
  $("#page-back").disabled = page === 0;
  $("#page-next").disabled = page + 1 === pages;
  $("#ledger-count").textContent =
    `${number(total)} ${view === "receipts" ? "most recent records" : "records"}${!allDates && ["windows", "late"].includes(view) ? " · selected week" : ""}`;
  if (view === "receipts") {
    const button = node(
      "button",
      `Quarantine (${snapshot.quarantine.length})`,
      { class: "quiet" },
    );
    button.addEventListener("click", () => {
      view = "quarantine";
      page = 0;
      renderLedger();
    });
    target.append(button);
  }
  if (!rows.length) {
    target.append(
      node("p", "No records in this selection.", { class: "empty" }),
    );
    return;
  }
  if (view === "windows")
    target.append(
      table(
        [
          "UTC window",
          "Mean °C",
          "Min / max",
          "Valid / count",
          "Late",
          "State",
        ],
        rows,
        (row) =>
          cells(
            [
              time(row.start, false),
              row.valid ? (row.total / row.valid / 10).toFixed(1) : "—",
              `${temperature(row.minimum)} / ${temperature(row.maximum)}`,
              `${row.valid} / ${row.count}`,
              String(row.late),
              status(row.state),
            ],
            () => showWindow(row),
          ),
      ),
    );
  else if (view === "late")
    target.append(
      table(
        ["Event UTC", "°C", "Arrival watermark UTC", "Disposition"],
        rows,
        (row) =>
          cells(
            [
              time(row.event_time, false),
              temperature(row.temperature),
              time(row.watermark, false),
              status(row.disposition),
            ],
            () => showObservation(row.source_id, row),
          ),
      ),
    );
  else if (view === "history") {
    const list = node("ol", null, { class: "history-list" });
    for (const row of rows) {
      const item = node("li");
      item.append(
        node("time", row.at.replace("T", " ").slice(0, 19) + " UTC"),
        node("strong", row.action),
        node("code", JSON.stringify(JSON.parse(row.detail))),
      );
      list.append(item);
    }
    target.append(list);
  } else
    target.append(
      table(
        [
          "Partition / offset",
          "Source event UTC",
          "Disposition",
          "Watermark UTC",
        ],
        rows,
        (row) =>
          cells(
            [
              `${row.partition} / ${number(row.offset)}`,
              row.event_time ? time(row.event_time, false) : "—",
              status(row.disposition),
              time(row.watermark, false),
            ],
            () => {
              const content = modal(
                `Partition ${row.partition} · offset ${row.offset}`,
              );
              content.append(
                pairs([
                  ["Disposition", row.disposition],
                  ["Reason", row.reason || "—"],
                  ["Source ID", row.source_id || "—"],
                  ["Delivery key", row.delivery ?? "—"],
                  ["Before watermark", time(row.watermark)],
                  ["After watermark", time(row.after_watermark)],
                ]),
                rawDetails(row, "Durable receipt"),
              );
            },
          ),
      ),
    );
}
function showWindow(row) {
  const content = modal(
    `${time(row.start, false)} – ${time(row.end, false)} UTC`,
  );
  content.append(
    pairs([
      ["State", row.state],
      ["Accepted observations", row.count],
      ["Valid temperatures", row.valid],
      ["Exact sum / tenths °C", row.total],
      [
        "Mean °C",
        row.valid
          ? (row.total / row.valid / 10).toFixed(3)
          : "No valid temperatures",
      ],
      [
        "Minimum / maximum °C",
        `${temperature(row.minimum)} / ${temperature(row.maximum)}`,
      ],
      ["Accepted late", row.late],
      ["Finalization boundary", time(row.final_at)],
    ]),
  );
  const button = node("button", "Inspect this interval");
  button.addEventListener("click", () => {
    $("#detail-dialog").close();
    selectedTime = row.start;
    setWeek(Math.floor(row.start / DAY) * DAY - 2 * DAY);
    window.scrollTo({ top: 100, behavior: "instant" });
  });
  content.append(button, rawDetails(row, "Exact window record"));
}
async function showObservation(id, receipt = null) {
  const content = modal(id),
    revision = detailRevision;
  const value = observations.find((row) => row.id === id);
  content.append(
    pairs([
      ["Event UTC", time(value.time)],
      ["Publisher LOCAL_DATE", value.local],
      ["Temperature °C", temperature(value.temperature)],
      ["Source temperature flag", value.flag ?? "null"],
      ["Disposition", receipt?.disposition || "Not processed"],
    ]),
  );
  try {
    const original = await api(`/api/source/${id}`);
    if (revision === detailRevision && $("#detail-dialog").open)
      content.append(
        rawDetails(original, "Original ECCC feature / all flags and nulls"),
      );
  } catch (error) {
    if (revision === detailRevision) content.append(node("p", error.message));
  }
}
function showSource() {
  const content = modal("ECCC source & hourly gaps");
  const quality = source.quality;
  content.append(
    pairs([
      ["Station", "CALGARY INT’L CS / 3031094"],
      ["Selection", "UTC_YEAR = 2024"],
      ["Retained source records", number(quality.records)],
      ["Expected hourly slots", number(quality.expected_hourly_slots)],
      [
        "Missing / duplicate hours",
        `${quality.missing_hours.length} / ${quality.duplicate_hours}`,
      ],
      ["Null temperatures in this snapshot", quality.null_temperature],
      ["Snapshot SHA-256", quality.source_sha256],
    ]),
  );
  content.append(
    node(
      "p",
      "UTC_DATE is interpreted as UTC from the publisher’s explicit field name. It omits Z. The API’s generic datetime filter follows LOCAL_DATE. Station metadata is retained unchanged, including its CST label.",
      { class: "source-warning" },
    ),
    node("p", quality.snapshot_limit, { class: "secondary" }),
    node("h3", "Missing source hours · no zero filling"),
  );
  const list = node("ul", null, { class: "gap-list" });
  for (const gap of quality.missing_hours)
    list.append(node("li", time(Date.parse(gap) / 1000)));
  content.append(list);
  const license = node(
    "a",
    "Environment and Climate Change Canada Data Services End-use Licence",
    { href: source.manifest.license, target: "_blank", rel: "noreferrer" },
  );
  content.append(
    node("p", source.manifest.attribution),
    license,
    rawDetails(source, "Acquisition manifest and station metadata"),
  );
}

$("#study-select").addEventListener("change", (event) =>
  selectStudy(event.target.value).catch((error) => notice(error.message)),
);
$("#new-study").addEventListener("click", () => {
  $("#create-error").textContent = "";
  $("#new-dialog").showModal();
});
$("#new-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const form = event.currentTarget,
    button = form.querySelector('[type="submit"]');
  button.disabled = true;
  const data = new FormData(form),
    settings = Object.fromEntries(data);
  for (const key of ["window_hours", "lateness_hours", "disorder_hours"])
    settings[key] = Number(settings[key]);
  try {
    const created = await api("/api/studies", {
      request_key: crypto.randomUUID(),
      settings,
    });
    $("#new-dialog").close();
    await selectStudy(created.id);
    await refreshList();
  } catch (error) {
    $("#create-error").textContent = error.message;
  } finally {
    button.disabled = false;
  }
});
document
  .querySelectorAll("[data-close]")
  .forEach((button) =>
    button.addEventListener("click", () => button.closest("dialog").close()),
  );
$("#detail-dialog").addEventListener("close", () => {
  detailRevision += 1;
});
$("#source-button").addEventListener("click", showSource);
$("#publish").addEventListener("click", () => worker("produce"));
$("#step").addEventListener("click", () => worker("consume", 240));
$("#resume").addEventListener("click", () => worker("consume"));
$("#rewind").addEventListener("click", () => worker("consume", 0, true));
for (const action of ["pause", "crash"])
  $(action === "pause" ? "#pause" : "#kill").addEventListener(
    "click",
    async () => {
      try {
        await api(`/api/studies/${study}/${action}`, {});
        notice(
          action === "crash"
            ? "Owned worker killed. Committed offsets remain resumable."
            : "Worker paused at its durable checkpoint.",
        );
        await refreshStudy();
      } catch (error) {
        notice(error.message);
      }
    },
  );
$("#week").addEventListener("change", (event) => {
  const value = Date.parse(event.target.value + "T00:00:00Z") / 1000;
  if (Number.isFinite(value)) setWeek(value);
});
$("#previous").addEventListener("click", () => setWeek(week - 7 * DAY));
$("#next").addEventListener("click", () => setWeek(week + 7 * DAY));
$("#chart").addEventListener("click", (event) => {
  if (!chartScale) return;
  const bounds = event.currentTarget.getBoundingClientRect(),
    fraction =
      (event.clientX - bounds.left - chartScale.left) /
      (chartScale.right - chartScale.left);
  selectedTime =
    week + Math.max(0, Math.min(167, Math.round(fraction * 168))) * 3600;
  renderChart();
});
$("#chart").addEventListener("keydown", (event) => {
  if (["ArrowLeft", "ArrowRight"].includes(event.key)) {
    event.preventDefault();
    selectedTime = Math.max(
      week,
      Math.min(
        week + 167 * 3600,
        selectedTime + (event.key === "ArrowLeft" ? -3600 : 3600),
      ),
    );
    renderChart();
  }
});
$("#reading").addEventListener("dblclick", () => {
  const row = observations.find((row) => row.time === selectedTime);
  if (row)
    showObservation(
      row.id,
      snapshot?.observations.find((value) => value.source_id === row.id),
    );
});
$("#overview").addEventListener("click", (event) => {
  if (!overviewScale) return;
  const bounds = event.currentTarget.getBoundingClientRect();
  setWeek(
    Math.floor(
      (YEAR +
        ((event.clientX - bounds.left) / overviewScale.width) * (END - YEAR)) /
        DAY,
    ) * DAY,
  );
});
$("#overview").addEventListener("keydown", (event) => {
  if (["ArrowLeft", "ArrowRight"].includes(event.key)) {
    event.preventDefault();
    setWeek(week + (event.key === "ArrowLeft" ? -7 * DAY : 7 * DAY));
  }
});
document.querySelectorAll("[data-view]").forEach((button) =>
  button.addEventListener("click", () => {
    view = button.dataset.view;
    page = 0;
    notice("");
    renderLedger();
  }),
);
$("#all-dates").addEventListener("click", () => {
  allDates = !allDates;
  page = 0;
  renderLedger();
});
$("#page-back").addEventListener("click", () => {
  page = Math.max(0, page - 1);
  renderLedger();
});
$("#page-next").addEventListener("click", () => {
  page += 1;
  renderLedger();
});
new ResizeObserver(() => {
  if (observations.length) renderChart();
}).observe($(".chart-wrap"));
async function boot() {
  try {
    const [dataset, provenance] = await Promise.all([
      api("/api/observations"),
      api("/api/source"),
    ]);
    observations = dataset.records;
    source = provenance;
    $("#source-button").disabled = false;
    $("#source-summary").textContent =
      `${number(observations.length)} hourly observations / ${source.quality.missing_hours.length} missing slots / UTC_YEAR 2024`;
    await refreshList();
    render();
  } catch (error) {
    notice(error.message);
  }
  setInterval(async () => {
    if (polling || document.hidden || !study) return;
    polling = true;
    try {
      await refreshStudy();
    } catch (error) {
      notice(error.message);
    } finally {
      polling = false;
    }
  }, 1400);
}
boot();
