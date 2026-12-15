"use strict";

const el = id => document.getElementById(id);
const form = el("setup");
const number = value => value.toLocaleString("en-US");
const utc = millis => new Date(millis).toISOString().slice(11, 23);
const clock = seconds => [Math.floor(seconds / 60), seconds % 60]
    .map(n => String(n).padStart(2, "0")).join(":");
const meters = {
    api_requests: {label: "API requests", unit: "calls"},
    storage_byte_seconds: {label: "Storage", unit: "B·s"},
    egress_bytes: {label: "Data transfer", unit: "B"}
};
let inspected;
let snapshot;
let lastRun;
let sending = false;
let online = false;
let version = 0;

function estimate() {
    el("densityValue").value = form.elements.density.value + "%";
    const seconds = Math.ceil(form.elements.count.value / form.elements.rate.value);
    el("estimate").textContent = Number.isFinite(seconds) && seconds > 0
        ? "Estimated duration  ·  " + clock(seconds) : "Enter a positive count and rate";
}

function chart() {
    const canvas = el("chart");
    const width = canvas.clientWidth, height = canvas.clientHeight;
    const ratio = window.devicePixelRatio || 1;
    canvas.width = width * ratio;
    canvas.height = height * ratio;
    const ctx = canvas.getContext("2d");
    ctx.scale(ratio, ratio);
    const rates = snapshot?.rates ?? [];
    const peak = Math.max(1, ...rates, snapshot?.settings?.rate ?? 100);
    const scale = 10 ** Math.floor(Math.log10(peak));
    const top = Math.ceil(peak / scale * 2) * scale / 2;
    const left = 46, bottom = height - 24;
    const seconds = Math.floor((snapshot?.elapsedMs ?? 0) / 1000);
    const windowSize = Math.min(60, Math.max(10, seconds + 1));
    const x = i => left + (width - left - 3) * i / windowSize;
    const y = v => bottom - (bottom - 12) * v / top;
    ctx.font = "11px ui-monospace, monospace";
    ctx.fillStyle = "#657672";
    ctx.textAlign = "right";
    ctx.strokeStyle = "#dfe7e3";
    ctx.setLineDash([3, 3]);
    for (let i = 0; i <= 4; ++i) {
        const val = top * i / 4;
        ctx.fillText(number(val), left - 9, y(val) + 4);
        ctx.beginPath();
        ctx.moveTo(left, y(val));
        ctx.lineTo(width, y(val));
        ctx.stroke();
    }
    const start = Math.max(0, seconds + 1 - windowSize);
    for (let i = 0; i <= 4; i++) {
        ctx.textAlign = i === 4 ? "right" : i === 0 ? "left" : "center";
        ctx.fillText(clock(start + Math.round(i * windowSize / 4)), x(i * windowSize / 4), height - 4);
    }
    el("empty").hidden = !!snapshot?.acknowledged;
    if (!snapshot?.acknowledged) return;
    ctx.setLineDash([]);
    const gradient = ctx.createLinearGradient(0, 12, 0, bottom);
    gradient.addColorStop(0, "rgba(0,153,109,.27)");
    gradient.addColorStop(1, "rgba(0,153,109,.015)");
    ctx.beginPath();
    ctx.moveTo(x(0), bottom);
    rates.forEach((v, i) => {
        ctx.lineTo(x(i), y(v));
        ctx.lineTo(x(i + 1), y(v));
    });
    ctx.strokeStyle = "#008568";
    ctx.lineWidth = 2;
    ctx.stroke();
    ctx.lineTo(x(rates.length), bottom);
    ctx.fillStyle = gradient;
    ctx.fill();
}

function showPartitions(data) {
    el("partition-count").textContent = data.partitions.length + " partitions";
    el("partitions").replaceChildren(...data.partitions.map(partition => {
        const box = document.createElement("div");
        box.className = "partition";
        const label = document.createElement("span"), value = document.createElement("span");
        label.textContent = "P" + partition.id;
        value.textContent = number(partition.count);
        const bar = document.createElement("progress");
        bar.max = Math.max(1, data.acknowledged);
        bar.value = partition.count;
        bar.setAttribute("aria-label", "Partition " + partition.id + " share");
        box.append(label, value, bar);
        return box;
    }));
}

function showEvents(recent) {
    el("noEvents").hidden = recent.length > 0;
    el("events").replaceChildren(...recent.map(e => {
        const row = document.createElement("tr");
        const meter = meters[e.meter];
        const columns = [utc(e.sentAt), e.id.slice(0, 8), e.company, e.organization, e.user,
            meter.label, number(e.units) + " " + meter.unit, "P" + e.partition, e.offset];
        for (const text of columns) row.insertCell().textContent = text;
        row.cells[1].title = e.id;
        row.cells[5].title = e.meter;
        row.cells[0].title = "Event time " + new Date(e.occurredAt).toISOString();
        return row;
    }));
}

function controls() {
    const running = snapshot?.phase === "RUNNING", stopping = snapshot?.phase === "STOPPING";
    form.querySelector("fieldset").disabled = running || stopping || sending;
    el("reset").disabled = running || stopping || sending;
    el("inspect").disabled = !online || !snapshot?.acknowledged;
    el("action").disabled = !online || stopping || sending;
    el("action").classList.toggle("stop", running || stopping);
    el("label").textContent = stopping ? "Draining sends…" : running ? "Stop generation" : "Start generation";
    el("connection").classList.toggle("online", online);
    el("connection").querySelector("span").textContent = online ? "Kafka · " + snapshot.broker : "Server offline";
}

function message(text) {
    el("error").textContent = text || "";
    el("error").hidden = !text;
}

function render(data) {
    const previous = snapshot;
    snapshot = data;
    if (data.settings && (!lastRun || data.phase === "RUNNING" && previous?.phase !== "RUNNING")) {
        for (const [k, v] of Object.entries(data.settings)) form.elements[k].value = v;
        lastRun = data.settings;
        estimate();
    }
    el("topic").textContent = data.topic;
    el("phase").textContent = data.phase[0] + data.phase.slice(1).toLowerCase();
    el("phase").dataset.state = data.phase;
    el("elapsed").textContent = clock(Math.floor(data.elapsedMs / 1000));
    el("ack").textContent = number(data.acknowledged);
    el("pending").textContent = number(data.submitted - data.failed - data.acknowledged);
    el("failed").textContent = number(data.failed);
    el("progress").max = data.settings?.count ?? 1;
    el("progress").value = data.acknowledged;
    el("percent").textContent = Math.floor(el("progress").position * 100) + "%";
    const rate = data.phase === "RUNNING" ? data.rates.at(-2) ?? data.rates.at(-1) :
        Math.round(data.acknowledged / Math.max(1, data.elapsedMs / 1000));
    el("speed").textContent = number(rate);
    el("speed").parentElement.title = data.phase === "RUNNING" ? "Previous second" : "Run average";
    if (!previous || previous.acknowledged !== data.acknowledged || previous.phase !== data.phase) {
        showPartitions(data);
        showEvents(data.recent);
    }
    chart();
    message(data.error);
}

async function request(path = "", body) {
    const id = ++version;
    try {
        const response = await fetch("/api/generator" + path, body ? {
            method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)
        } : {cache: "no-store"});
        if (id !== version) return;
        if (!response.ok) {
            message(response.status === 409 ? "A run is already active." : "Request failed (" + response.status + "). Check your settings.");
            return;
        }
        const data = await response.json();
        if (id !== version) return;
        online = true;
        render(data);
    } catch {
        if (id !== version) return;
        online = false;
        message("Cannot reach the generator. Reconnecting…");
    } finally {
        controls();
    }
}

function displaySample() {
    const meter = meters[inspected.meterId];
    const fields = Object.entries(inspected);
    const visible = el("allFields").checked ? fields : fields.filter(([, v]) => v !== false && v !== 0);
    el("summary").textContent = meter.label + " · " + number(inspected.usageUnits) + " " + meter.unit
        + " · " + visible.length + " of " + fields.length + " fields";
    el("payload").textContent = JSON.stringify(Object.fromEntries(visible), null, 2);
    el("payload").scrollTop = 0;
}

el("allFields").addEventListener("change", displaySample);
el("inspect").addEventListener("click", async () => {
    try {
        const response = await fetch("/api/generator/latest", {cache: "no-store"});
        if (!response.ok) throw new Error("No event available");
        inspected = await response.json();
        el("allFields").checked = false;
        displaySample();
        el("detail").showModal();
    } catch {
        message("Could not load the last acknowledged event.");
    }
});

form.addEventListener("submit", async event => {
    event.preventDefault();
    if (sending || !online) return;
    const stop = snapshot.phase === "RUNNING";
    const settings = Object.fromEntries(new FormData(form));
    for (const key of Object.keys(settings)) {
        if (!["meter", "distribution"].includes(key)) settings[key] = Number(settings[key]);
    }
    sending = true;
    controls();
    await request(stop ? "/stop" : "/runs", stop ? {} : settings);
    sending = false;
    controls();
});
form.addEventListener("input", estimate);
form.addEventListener("reset", () => requestAnimationFrame(estimate));
new ResizeObserver(chart).observe(el("chart"));
estimate();
async function poll() {
    if (!sending) await request();
    setTimeout(poll, snapshot?.phase === "RUNNING" ? 500 : 1200);
}
poll();
