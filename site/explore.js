"use strict";

// tests/fixtures/e2e.zarr/nested/raw, C order, shape [2,5,6], chunks [2,3,4].
// The fixture stores t*100 + y*10 + x (zero-based indices), except missing 0.1.1.
const xs = [100, 110, 120, 130, 140, 150];
const ys = [10, 20, 30, 40, 50];
const presets = {
  center: [1, 1, 3, 3],
  corner: [0, 0, 3, 2],
  all: [0, 0, 5, 4],
};
const byId = id => document.getElementById(id);
const grid = byId("cells");
const hint = byId("hint").textContent;
const buttons = [];
let bounds = presets.center;
let anchor = null;
let timeIndex = 1;
const canShare = location.protocol === "https:" || location.protocol === "http:";

function fragment() {
  return `#parcel=${bounds.join(",")}&time=${timeIndex}`;
}

function restore() {
  const match = /^#parcel=([0-5]),([0-4]),([0-5]),([0-4])&time=([01])$/.exec(location.hash);
  if (match) {
    const [left, bottom, right, top, time] = match.slice(1).map(Number);
    if (left > right || bottom > top) return;
    bounds = [left, bottom, right, top];
    timeIndex = time;
  } else if (!location.hash) {
    bounds = presets.center;
    timeIndex = 1;
  } else {
    // Leave ordinary page anchors and unrecognized fragments alone.
    return;
  }
  anchor = null;
  document.querySelector(`input[name=time][value="${timeIndex}"]`).checked = true;
  render();
}

function update(replace = false) {
  const next = fragment();
  if (location.hash !== next) {
    // A pair of corner clicks should take one Back press to undo.
    if (replace) history.replaceState(null, "", next);
    else history.pushState(null, "", next);
  }
  render();
}

// PostGIS requires polygons with nonzero area, even around a single center.
function query([left, bottom, right, top]) {
  const dx = left === right ? 1 : 0;
  const dy = bottom === top ? 1 : 0;
  const coords = [xs[left] - dx, ys[bottom] - dy, xs[right] + dx, ys[top] + dy];
  return `SELECT count, min, max, avg
FROM zarr_zonal_stats(
  'demo_temperature',
  ST_AsEWKB(ST_MakeEnvelope(
    ${coords.join(", ")}, 3857
  )),
  '{"time":{"index":${timeIndex}}}'
);`;
}

function renderSQL() {
  const parts = query(bounds).split(/(SELECT|FROM|'[^']*')/);
  byId("sql").replaceChildren(...parts.map((part, i) => {
    if (i % 2 === 0) return part;
    const span = document.createElement("span");
    span.textContent = part;
    span.className = part.startsWith("'") ? "literal" : "keyword";
    return span;
  }));
}

function render() {
  const [left, bottom, right, top] = bounds;
  const chunks = new Set();
  const values = [];
  for (const { button, x, y, chunk, missing } of buttons) {
    const selected = x >= left && x <= right && y >= bottom && y <= top;
    const value = missing ? -7.5 : timeIndex * 100 + y * 10 + x;
    if (selected) {
      chunks.add(chunk);
      values.push(value);
    }
    button.textContent = value;
    button.setAttribute("aria-pressed", selected);
    button.setAttribute("aria-label",
      `x ${xs[x]}, y ${ys[y]}, ${missing ? "fill " : ""}value ${value}, chunk ${chunk}`);
    if (!missing) {
      const tone = value % 100;
      button.style.setProperty("--shade",
        `oklch(${92 - tone * .5}% .08 ${175 - tone * 1.9})`);
    }
  }
  Object.assign(byId("outline").style, {
    left: `${left / 6 * 100}%`, bottom: `${bottom / 5 * 100}%`,
    width: `${(right - left + 1) / 6 * 100}%`, height: `${(top - bottom + 1) / 5 * 100}%`,
  });
  byId("hint").textContent = anchor ? "Choose the opposite corner. To keep just one cell, select it again." : hint;
  for (const [name, preset] of Object.entries(presets)) {
    byId(name).setAttribute("aria-pressed", preset.every((v, i) => v === bounds[i]));
  }
  const mean = values.reduce((sum, v) => sum + v, 0) / values.length;
  byId("mean").textContent = Number(mean.toFixed(2));
  byId("count").textContent = values.length;
  byId("chunks").textContent = `${chunks.size} / 4`;
  const fills = values.filter(v => v === -7.5).length;
  byId("coverage").textContent = `Min ${Math.min(...values)} · Max ${Math.max(...values)} · ` +
    `${fills} fill ${fills === 1 ? "cell" : "cells"} · Time index ${timeIndex}`;
  byId("keys").textContent = [...chunks].sort().join(", ");
  byId("permalink").hidden = true;
  if (canShare) byId("permalink").textContent = location.origin + location.pathname + fragment();
  renderSQL();
}

function select({ x, y }) {
  const replace = anchor?.pushed && location.hash === fragment();
  if (anchor) {
    bounds = [Math.min(anchor.x, x), Math.min(anchor.y, y), Math.max(anchor.x, x), Math.max(anchor.y, y)];
    anchor = null;
  } else {
    bounds = [x, y, x, y];
    anchor = { x, y, pushed: location.hash !== fragment() };
  }
  update(replace);
}

// Render north up. Keep the array's native index direction for the SQL.
for (let y = ys.length - 1; y >= 0; y--) {
  for (let x = 0; x < xs.length; x++) {
    const button = document.createElement("button");
    const chunk = `0.${Math.floor(y / 3)}.${Math.floor(x / 4)}`;
    const missing = chunk === "0.1.1";
    if (missing) button.className = "fill";
    button.type = "button";
    button.tabIndex = buttons.length === 0 ? 0 : -1;
    button.addEventListener("focus", () => {
      for (const cell of buttons) cell.button.tabIndex = cell.button === button ? 0 : -1;
    });
    button.addEventListener("click", () => select({ x, y }));
    button.addEventListener("keydown", event => {
      const move = { ArrowUp: [0, 1], ArrowDown: [0, -1], ArrowLeft: [-1, 0], ArrowRight: [1, 0] }[event.key];
      if (!move) return;
      event.preventDefault();
      buttons.find(cell => cell.x === x + move[0] && cell.y === y + move[1])?.button.focus();
    });
    buttons.push({ button, x, y, chunk, missing });
    grid.append(button);
  }
}

for (const input of document.querySelectorAll("input[name=time]")) {
  input.addEventListener("change", () => {
    timeIndex = Number(input.value);
    anchor = null;
    update();
  });
}
for (const [name, preset] of Object.entries(presets)) {
  byId(name).addEventListener("click", () => {
    anchor = null;
    bounds = preset;
    update();
  });
}
for (const button of document.querySelectorAll("[data-copy]")) {
  if (button.dataset.copy === "permalink" && !canShare) continue;
  const label = button.textContent;
  let timeout;
  button.hidden = false;
  button.addEventListener("click", async () => {
    const source = byId(button.dataset.copy);
    try {
      await navigator.clipboard.writeText(source.textContent);
      button.textContent = "Copied";
      byId("feedback").textContent = "Copied to clipboard.";
    } catch {
      source.hidden = false;
      const range = document.createRange();
      range.selectNodeContents(source);
      window.getSelection().removeAllRanges();
      window.getSelection().addRange(range);
      button.textContent = "Copy manually";
      byId("feedback").textContent = "Clipboard unavailable. Copy the selected text manually.";
    }
    clearTimeout(timeout);
    timeout = setTimeout(() => { button.textContent = label; }, 2200);
  });
}

window.addEventListener("hashchange", restore);
render();
restore();
byId("explore").hidden = false;
