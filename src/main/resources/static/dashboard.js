const byId = id => document.getElementById(id);
const historyMs = 60_000;
const series = [];
const clock = new Intl.DateTimeFormat("fr-FR", {timeStyle: "medium"});
const canvas = byId("chart");

function draw() {
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * ratio);
  canvas.height = Math.round(height * ratio);
  const ctx = canvas.getContext("2d");
  ctx.scale(ratio, ratio);

  const left = 29, right = width - 9, top = 10, bottom = height - 27;
  const end = series.at(-1)?.time ?? Date.now();
  const start = end - historyMs;
  const peak = Math.max(8, ...series.map(sample => Math.max(sample.p1, sample.p2)));
  const maxY = Math.ceil(peak / 4) * 4;
  const x = time => left + (time - start) / historyMs * (right - left);
  const y = value => bottom - value / maxY * (bottom - top);

  ctx.font = "11px Consolas, monospace";
  ctx.fillStyle = "#b5c8ba";
  ctx.textAlign = "right";
  for (let i = 0; i <= 4; i++) {
    const value = i * maxY / 4;
    ctx.fillText(value, left - 8, y(value) + 4);
    ctx.beginPath();
    ctx.strokeStyle = "#38514a";
    ctx.moveTo(left, y(value));
    ctx.lineTo(right, y(value));
    ctx.stroke();
  }
  for (let i = 0; i <= 4; i++) {
    const seconds = 60 - i * 15;
    ctx.textAlign = i === 0 ? "left" : i === 4 ? "right" : "center";
    ctx.fillText(seconds ? "−" + seconds + " s" : "0 s", x(end - seconds * 1000), height - 7);
  }
  for (const [key, color] of [["p1", "#77dfbd"], ["p2", "#ffac7d"]]) {
    ctx.beginPath();
    ctx.strokeStyle = color;
    ctx.lineWidth = 2.4;
    ctx.lineJoin = "round";
    series.forEach((sample, i) => {
      if (i === 0 || sample.time - series[i - 1].time > 2500) {
        ctx.moveTo(x(sample.time), y(sample[key]));
      } else {
        ctx.lineTo(x(sample.time), y(sample[key]));
      }
    });
    ctx.stroke();
    if (series.length) {
      const latest = series.at(-1);
      ctx.beginPath();
      ctx.fillStyle = color;
      ctx.arc(x(latest.time), y(latest[key]), 3, 0, Math.PI * 2);
      ctx.fill();
    }
  }
}

const statusLabel = byId("status").querySelector("span");
function connection(message, live) {
  statusLabel.textContent = message;
  byId("status").classList.toggle("live", live);
}

function displaySample({data}) {
  const sample = JSON.parse(data);
  const time = Date.parse(sample.at);
  const start = Date.parse(sample.windowStart);
  const total = sample.p1 + sample.p2;
  series.push({...sample, time});
  while (series.length && series[0].time < time - historyMs) series.shift();
  byId("total").textContent = total;
  for (const [key, bar] of [["p1", "bar1"], ["p2", "bar2"]]) {
    byId(key).textContent = sample[key];
    byId(bar).style.width = (total ? 100 * sample[key] / total : 0) + "%";
  }
  byId("bounds").textContent = clock.format(start) + " – " + clock.format(start + 5000);
  byId("last").textContent = "Dernier relevé " + clock.format(time);
  connection("En direct", true);
  draw();
}

function subscribe() {
  const source = new EventSource("/analytics");
  source.onmessage = displaySample;
  source.onerror = () => {
    connection("Reconnexion…", false);
    if (source.readyState === EventSource.CLOSED) {
      window.setTimeout(subscribe, 2000);
    }
  };
}

subscribe();
new ResizeObserver(draw).observe(canvas);
