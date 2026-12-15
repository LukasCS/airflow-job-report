// Replays recording/run.json (written by tools/record_run.py during a real run) with recording/about.json (the
// project's name, how to run it and the measured numbers copied from its README). Nothing here runs the project.
(async function () {
  const $ = (id) => document.getElementById(id);
  const el = (tag, props, ...kids) => { const n = Object.assign(document.createElement(tag), props || {}); n.append(...kids); return n; };
  const [about, run] = await Promise.all([fetch("recording/about.json").then(r => r.json()), fetch("recording/run.json").then(r => r.json())]);
  const lines = run.lines, shots = run.shots;
  const end = Math.max(run.duration_s, lines.length ? lines[lines.length - 1].t : 0);
  const stepRe = about.step_pattern ? new RegExp(about.step_pattern) : null;
  const steps = lines.map((l, i) => ({ t: l.t, i, shot: false })).filter(s => !stepRe || stepRe.test(lines[s.i].text));
  for (const s of shots) steps.push({ t: s.t, i: -1, shot: true });
  steps.sort((a, b) => a.t - b.t || a.i - b.i);

  document.title = `${about.name}: a recorded run`;
  $("name").textContent = about.name;
  $("banner").textContent = `This is a recording of a real run on ${run.date}, on ${about.where || run.machine}. ` +
    `Nothing on this page runs the project: the ${lines.length.toLocaleString("en-US")} lines and ${shots.length} pictures below are what that run printed and showed, ` +
    `played back with their real timing (${run.duration_s} s in all, exit code ${run.exit_code}). ${about.why_recorded || ""}`;
  $("summary").textContent = about.summary;
  $("how").textContent = about.how_to_run.join("\n");
  $("repo").href = about.repo;
  $("count").textContent = `(${run.command})`;
  if (about.numbers && about.numbers.length) {
    const t = el("table");
    t.append(el("tr", {}, ...about.numbers[0].map(h => el("th", { textContent: h }))));
    for (const row of about.numbers.slice(1)) t.append(el("tr", {}, ...row.map(c => el("td", { textContent: c }))));
    $("numbers").append(t);
    if (about.numbers_note) $("numbers").append(el("p", { className: "lead", textContent: about.numbers_note }));
  } else { $("numbers").textContent = "None."; }
  if (about.notes && about.notes.length) $("notes").append(...about.notes.map(n => el("p", { textContent: n })));
  else $("notes-box").hidden = true;

  // The log is built once; lines after the current time are hidden.
  const rows = lines.map((l) => {
    const cls = /^\s*(ok|PASS|passed|✓)\b/i.test(l.text) ? "ok" : /\b(FAIL|FAILED|Error)\b/.test(l.text) ? "bad" : "";
    return el("div", { className: cls, hidden: true }, el("span", { className: "t", textContent: l.t.toFixed(1).padStart(6) }), l.text);
  });
  $("log").append(...rows);
  const thumbs = shots.map((s, k) => {
    const b = el("button", { title: `${s.source} at ${s.t} s` }, el("img", { src: "recording/" + s.file, alt: `picture ${k + 1}: ${s.source}` }));
    b.onclick = () => { pause(); seek(s.t); };
    return b;
  });
  $("thumbs").append(...thumbs);

  let now = 0, playing = false, last = null, shown = -1;
  function render() {
    // lines
    let n = 0;
    while (n < lines.length && lines[n].t <= now) n++;
    if (n !== shown) {
      for (let i = 0; i < rows.length; i++) { rows[i].hidden = i >= n; rows[i].classList.toggle("now", i === n - 1); }
      shown = n;
      const log = $("log"); log.scrollTop = log.scrollHeight;
      $("step").textContent = n ? `${lines[n - 1].t.toFixed(1)} s  ${lines[n - 1].text}` : "Press Play or Step.";
    }
    // picture
    let k = -1;
    for (let i = 0; i < shots.length; i++) if (shots[i].t <= now) k = i;
    const img = $("shot");
    if (k >= 0) {
      if (img.dataset.k !== String(k)) { img.src = "recording/" + shots[k].file; img.alt = `Picture ${k + 1} of the run: ${shots[k].source}`; img.dataset.k = k; }
      $("shotinfo").textContent = `(${k + 1} of ${shots.length}: ${shots[k].source}, at ${shots[k].t} s)`;
    } else { img.removeAttribute("src"); img.dataset.k = ""; $("shotinfo").textContent = shots.length ? "(the first picture comes later)" : "(this run took no pictures)"; }
    thumbs.forEach((b, i) => { b.classList.toggle("on", i === k); b.classList.toggle("later", shots[i].t > now); });
    $("clock").textContent = `${now.toFixed(1)} s of ${end.toFixed(1)} s`;
    $("seek").value = Math.round(1000 * now / (end || 1));
    window.replayState = { now, linesShown: n, picture: k };
  }
  function seek(t) { now = Math.max(0, Math.min(end, t)); render(); }
  function tick(ts) {
    if (!playing) return;
    if (last !== null) now += (ts - last) / 1000 * Number($("speed").value);
    last = ts;
    if (now >= end) { now = end; pause(); }
    render();
    if (playing) requestAnimationFrame(tick);
  }
  function play() { if (now >= end) now = 0; playing = true; last = null; $("play").textContent = "Pause"; requestAnimationFrame(tick); }
  function pause() { playing = false; $("play").textContent = "Play"; }
  $("play").onclick = () => (playing ? pause() : play());
  $("next").onclick = () => { pause(); const s = steps.find(x => x.t > now + 1e-6); seek(s ? s.t : end); };
  $("prev").onclick = () => { pause(); const s = [...steps].reverse().find(x => x.t < now - 1e-6); seek(s ? s.t : 0); };
  $("first").onclick = () => { pause(); seek(0); };
  $("last").onclick = () => { pause(); seek(end); };
  $("seek").oninput = () => { pause(); seek(Number($("seek").value) / 1000 * end); };
  render();
  window.replayReady = { lines: lines.length, shots: shots.length, end };
})().catch((e) => { document.getElementById("banner").textContent = "Could not load the recording: " + e.message; console.error(e); });
