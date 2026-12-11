// Mocked-UI regression tests for the in-app login capture panel (static/app.js).
// No browser, network or credentials: the relevant functions are cut out of
// app.js and run in a vm against a stub DOM and a scripted fetch.
// Run: node --test crates/dbs-web/tests-js/
"use strict";
const test = require("node:test");
const assert = require("node:assert");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const src = fs.readFileSync(path.join(__dirname, "../static/app.js"), "utf8");
function between(from, to) {
  const a = src.indexOf(from);
  const b = src.indexOf(to, a);
  assert.ok(a >= 0 && b > a, `markers not found: ${from} .. ${to}`);
  return src.slice(a, b);
}
const code = [
  "const $ = (sel) => document.querySelector(sel);",
  "let toastTimer = null;",
  between("async function api(", "let toastTimer"),
  between("function toast(", "\n}\n") + "\n}\n",
  between("// --- in-app login capture", "// Counterpart to live capture"),
  between("function streamSetup(", "// An install or login just finished"),
].join("\n");

// A stub element that records listeners and the few properties app.js touches.
function stubElement() {
  const listeners = {};
  const classes = new Set();
  return {
    disabled: false,
    textContent: "",
    className: "",
    naturalWidth: 1024,
    naturalHeight: 720,
    listeners,
    classList: {
      add: (c) => classes.add(c),
      remove: (c) => classes.delete(c),
      contains: (c) => classes.has(c),
    },
    addEventListener: (type, fn) => (listeners[type] = fn),
    removeAttribute() {},
    getBoundingClientRect: () => ({ left: 0, top: 0, width: 1024, height: 720 }),
    focus() {},
    scrollTop: 0,
    scrollHeight: 0,
  };
}

/** A fresh sandbox. `respond(url, opts)` returns {status, body} per request. */
function sandbox(respond) {
  const els = {};
  const requests = [];
  const toasts = [];
  const sources = [];
  const ctx = {
    document: { querySelector: (sel) => (els[sel] ||= stubElement()), querySelectorAll: () => [] },
    localStorage: { getItem: () => null },
    TOKEN_KEY: "t",
    setTimeout,
    clearTimeout,
    JSON,
    Promise,
    Error,
    Set,
    Math,
    loadConnectors() {},
    loadSecrets() {},
    refreshAddFormAfterSetup() {},
    setupES: null,
    EventSource: class {
      constructor(url) { this.url = url; this.handlers = {}; sources.push(this); }
      addEventListener(t, fn) { this.handlers[t] = fn; }
      close() {}
    },
    fetch: async (url, opts = {}) => {
      requests.push({ url, body: opts.body && JSON.parse(opts.body) });
      const { status = 204, body = null } = await respond(url, opts);
      return {
        ok: status < 400,
        status,
        statusText: "err",
        json: async () => body,
      };
    },
  };
  vm.createContext(ctx);
  // `let`/`const` in the script are not properties of the context; expose
  // what the tests need through a trailing object.
  vm.runInContext(
    code + "\n;this.__api = { openCaptureView, closeCaptureView, sendCapture, sendTerminal, getView: () => captureView, streamSetup, toast };",
    ctx,
  );
  // Replace the toast sink with a recorder.
  const t = ctx.document.querySelector("#toast");
  Object.defineProperty(t, "textContent", { get: () => toasts.at(-1) ?? "", set: (v) => toasts.push(v) });
  return { ctx, api: ctx.__api, els, requests, toasts, sources };
}

const inputs = (requests) => requests.filter((r) => r.url === "/api/capture/input");
const tick = () => new Promise((r) => setImmediate(r));

test("a refused terminal command is visible, re-enables the buttons, and is not resent", async (t) => {
  const { api, els, requests, toasts } = sandbox((url) =>
    url === "/api/capture/input" ? { status: 429, body: { detail: "starting" } } : { status: 200, body: { active: false } },
  );
  api.openCaptureView();
  t.after(() => api.closeCaptureView());
  await tick();
  els["#capture-save"].listeners.click();
  assert.equal(els["#capture-save"].disabled, true, "disabled while the command is in flight");
  await tick();
  await tick();
  assert.equal(inputs(requests).length, 1, "never resent automatically");
  assert.deepEqual(inputs(requests)[0].body, [{ t: "done" }]);
  assert.equal(els["#capture-save"].disabled, false, "usable again after a refusal");
  assert.equal(els["#capture-cancel"].disabled, false);
  assert.match(toasts.at(-1), /still starting.*not sent/i);
  // Pressing again sends it again (the person's retry, not ours).
  els["#capture-save"].listeners.click();
  await tick();
  assert.equal(inputs(requests).length, 2);
});

test("input queued behind a failed request is dropped, never sent out of order", async (t) => {
  let release;
  const gate = new Promise((r) => (release = r));
  const { api, requests } = sandbox(async (url) => {
    if (url !== "/api/capture/input") return { status: 200, body: { active: false } };
    await gate;
    return { status: 429, body: { detail: "starting" } };
  });
  api.openCaptureView();
  t.after(() => api.closeCaptureView());
  await tick();
  api.sendCapture({ t: "down", x: 1, y: 2 }); // in flight
  api.sendCapture({ t: "up", x: 1, y: 2 }); // queued behind it
  api.sendCapture({ t: "done" }); // queued behind it
  release();
  await tick();
  await tick();
  await tick();
  assert.equal(inputs(requests).length, 1, "the queued commands were not sent after the refusal");
  assert.equal(api.getView().pending.length, 0);
});

test("a Save queued behind a failed request is not sent and its buttons come back", async (t) => {
  let release;
  const gate = new Promise((r) => (release = r));
  const { api, els, requests, toasts } = sandbox(async (url) => {
    if (url !== "/api/capture/input") return { status: 200, body: { active: false } };
    await gate;
    return { status: 500, body: { detail: "boom" } };
  });
  api.openCaptureView();
  t.after(() => api.closeCaptureView());
  await tick();
  api.sendCapture({ t: "text", text: "a" }); // in flight
  els["#capture-save"].listeners.click(); // queued behind it
  assert.equal(els["#capture-save"].disabled, true);
  release();
  await tick();
  await tick();
  await tick();
  assert.equal(inputs(requests).length, 1, "the queued Save was not sent");
  assert.equal(els["#capture-save"].disabled, false);
  assert.equal(els["#capture-cancel"].disabled, false);
  assert.match(toasts.at(-1), /was not sent/i);
});

test("an unconfirmed failure of a terminal command says delivery is unknown", async (t) => {
  const { api, els, toasts } = sandbox((url) =>
    url === "/api/capture/input" ? { status: 500, body: { detail: "boom" } } : { status: 200, body: { active: false } },
  );
  api.openCaptureView();
  t.after(() => api.closeCaptureView());
  await tick();
  els["#capture-cancel"].listeners.click();
  await tick();
  await tick();
  assert.equal(els["#capture-cancel"].disabled, false);
  assert.match(toasts.at(-1), /could not confirm/i);
});

test("an accepted terminal command does not report success; only the finished job does", async (t) => {
  const { api, els, toasts, sources } = sandbox((url) =>
    url === "/api/capture/input" ? { status: 204 } : { status: 200, body: { active: false } },
  );
  api.openCaptureView();
  t.after(() => api.closeCaptureView());
  await tick();
  api.streamSetup(7, "reddit: login capture");
  els["#capture-save"].listeners.click();
  await tick();
  await tick();
  assert.equal(els["#capture-save"].disabled, true, "stays disabled once queued");
  assert.ok(!toasts.some((t) => /saved/i.test(t)), "queuing is not success");
  // The pipe broke after the 204: the job ends in error, and that is what is shown.
  sources[0].handlers.end({ data: JSON.stringify({ status: "error", error: "the capture was cancelled" }) });
  assert.match(toasts.at(-1), /Setup failed: the capture was cancelled/);
  assert.ok(!toasts.some((t) => /Login saved/.test(t)));
});

test("a batch of queued keys goes out as one ordered request", async (t) => {
  let release;
  const gate = new Promise((r) => (release = r));
  let first = true;
  const { api, requests } = sandbox(async (url) => {
    if (url !== "/api/capture/input") return { status: 200, body: { active: false } };
    if (first) { first = false; await gate; }
    return { status: 204 };
  });
  api.openCaptureView();
  t.after(() => api.closeCaptureView());
  await tick();
  api.sendCapture({ t: "text", text: "a" }); // in flight, held
  for (const ch of "bcd") api.sendCapture({ t: "text", text: ch });
  release();
  await tick();
  await tick();
  const sent = inputs(requests);
  assert.equal(sent.length, 2);
  assert.deepEqual(sent[1].body.map((c) => c.text), ["b", "c", "d"]);
});
