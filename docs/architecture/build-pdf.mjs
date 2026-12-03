import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const htmlPath = path.resolve(process.argv[2] || 'docs/architecture/report.html');
const outPath = path.resolve(
  process.argv[3] ||
    'C:/Users/max.zhalezniakovich/Desktop/ChargingStationVehicles-Architecture-Report.pdf'
);

const candidates = [
  'C:/Program Files/Google/Chrome/Application/chrome.exe',
  'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe',
  'C:/Program Files/Microsoft/Edge/Application/msedge.exe',
];
const chromePath = candidates.find((p) => fs.existsSync(p));
if (!chromePath) {
  throw new Error('Chrome or Edge not found');
}

const port = 9400 + Math.floor(Math.random() * 400);
const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'cs-pdf-'));
const fileUrl = pathToFileURL(htmlPath).href;

const chrome = spawn(
  chromePath,
  [
    '--headless=new',
    '--disable-gpu',
    '--no-first-run',
    '--no-default-browser-check',
    '--hide-scrollbars',
    '--allow-file-access-from-files',
    `--remote-debugging-port=${port}`,
    `--user-data-dir=${userDataDir}`,
    'about:blank',
  ],
  { stdio: 'ignore', windowsHide: true }
);

let ws;
try {
  let ready = false;
  for (let i = 0; i < 120; i++) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/json/version`);
      if (res.ok) {
        ready = true;
        break;
      }
    } catch {
      /* not up yet */
    }
    await delay(150);
  }
  if (!ready) throw new Error('Chrome DevTools endpoint did not start');

  const createRes = await fetch(
    `http://127.0.0.1:${port}/json/new?${encodeURIComponent('about:blank')}`,
    { method: 'PUT' }
  );
  if (!createRes.ok) throw new Error(`Cannot create target: HTTP ${createRes.status}`);
  const target = await createRes.json();

  ws = new WebSocket(target.webSocketDebuggerUrl);
  await new Promise((resolve, reject) => {
    ws.addEventListener('open', resolve, { once: true });
    ws.addEventListener('error', reject, { once: true });
  });

  let nextId = 1;
  const pending = new Map();
  ws.addEventListener('message', (event) => {
    const text =
      typeof event.data === 'string' ? event.data : Buffer.from(event.data).toString('utf8');
    const message = JSON.parse(text);
    if (message.id && pending.has(message.id)) {
      const { resolve, reject } = pending.get(message.id);
      pending.delete(message.id);
      if (message.error) reject(new Error(JSON.stringify(message.error)));
      else resolve(message.result);
    }
  });

  const send = (method, params = {}) => {
    const id = nextId++;
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      ws.send(JSON.stringify({ id, method, params }));
    });
  };

  await send('Page.enable');
  await send('Runtime.enable');
  await send('Emulation.setEmulatedMedia', { media: 'print' });
  await send('Page.navigate', { url: fileUrl });

  for (let i = 0; i < 60; i++) {
    await delay(200);
    const state = await send('Runtime.evaluate', {
      expression:
        "document.readyState === 'complete' && (document.fonts ? document.fonts.status === 'loaded' : true)",
      returnByValue: true,
    });
    if (state?.result?.value === true) break;
  }

  const footer = `
    <div style="width:100%;font-family:'Segoe UI',Arial,sans-serif;font-size:8px;color:#6b7c8c;padding:0 0.6in;display:flex;justify-content:space-between;">
      <span>ChargingStationVehicles · Архитектурный отчёт · v3.0</span>
      <span>Стр. <span class="pageNumber"></span> из <span class="totalPages"></span></span>
    </div>`;

  const pdf = await send('Page.printToPDF', {
    landscape: false,
    printBackground: true,
    preferCSSPageSize: true,
    displayHeaderFooter: true,
    headerTemplate: '<div></div>',
    footerTemplate: footer,
    marginTop: 0,
    marginBottom: 0,
    marginLeft: 0,
    marginRight: 0,
    paperWidth: 8.27,
    paperHeight: 11.69,
  });

  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  fs.writeFileSync(outPath, Buffer.from(pdf.data, 'base64'));
  console.log(`PDF written: ${outPath}`);
  console.log(`Source: ${htmlPath}`);
} finally {
  try {
    if (ws) ws.close();
  } catch {
    /* ignore */
  }
  try {
    chrome.kill();
  } catch {
    /* ignore */
  }
  await delay(500);
  try {
    fs.rmSync(userDataDir, { recursive: true, force: true });
  } catch {
    /* Chrome may still hold the profile; temp dir is harmless */
  }
}
