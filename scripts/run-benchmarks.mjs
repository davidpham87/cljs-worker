import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { chromium } from "playwright";

const logDir = path.resolve("target");
fs.mkdirSync(logDir, { recursive: true });
const logFile = path.join(logDir, "bench-gains.log");

const chunks = [];
function log(line = "") {
  console.log(line);
  chunks.push(line);
}

function resolveExecutable() {
  const envExe = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH;
  if (envExe && fs.existsSync(envExe)) return envExe;
  const defaultExe = chromium.executablePath();
  if (defaultExe && fs.existsSync(defaultExe)) return defaultExe;
  if (fs.existsSync("/usr/bin/google-chrome")) return "/usr/bin/google-chrome";
  return undefined;
}

async function runBrowserWorkerBench() {
  const executablePath = resolveExecutable();
  const browser = await chromium.launch({
    headless: true,
    ...(executablePath ? { executablePath } : {}),
  });
  try {
    const page = await browser.newPage();
    await page.setContent("<!doctype html><html><body>bench</body></html>");
    const result = await page.evaluate(async () => {
      const workerCode = `
        self.addEventListener("message", (e) => {
          const m = e.data;
          if (m.mode === "json") {
            const arr = JSON.parse(m.payload);
            self.postMessage({ mode: "json", len: arr.length });
          } else if (m.mode === "transfer") {
            const u8 = new Uint8Array(m.buf);
            self.postMessage({ mode: "transfer", len: u8.byteLength, buf: m.buf }, [m.buf]);
          } else if (m.mode === "clone") {
            const u8 = new Uint8Array(m.buf);
            self.postMessage({ mode: "clone", len: u8.byteLength, buf: m.buf });
          }
        });
      `;
      const url = URL.createObjectURL(new Blob([workerCode], { type: "application/javascript" }));
      const w = new Worker(url);
      const runOne = (msg, transfer) =>
        new Promise((resolve) => {
          w.onmessage = (e) => resolve(e.data);
          if (transfer) w.postMessage(msg, transfer);
          else w.postMessage(msg);
        });
      const size = 4 * 1024 * 1024;
      const src = new Uint8Array(size);
      src.fill(7);
      const median = (xs) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)];

      const jsonTimes = [];
      for (let i = 0; i < 3; i++) {
        const t0 = performance.now();
        const payload = JSON.stringify(Array.from(src));
        await runOne({ mode: "json", payload });
        jsonTimes.push(performance.now() - t0);
      }

      const cloneTimes = [];
      for (let i = 0; i < 10; i++) {
        const copy = new Uint8Array(src);
        const t0 = performance.now();
        await runOne({ mode: "clone", buf: copy.buffer });
        cloneTimes.push(performance.now() - t0);
      }

      const txTimes = [];
      for (let i = 0; i < 10; i++) {
        const copy = new Uint8Array(src);
        const t0 = performance.now();
        await runOne({ mode: "transfer", buf: copy.buffer }, [copy.buffer]);
        txTimes.push(performance.now() - t0);
      }

      w.terminate();
      URL.revokeObjectURL(url);
      return {
        sizeMB: size / (1024 * 1024),
        jsonMs: median(jsonTimes),
        cloneMs: median(cloneTimes),
        transferMs: median(txTimes),
      };
    });
    log("");
    log("=== Real Chromium Web Worker 4 MB Round-Trip ===");
    log(`  JSON array encode+post+parse : ${result.jsonMs.toFixed(2)} ms`);
    log(`  Structured-clone copy        : ${result.cloneMs.toFixed(2)} ms (${(result.jsonMs / result.cloneMs).toFixed(1)}x vs JSON)`);
    log(`  Zero-copy Transferable       : ${result.transferMs.toFixed(2)} ms (${(result.jsonMs / result.transferMs).toFixed(1)}x vs JSON, ${(result.cloneMs / result.transferMs).toFixed(1)}x vs clone)`);
  } finally {
    await browser.close();
  }
}

async function main() {
  log(`Timestamp: ${new Date().toISOString()}`);
  log(`Node: ${process.version}`);
  const nodeOut = execFileSync("node", ["target/gains-bench.cjs"], {
    encoding: "utf8",
  });
  log(nodeOut.trimEnd());
  await runBrowserWorkerBench();
  fs.writeFileSync(logFile, chunks.join("\n") + "\n", "utf8");
  console.log(`\nSaved benchmark log to ${logFile}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
