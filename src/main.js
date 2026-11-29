const { app, BrowserWindow, ipcMain, shell, dialog } = require('electron');
const { execFile, spawn } = require('node:child_process');
const { startSyncHub, applySyncConfig, getSyncConfig } = require('./synchub');
const fs = require('node:fs/promises');
const path = require('node:path');
const os = require('node:os');
const http = require('node:http');

if (process.env.KASHOFF_TEST_USER_DATA) {
  app.setPath('userData', path.resolve(process.env.KASHOFF_TEST_USER_DATA));
  app.commandLine.appendSwitch('remote-debugging-port', process.env.KASHOFF_DEBUG_PORT || '9328');
}

let mainWindow;
let printWindow;
let printWindowReady;
let printQueue = Promise.resolve();
let configuredDataDirectory = '';
const defaultDataDirectory = () => app.getPath('userData');
const dataFile = () => path.join(configuredDataDirectory || defaultDataDirectory(), 'pos_data_latest.json');
const dataIndexFile = (directory = configuredDataDirectory || defaultDataDirectory()) => path.join(directory, 'pos_data_index.json');
const dailyInvoiceDirectory = (directory = configuredDataDirectory || defaultDataDirectory()) => path.join(directory, 'invoices_by_day');
const dataLocationSettingsFile = () => path.join(app.getPath('userData'), 'data_location.json');

function invoiceDayKey(invoice) {
  const raw = String(invoice && invoice.date || '');
  const match = raw.match(/^(\d{4}-\d{2}-\d{2})/);
  if (match) return match[1];
  const parsed = new Date(raw);
  return Number.isNaN(parsed.getTime()) ? 'unknown-date' : parsed.toISOString().slice(0, 10);
}
function isSafeInvoiceDay(day) { return day === 'unknown-date' || /^\d{4}-\d{2}-\d{2}$/.test(String(day)); }

async function writeJsonAtomic(file, value) {
  await fs.mkdir(path.dirname(file), { recursive: true });
  const temporary = `${file}.tmp`;
  const contents = typeof value === 'string' ? value : `${JSON.stringify(value, null, 2)}\n`;
  await fs.writeFile(temporary, contents, 'utf8');
  await fs.rename(temporary, file);
}

async function readDatabaseDirectory(directory = configuredDataDirectory || defaultDataDirectory()) {
  const indexFile = dataIndexFile(directory);
  let index = null;
  try {
    index = JSON.parse(await fs.readFile(indexFile, 'utf8'));
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  if (index) {
    if (!index || index.schemaVersion !== 1 || !index.core || typeof index.core !== 'object') {
      throw new Error('فهرس ملفات JSON اليومية غير صالح.');
    }
    const days = Array.isArray(index.days) ? index.days : Object.values(index.invoiceDates || {});
    const uniqueDays = [...new Set(days)];
    if (uniqueDays.some(day => !isSafeInvoiceDay(day))) throw new Error('فهرس التواريخ يحتوي على اسم ملف غير صالح.');
    const dailyInvoices = await Promise.all(uniqueDays.map(async day => {
      const dayFile = path.join(dailyInvoiceDirectory(directory), `${day}.json`);
      const parsed = JSON.parse(await fs.readFile(dayFile, 'utf8'));
      if (!Array.isArray(parsed)) throw new Error(`ملف فواتير ${day} غير صالح.`);
      return parsed;
    }));
    return { exists: true, partitioned: true, data: { ...index.core, invoices: dailyInvoices.flat() }, path: indexFile };
  }

  try {
    const legacyFile = path.join(directory, 'pos_data_latest.json');
    const legacyData = JSON.parse(await fs.readFile(legacyFile, 'utf8'));
    if (!legacyData || !Array.isArray(legacyData.invoices)) throw new Error('ملف JSON القديم لا يحتوي على قائمة الفواتير المطلوبة.');
    return { exists: true, partitioned: false, data: legacyData, path: legacyFile };
  } catch (error) {
    if (error.code === 'ENOENT') return { exists: false, partitioned: false, data: null, path: indexFile };
    throw error;
  }
}

async function writePartitionedDatabase(payload, directory = configuredDataDirectory || defaultDataDirectory()) {
  const indexFile = dataIndexFile(directory);
  const dailyDirectory = dailyInvoiceDirectory(directory);
  const fullSync = payload.fullSync === true;
  let index;

  if (fullSync) {
    const invoices = Array.isArray(payload.changedInvoices) ? payload.changedInvoices : [];
    const groups = new Map();
    const invoiceDates = {};
    for (const invoice of invoices) {
      const day = invoiceDayKey(invoice);
      if (!groups.has(day)) groups.set(day, []);
      groups.get(day).push(invoice);
      invoiceDates[String(invoice.no)] = day;
    }
    await fs.mkdir(dailyDirectory, { recursive: true });
    for (const entry of await fs.readdir(dailyDirectory, { withFileTypes: true })) {
      if (entry.isFile() && /^\d{4}-\d{2}-\d{2}|^unknown-date/.test(entry.name) && entry.name.endsWith('.json')) {
        await fs.unlink(path.join(dailyDirectory, entry.name));
      }
    }
    for (const [day, dayInvoices] of groups) await writeJsonAtomic(path.join(dailyDirectory, `${day}.json`), dayInvoices);
    index = {
      schemaVersion: 1,
      updatedAt: new Date().toISOString(),
      core: payload.core,
      days: [...groups.keys()].sort(),
      invoiceDates,
      totalInvoices: invoices.length
    };
    await writeJsonAtomic(indexFile, index);
    return { success: true, path: indexFile, partitioned: true, migrated: true, totalInvoices: invoices.length };
  }

  try {
    index = JSON.parse(await fs.readFile(indexFile, 'utf8'));
  } catch (error) {
    if (error.code === 'ENOENT') throw new Error('تحتاج بيانات JSON اليومية إلى مزامنة كاملة أولاً.');
    throw error;
  }
  if (!index || index.schemaVersion !== 1 || !index.core || typeof index.core !== 'object') {
    throw new Error('فهرس ملفات JSON اليومية غير صالح.');
  }

  const touchedDays = new Map();
  const loadDay = async day => {
    if (!day) return [];
    if (!isSafeInvoiceDay(day)) throw new Error('فهرس التواريخ يحتوي على اسم ملف غير صالح.');
    if (touchedDays.has(day)) return touchedDays.get(day);
    let invoices = [];
    try {
      invoices = JSON.parse(await fs.readFile(path.join(dailyDirectory, `${day}.json`), 'utf8'));
      if (!Array.isArray(invoices)) throw new Error(`ملف فواتير ${day} غير صالح.`);
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
    }
    touchedDays.set(day, invoices);
    return invoices;
  };

  index.invoiceDates = index.invoiceDates && typeof index.invoiceDates === 'object' ? index.invoiceDates : {};
  for (const invoice of (Array.isArray(payload.changedInvoices) ? payload.changedInvoices : [])) {
    const invoiceNo = String(invoice.no);
    const previousDay = index.invoiceDates[invoiceNo];
    const nextDay = invoiceDayKey(invoice);
    if (previousDay) {
      const oldInvoices = await loadDay(previousDay);
      touchedDays.set(previousDay, oldInvoices.filter(item => String(item.no) !== invoiceNo));
    }
    const nextInvoices = await loadDay(nextDay);
    const cleaned = nextInvoices.filter(item => String(item.no) !== invoiceNo);
    cleaned.push(invoice);
    touchedDays.set(nextDay, cleaned);
    index.invoiceDates[invoiceNo] = nextDay;
  }
  for (const invoiceNoValue of (Array.isArray(payload.deletedInvoiceNos) ? payload.deletedInvoiceNos : [])) {
    const invoiceNo = String(invoiceNoValue);
    const previousDay = index.invoiceDates[invoiceNo];
    if (!previousDay) continue;
    const oldInvoices = await loadDay(previousDay);
    touchedDays.set(previousDay, oldInvoices.filter(item => String(item.no) !== invoiceNo));
    delete index.invoiceDates[invoiceNo];
  }

  await fs.mkdir(dailyDirectory, { recursive: true });
  for (const [day, dayInvoices] of touchedDays) {
    const dayFile = path.join(dailyDirectory, `${day}.json`);
    if (dayInvoices.length) await writeJsonAtomic(dayFile, dayInvoices);
    else await fs.unlink(dayFile).catch(error => { if (error.code !== 'ENOENT') throw error; });
  }
  index.core = payload.core;
  index.days = [...new Set(Object.values(index.invoiceDates))].sort();
  index.totalInvoices = Object.keys(index.invoiceDates).length;
  index.updatedAt = new Date().toISOString();
  await writeJsonAtomic(indexFile, index);
  return { success: true, path: indexFile, partitioned: true, updatedDays: [...touchedDays.keys()] };
}

async function loadDataLocation() {
  try {
    const settings = JSON.parse(await fs.readFile(dataLocationSettingsFile(), 'utf8'));
    if (settings && typeof settings.directory === 'string' && settings.directory.trim()) {
      configuredDataDirectory = path.resolve(settings.directory);
    }
  } catch (error) {
    if (error.code !== 'ENOENT') console.error('Could not load data location setting:', error);
  }
}

async function saveDataLocation(directory) {
  const file = dataLocationSettingsFile();
  const temporary = `${file}.tmp`;
  await fs.mkdir(path.dirname(file), { recursive: true });
  await fs.writeFile(temporary, `${JSON.stringify({ directory }, null, 2)}\n`, 'utf8');
  await fs.rename(temporary, file);
}

let cachedPrinterDetails = null;
let lastPrinterDetailsFetch = 0;

function inferPrintableWidthMm(printerName) {
  const name = String(printerName || '').toLowerCase();
  if (name.includes('58')) return 48;
  if (name.includes('80') || name.includes('xprinter') || name.includes('xp-') || name.includes('pos') || name.includes('receipt') || name.includes('thermal')) return 71.9;
  if (name.includes('pdf') || name.includes('xps') || name.includes('laser') || name.includes('deskjet') || name.includes('canon') || name.includes('hp')) return 210;
  return 71.9;
}

function inferPaperWidthMm(printerName) {
  const name = String(printerName || '').toLowerCase();
  if (name.includes('58')) return 58;
  if (name.includes('80') || name.includes('xprinter') || name.includes('xp-') || name.includes('pos') || name.includes('receipt') || name.includes('thermal')) return 80;
  if (name.includes('pdf') || name.includes('xps') || name.includes('laser') || name.includes('deskjet') || name.includes('canon') || name.includes('hp')) return 210;
  return 80;
}

function getWindowsPrinterDetails() {
  if (process.platform !== 'win32') return Promise.resolve({});
  const now = Date.now();
  if (cachedPrinterDetails && (now - lastPrinterDetailsFetch < 30000)) {
    return Promise.resolve(cachedPrinterDetails);
  }
  return new Promise((resolve) => {
    const psScript = [
      'Add-Type -AssemblyName System.Drawing;',
      '$res = @{};',
      '[System.Drawing.Printing.PrinterSettings]::InstalledPrinters | ForEach-Object {',
      '  $p = New-Object System.Drawing.Printing.PrinterSettings;',
      '  $p.PrinterName = $_;',
      '  if ($p.IsValid) {',
      '    $pa = $p.DefaultPageSettings.PrintableArea;',
      '    $ps = $p.DefaultPageSettings.PaperSize;',
      '    $res[$_] = @{',
      '      paperName = $ps.PaperName;',
      '      paperWidthMm = [Math]::Round($ps.Width * 0.254, 1);',
      '      printableWidthMm = [Math]::Round($pa.Width * 0.254, 1);',
      '      marginLeftMm = [Math]::Round($pa.X * 0.254, 1);',
      '    };',
      '  }',
      '};',
      '$res | ConvertTo-Json -Compress;'
    ].join(' ');

    execFile('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', psScript], { timeout: 3500 }, (error, stdout) => {
      if (error || !stdout) {
        resolve(cachedPrinterDetails || {});
        return;
      }
      try {
        const parsed = JSON.parse(stdout.trim());
        cachedPrinterDetails = parsed;
        lastPrinterDetailsFetch = Date.now();
        resolve(parsed);
      } catch (parseError) {
        resolve(cachedPrinterDetails || {});
      }
    });
  });
}

function getPageSize(options = {}) {
  const printableWidthMm = Number(options.printableWidthMm) || (String(options.pageSize || '').includes('58') ? 48 : (String(options.pageSize || '').toLowerCase() === 'a4' ? 210 : 71.9));
  const heightMicrons = Math.max(20000, Math.min(3200000, Math.ceil(Number(options.pageHeightMicrons) || 150000)));
  if (printableWidthMm >= 200 && printableWidthMm <= 220) return 'A4';
  const widthMicrons = Math.round(Math.max(35, Math.min(150, printableWidthMm)) * 1000);
  return { width: widthMicrons, height: heightMicrons };
}

function getPrintMargins() { return { marginType: 'none' }; }

function createWindow() {
  mainWindow = new BrowserWindow({
    width: 1440,
    height: 940,
    minWidth: 1080,
    minHeight: 720,
    title: 'KashOff POS',
    icon: path.join(__dirname, 'icon.ico'),
    autoHideMenuBar: true,
    webPreferences: {
      preload: path.join(__dirname, 'preload.js'),
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true
    }
  });

  mainWindow.once('ready-to-show', () => {
    setTimeout(() => {
      if (process.platform === 'win32') startDrawerWorker().catch(() => {});
    }, 12000);
  });
  mainWindow.loadFile(path.join(__dirname, 'index.html'));
  mainWindow.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
  mainWindow.on('closed', () => {
    mainWindow = null;
    if (printWindow && !printWindow.isDestroyed()) printWindow.close();
  });
}

function createPrintWindow() {
  if (printWindow && !printWindow.isDestroyed()) return printWindowReady;
  printWindow = new BrowserWindow({
    show: false,
    width: 500,
    height: 900,
    autoHideMenuBar: true,
    webPreferences: { contextIsolation: true, nodeIntegration: false, sandbox: true, backgroundThrottling: false }
  });
  printWindow.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
  printWindowReady = printWindow.loadURL('data:text/html;charset=utf-8,' + encodeURIComponent(
    '<!doctype html><html dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><style id="receipt-style">html,body{margin:0;padding:0;background:#fff}#print-area{display:block;direction:rtl;text-align:right}</style></head><body dir="rtl"><div id="print-area" dir="rtl"></div></body></html>'
  ));
  printWindow.on('closed', () => { printWindow = null; printWindowReady = null; });
  return printWindowReady;
}

async function renderReceiptInPrintWindow(options = {}) {
  await createPrintWindow();
  if (!printWindow || printWindow.isDestroyed()) throw new Error('نافذة الطباعة غير متاحة.');
  const receiptHtml = typeof options.receiptHtml === 'string' ? options.receiptHtml : '<div style="font-size:1px">&nbsp;</div>';
  const printCss = typeof options.printCss === 'string' ? options.printCss : '';
  const printableWidthMm = Number(options.printableWidthMm) || 71.9;
  const script = `(()=>{
    const s = document.getElementById('receipt-style');
    const a = document.getElementById('print-area');
    s.textContent = ${JSON.stringify(printCss)};
    a.style.width = '${printableWidthMm}mm';
    a.style.maxWidth = '${printableWidthMm}mm';
    a.innerHTML = ${JSON.stringify(receiptHtml)};
    return Math.max(a.scrollHeight, a.getBoundingClientRect().height);
  })()`;
  const height = await printWindow.webContents.executeJavaScript(script);
  return { height };
}

function enqueueReceiptPrint(options = {}, simulate = false) {
  const requestedAt = Date.now();
  const job = printQueue.then(async () => {
    const queueWaitMs = Date.now() - requestedAt;
    const renderStartedAt = Date.now();
    const renderInfo = await renderReceiptInPrintWindow(options);
    const renderMs = Date.now() - renderStartedAt;
    if (simulate) return { success: true, simulated: true, timing: { queueWaitMs, renderMs, totalMs: Date.now() - requestedAt }, renderedHeightPx: renderInfo.height };

    const win = printWindow;
    const bufferMm = Math.max(5, Math.min(60, Number(options.pageHeightBufferMm) || 15));
    const heightMicrons = Math.ceil(renderInfo.height * 25400 / 96) + Math.ceil(bufferMm * 1000);
    const printOptions = {
      silent: true,
      printBackground: true,
      margins: getPrintMargins(options.marginsMm),
      copies: Math.max(1, Math.min(10, Math.round(Number(options.copies) || 1))),
      pageSize: getPageSize({
        printableWidthMm: options.printableWidthMm,
        pageSize: options.pageSize,
        pageHeightMicrons: options.pageHeightMicrons || heightMicrons
      })
    };
    if (options.deviceName) printOptions.deviceName = options.deviceName;
    const printStartedAt = Date.now();
    return new Promise((resolve) => {
      win.webContents.print(printOptions, (success, failureReason) => {
        const timing = { queueWaitMs, renderMs, printerMs: Date.now() - printStartedAt, totalMs: Date.now() - requestedAt };
        console.info('Receipt print timings:', timing);
        resolve(success
          ? { success: true, timing }
          : { success: false, error: failureReason || 'تعذر إرسال أمر الطباعة.', timing });
      });
    });
  });
  printQueue = job.then(() => undefined, (error) => { console.error('Receipt print job failed:', error); });
  return job;
}

const DRAWER_CSHARP = String.raw`
using System;
using System.Runtime.InteropServices;
public class KashRawPrinter {
  [StructLayout(LayoutKind.Sequential, CharSet=CharSet.Unicode)]
  public class DOCINFOA {
    [MarshalAs(UnmanagedType.LPWStr)] public string pDocName;
    [MarshalAs(UnmanagedType.LPWStr)] public string pOutputFile;
    [MarshalAs(UnmanagedType.LPWStr)] public string pDataType;
  }
  [DllImport("winspool.drv", EntryPoint="OpenPrinterW", SetLastError=true, CharSet=CharSet.Unicode)]
  public static extern bool OpenPrinter(string src, out IntPtr hPrinter, IntPtr pd);
  [DllImport("winspool.drv", SetLastError=true)]
  public static extern bool ClosePrinter(IntPtr hPrinter);
  [DllImport("winspool.drv", EntryPoint="StartDocPrinterW", SetLastError=true, CharSet=CharSet.Unicode)]
  public static extern bool StartDocPrinter(IntPtr hPrinter, int level, DOCINFOA di);
  [DllImport("winspool.drv", SetLastError=true)]
  public static extern bool EndDocPrinter(IntPtr hPrinter);
  [DllImport("winspool.drv", SetLastError=true)]
  public static extern bool WritePrinter(IntPtr hPrinter, IntPtr pBytes, int dwCount, out int dwWritten);
  public static int Send(string printer, byte[] data) {
    IntPtr h;
    if (!OpenPrinter(printer, out h, IntPtr.Zero)) return -1;
    try {
      DOCINFOA di = new DOCINFOA();
      di.pDocName = "KashOff Drawer";
      di.pDataType = "RAW";
      if (!StartDocPrinter(h, 1, di)) return -2;
      try {
        IntPtr p = Marshal.AllocCoTaskMem(data.Length);
        try {
          Marshal.Copy(data, 0, p, data.Length);
          int written;
          if (!WritePrinter(h, p, data.Length, out written)) return -3;
          return written;
        } finally { Marshal.FreeCoTaskMem(p); }
      } finally { EndDocPrinter(h); }
    } finally { ClosePrinter(h); }
  }
}
`;

let drawerWorker = null;
let drawerWorkerReady = null;
const drawerKickWaiters = [];

function drawerWorkerInitScript() {
  return [
    "$ProgressPreference='SilentlyContinue'",
    "Add-Type -TypeDefinition @'",
    DRAWER_CSHARP,
    "'@",
    '$bytes=[byte[]](27,112,0,25,250,27,112,1,25,250)',
    "Write-Output 'READY'",
    "while ($true) {",
    "  $line = [Console]::In.ReadLine()",
    "  if ($null -eq $line) { break }",
    "  $name = $line.Trim()",
    "  if ($name.Length -gt 0) { Write-Output ('KASH:' + [KashRawPrinter]::Send($name,$bytes)) }",
    "}",
    ''
  ].join('\r\n');
}

function startDrawerWorker() {
  if (drawerWorkerReady) return drawerWorkerReady;
  const encoded = Buffer.from(drawerWorkerInitScript(), 'utf16le').toString('base64');
  const child = spawn('powershell.exe', ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', encoded], { windowsHide: true });
  drawerWorker = child;
  drawerWorkerReady = new Promise((resolve, reject) => {
    let buffer = '';
    const fail = (reason) => {
      drawerWorker = null;
      drawerWorkerReady = null;
      for (const wake of drawerKickWaiters.splice(0)) wake(-98);
      try { child.kill(); } catch (error) {  }
      reject(new Error(reason));
    };
    const timer = setTimeout(() => fail('عامل PowerShell لم يبدأ في الوقت المحدد.'), 20000);
    child.stdout.on('data', (chunk) => {
      buffer += chunk.toString('utf8');
      let index;
      while ((index = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, index).trim();
        buffer = buffer.slice(index + 1);
        if (line === 'READY') { clearTimeout(timer); resolve(); continue; }
        if (line.startsWith('KASH:')) {
          const wake = drawerKickWaiters.shift();
          if (wake) wake(Number(line.slice(5)));
        }
      }
    });
    child.stderr.on('data', (chunk) => { console.warn('drawer worker stderr:', chunk.toString().slice(0, 300)); });
    child.on('exit', () => { if (drawerWorker === child) fail('عامل PowerShell اتقفل.'); });
  });
  drawerWorkerReady.catch(() => {});
  return drawerWorkerReady;
}

function kickDrawerViaWorker(printer) {
  return startDrawerWorker().then(() => new Promise((resolve) => {
    let timer;
    const wake = (code) => { clearTimeout(timer); resolve(code); };
    timer = setTimeout(() => {
      const index = drawerKickWaiters.indexOf(wake);
      if (index >= 0) drawerKickWaiters.splice(index, 1);
      resolve(-97);
    }, 8000);
    drawerKickWaiters.push(wake);
    drawerWorker.stdin.write(String(printer).replace(/[\r\n]+/g, ' ') + '\r\n');
  })).catch(() => -96);
}

function drawerPowerShellScript(printerName) {
  const printerB64 = Buffer.from(String(printerName), 'utf8').toString('base64');
  return `$ErrorActionPreference='Stop'
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public class KashRawPrinter {
  [StructLayout(LayoutKind.Sequential, CharSet=CharSet.Unicode)]
  public class DOCINFOA {
    [MarshalAs(UnmanagedType.LPWStr)] public string pDocName;
    [MarshalAs(UnmanagedType.LPWStr)] public string pOutputFile;
    [MarshalAs(UnmanagedType.LPWStr)] public string pDataType;
  }
  [DllImport("winspool.drv", EntryPoint="OpenPrinterW", SetLastError=true, CharSet=CharSet.Unicode)]
  public static extern bool OpenPrinter(string src, out IntPtr hPrinter, IntPtr pd);
  [DllImport("winspool.drv", SetLastError=true)]
  public static extern bool ClosePrinter(IntPtr hPrinter);
  [DllImport("winspool.drv", EntryPoint="StartDocPrinterW", SetLastError=true, CharSet=CharSet.Unicode)]
  public static extern bool StartDocPrinter(IntPtr hPrinter, int level, DOCINFOA di);
  [DllImport("winspool.drv", SetLastError=true)]
  public static extern bool EndDocPrinter(IntPtr hPrinter);
  [DllImport("winspool.drv", SetLastError=true)]
  public static extern bool WritePrinter(IntPtr hPrinter, IntPtr pBytes, int dwCount, out int dwWritten);
  public static int Send(string printer, byte[] data) {
    IntPtr h;
    if (!OpenPrinter(printer, out h, IntPtr.Zero)) return -1;
    try {
      DOCINFOA di = new DOCINFOA();
      di.pDocName = "KashOff Drawer";
      di.pDataType = "RAW";
      if (!StartDocPrinter(h, 1, di)) return -2;
      try {
        IntPtr p = Marshal.AllocCoTaskMem(data.Length);
        try {
          Marshal.Copy(data, 0, p, data.Length);
          int written;
          if (!WritePrinter(h, p, data.Length, out written)) return -3;
          return written;
        } finally { Marshal.FreeCoTaskMem(p); }
      } finally { EndDocPrinter(h); }
    } finally { ClosePrinter(h); }
  }
}
'@
$printer=[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('${printerB64}'))
$bytes=[byte[]](27,112,0,25,250,27,112,1,25,250)
$sent=[KashRawPrinter]::Send($printer,$bytes)
if ($sent -gt 0) { Write-Output 'OK' } else { Write-Output ('ERR CODE ' + $sent) }
`;
}

function openCashDrawerOneShot(deviceName) {
  return new Promise((resolve) => {
    if (process.platform !== 'win32') return resolve({ success: false, error: 'فتح الدرج المباشر متاح على ويندوز فقط.' });
    const printer = String(deviceName || '').trim();
    if (!printer) return resolve({ success: false, error: 'لم يتم اختيار طابعة من الإعدادات.' });
    const encoded = Buffer.from(drawerPowerShellScript(printer), 'utf16le').toString('base64');
    execFile('powershell.exe', ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', encoded],
      { windowsHide: true, timeout: 20000 },
      (error, stdout, stderr) => {
        const out = String(stdout || '').trim();
        if (out.includes('OK')) return resolve({ success: true });
        let detail = (String(stderr || '').trim() || (error && error.message) || out || 'خطأ غير معروف').replace(/\s+/g, ' ');
        if (detail.includes('CLIXML')) detail = 'تعذر إرسال أمر فتح الدرج للطابعة.';
        resolve({ success: false, error: detail.slice(0, 300) });
      });
  });
}

function openCashDrawerRaw(deviceName) {
  if (process.platform !== 'win32') return Promise.resolve({ success: false, error: 'فتح الدرج المباشر متاح على ويندوز فقط.' });
  const printer = String(deviceName || '').trim();
  if (!printer) return Promise.resolve({ success: false, error: 'لم يتم اختيار طابعة من الإعدادات.' });
  return kickDrawerViaWorker(printer).then((code) => {
    if (code > 0) return { success: true };
    if (code === -1) return { success: false, code, error: `الطابعة "${printer}" غير موجودة أو غير متاحة.` };
    if (code === -2) return { success: false, code, error: 'تعذر بدء مهمة الطباعة الخام على الطابعة.' };
    if (code === -3) return { success: false, code, error: 'الطابعة رفضت أمر فتح الدرج.' };
    console.warn('drawer worker unavailable, using one-shot:', code);
    return openCashDrawerOneShot(printer).catch((error) => ({ success: false, error: String(error && error.message || error) }));
  });
}

ipcMain.handle('printer:open-drawer', (_event, options = {}) => openCashDrawerRaw(options.deviceName));

ipcMain.handle('sync:config', () => getSyncConfig());

function lanSubnetHosts() {
  const own = new Set();
  const prefixes = new Set();
  const interfaces = os.networkInterfaces();
  for (const name of Object.keys(interfaces)) {
    for (const info of interfaces[name] || []) {
      if (info.family !== 'IPv4' || info.internal) continue;
      own.add(info.address);
      const parts = String(info.address).split('.');
      if (parts.length === 4) prefixes.add(parts.slice(0, 3).join('.'));
    }
  }
  const hosts = [];
  for (const prefix of prefixes) {
    for (let last = 1; last <= 254; last++) {
      const address = prefix + '.' + last;
      if (!own.has(address)) hosts.push(address);
    }
  }
  return hosts;
}

function probeRelay(host, port, timeout = 500) {
  return new Promise((resolve) => {
    const request = http.get(
      { host, port, path: '/api/health', timeout, headers: { Connection: 'close' } },
      (response) => {
        let body = '';
        response.setEncoding('utf8');
        response.on('data', (chunk) => {
          body += chunk;
          if (body.length > 200000) request.destroy();
        });
        response.on('end', () => {
          try {
            const data = JSON.parse(body);
            if (!data || !data.ok) return resolve(null);
            resolve({
              host,
              port,
              deviceCode: String(data.deviceCode || ''),
              invoices: Number(data.invoices) || 0,
              rev: Number(data.rev) || 0,
              addresses: Array.isArray(data.addresses) ? data.addresses : []
            });
          } catch (error) { resolve(null); }
        });
      }
    );
    request.on('timeout', () => { request.destroy(); resolve(null); });
    request.on('error', () => resolve(null));
  });
}

async function discoverRelays() {
  const own = new Set((getSyncConfig().addresses || []).map((entry) => entry.address));
  const hosts = lanSubnetHosts().filter((address) => !own.has(address));
  const found = [];
  const queue = hosts.slice();
  const workers = new Array(48).fill(null).map(async () => {
    while (queue.length) {
      const host = queue.shift();
      const result = await probeRelay(host, 3210);
      if (result) found.push(result);
    }
  });
  await Promise.all(workers);
  found.sort((a, b) => a.host.localeCompare(b.host));
  return { ok: true, scan: hosts.length, relayPort: 3210, found };
}

const FIREWALL_RULE_NAME = 'KashOff POS Sync';

function runPowerShellText(script, timeoutMs = 15000) {
  return new Promise((resolve) => {
    const encoded = Buffer.from(script, 'utf16le').toString('base64');
    execFile('powershell.exe', ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-EncodedCommand', encoded], { timeout: timeoutMs, windowsHide: true }, (error, stdout, stderr) => {
      const code = error && typeof error.code === 'number' ? error.code : (error ? -1 : 0);
      resolve({ ok: !error, code, output: String(stdout || '').trim(), errorOut: String(stderr || '').trim() });
    });
  });
}

async function getFirewallStatus() {
  const port = Number(getSyncConfig().port) || 3210;
  if (process.platform !== 'win32') return { ok: true, supported: false, ruleOk: false, port, ruleName: FIREWALL_RULE_NAME };
  const script = [
    `$name = '${FIREWALL_RULE_NAME}'`,
    `$port = '${port}'`,
    '$rule = Get-NetFirewallRule -DisplayName $name -ErrorAction SilentlyContinue | Select-Object -First 1',
    "if (-not $rule) { 'RULE_MISSING'; exit 0 }",
    '$pf = $rule | Get-NetFirewallPortFilter',
    "$ports = @($pf.LocalPort | ForEach-Object { [string]$_ })",
    "if (($rule.Enabled -ne 'False') -and ($rule.Direction -eq 'Inbound') -and ($rule.Action -eq 'Allow') -and ($pf.Protocol -eq 'TCP') -and (($ports -contains $port) -or ($ports -contains 'Any'))) { 'RULE_OK' } else { 'RULE_MISSING' }"
  ].join('\r\n');
  const result = await runPowerShellText(script, 12000);
  return { ok: true, supported: true, ruleOk: /RULE_OK/.test(result.output), port, ruleName: FIREWALL_RULE_NAME, error: result.ok ? '' : result.errorOut };
}

async function openFirewallPort() {
  const port = Number(getSyncConfig().port) || 3210;
  if (process.platform !== 'win32') return { ok: false, supported: false, port, error: 'فتح المنفذ متاح على ويندوز بس.' };
  const scriptFile = path.join(os.tmpdir(), 'kashoff-firewall.ps1');
  const inner = [
    "$ErrorActionPreference = 'Continue'",
    `$name = '${FIREWALL_RULE_NAME}'`,
    `$port = '${port}'`,
    'netsh advfirewall firewall delete rule name="$name" | Out-Null',
    'netsh advfirewall firewall add rule name="$name" dir=in action=allow protocol=TCP localport=$port profile=any remoteip=LocalSubnet enable=yes | Out-Null',
    'exit $LASTEXITCODE'
  ].join('\r\n');
  try {
    await fs.writeFile(scriptFile, inner, 'utf8');
  } catch (error) {
    return { ok: false, supported: true, port, error: String(error && error.message || error) };
  }
  const escapedFile = scriptFile.replace(/'/g, "''");
  const outer = [
    `$p = Start-Process -FilePath 'powershell.exe' -ArgumentList @('-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File','${escapedFile}') -Verb RunAs -Wait -PassThru -WindowStyle Hidden`,
    'if ($p) { exit $p.ExitCode } else { exit 1 }'
  ].join('\r\n');
  const result = await runPowerShellText(outer, 120000);
  const status = await getFirewallStatus();
  if (status.ruleOk) return { ok: true, supported: true, port, status };
  const denied = !result.ok;
  return {
    ok: false,
    supported: true,
    port,
    status,
    error: denied ? 'ملقيتش موافقة صلاحيات ويندوز — وافق على سؤال المستخدم (نعم) ونجرب تاني.' : 'المنفذ لسه مقفول — افتحه يدويًا من جدار ويندوز.'
  };
}

ipcMain.handle('firewall:status', async () => {
  try {
    return await getFirewallStatus();
  } catch (error) {
    return { ok: false, supported: process.platform === 'win32', ruleOk: false, port: 3210, error: String(error && error.message || error) };
  }
});

ipcMain.handle('firewall:open', async () => {
  try {
    return await openFirewallPort();
  } catch (error) {
    return { ok: false, supported: process.platform === 'win32', error: String(error && error.message || error) };
  }
});

ipcMain.handle('sync:discover', () => discoverRelays());
ipcMain.handle('sync:apply', async (_event, patch) => {
  try {
    const result = await applySyncConfig(patch || {});
    if (result && result.ok && result.config && result.config.role === 'relay') {
      getFirewallStatus().then((status) => {
        if (status && status.supported && !status.ruleOk) console.log('sync: Windows Firewall rule for port ' + status.port + ' is missing — clients may be blocked');
      }).catch(() => {  });
    }
    return result;
  } catch (error) {
    return { ok: false, error: String(error && error.message || error) };
  }
});

ipcMain.handle('database:read', async () => {
  try {
    return await readDatabaseDirectory();
  } catch (error) {
    throw new Error(`تعذر قراءة ملف البيانات: ${error.message}`);
  }
});

ipcMain.handle('database:write', async (_event, input) => {
  let payload = input;
  if (typeof input === 'string') {
    if (input.length > 500 * 1024 * 1024) throw new Error('بيانات JSON غير صالحة أو أكبر من الحد المسموح.');
    const legacySnapshot = JSON.parse(input);
    if (!legacySnapshot || typeof legacySnapshot !== 'object' || !Array.isArray(legacySnapshot.invoices)) {
      throw new Error('ملف البيانات لا يحتوي على قائمة الفواتير المطلوبة.');
    }
    const core = { ...legacySnapshot };
    delete core.invoices;
    payload = { core, changedInvoices: legacySnapshot.invoices, deletedInvoiceNos: [], fullSync: true };
  }
  if (!payload || typeof payload !== 'object' || !payload.core || typeof payload.core !== 'object' ||
      !Array.isArray(payload.changedInvoices) || !Array.isArray(payload.deletedInvoiceNos) ||
      (payload.core.invoices !== undefined)) {
    throw new Error('بيانات الحفظ اليومية غير صالحة.');
  }
  return writePartitionedDatabase(payload);
});

ipcMain.handle('database:open-folder', async () => {
  const file = dataIndexFile();
  await fs.mkdir(path.dirname(file), { recursive: true });
  shell.showItemInFolder(file);
  return { path: file };
});

ipcMain.handle('database:choose-folder', async () => {
  const result = await dialog.showOpenDialog(mainWindow, {
    title: 'اختيار مكان حفظ بيانات النظام',
    buttonLabel: 'اختيار هذا المجلد',
    properties: ['openDirectory', 'createDirectory']
  });
  if (result.canceled || !result.filePaths[0]) return { canceled: true, path: dataIndexFile() };

  const selectedDirectory = path.resolve(result.filePaths[0]);
  const currentDirectory = configuredDataDirectory || defaultDataDirectory();
  const targetFile = dataIndexFile(selectedDirectory);
  if (path.resolve(currentDirectory).toLowerCase() === selectedDirectory.toLowerCase()) {
    return { success: true, path: targetFile };
  }

  await fs.mkdir(selectedDirectory, { recursive: true });
  try {
    await fs.access(targetFile);
    return { success: false, conflict: true, error: 'المجلد المختار يحتوي بالفعل على ملفات بيانات للنظام. اختر مجلداً فارغاً حتى لا يتم استبدال بيانات موجودة.' };
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  try {
    await fs.access(path.join(selectedDirectory, 'pos_data_latest.json'));
    return { success: false, conflict: true, error: 'المجلد المختار يحتوي بالفعل على ملف بيانات قديم. اختر مجلداً فارغاً حتى لا يتم استبداله.' };
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  try {
    await fs.access(dailyInvoiceDirectory(selectedDirectory));
    return { success: false, conflict: true, error: 'المجلد المختار يحتوي بالفعل على مجلد فواتير يومية. اختر مجلداً فارغاً حتى لا يتم استبدال بيانات موجودة.' };
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }

  try {
    const sourceData = await readDatabaseDirectory(currentDirectory);
    if (sourceData.exists && sourceData.data) {
      const core = { ...sourceData.data };
      const invoices = Array.isArray(core.invoices) ? core.invoices : [];
      delete core.invoices;
      await writePartitionedDatabase({ core, changedInvoices: invoices, deletedInvoiceNos: [], fullSync: true }, selectedDirectory);
    }
  } catch (error) {
    throw new Error(`تعذر نسخ بيانات النظام إلى المجلد الجديد: ${error.message}`);
  }

  try {
    await saveDataLocation(selectedDirectory);
  } catch (error) {
    throw new Error(`تعذر حفظ مكان البيانات الجديد: ${error.message}`);
  }

  configuredDataDirectory = selectedDirectory;
  return { success: true, path: targetFile };
});

ipcMain.handle('printers:list', async (event) => {
  const win = BrowserWindow.fromWebContents(event.sender);
  const printers = await win.webContents.getPrintersAsync();
  let details = {};
  try {
    details = await getWindowsPrinterDetails();
  } catch (err) {
    console.warn('Could not query Windows printer details:', err);
  }
  return printers.map((p) => {
    const d = details[p.name] || {};
    return {
      name: p.name,
      displayName: p.displayName || p.name,
      isDefault: Boolean(p.isDefault),
      paperName: d.paperName || '',
      printableWidthMm: d.printableWidthMm || inferPrintableWidthMm(p.name),
      paperWidthMm: d.paperWidthMm || inferPaperWidthMm(p.name)
    };
  });
});

ipcMain.handle('printer:print', (_event, options = {}) => enqueueReceiptPrint(options, process.env.KASHOFF_SIMULATE_PRINT === '1'));
ipcMain.handle('printer:simulate', (_event, options = {}) => enqueueReceiptPrint(options, true));

if (process.env.KASHOFF_TEST_LIBRARY !== '1') {
  app.whenReady().then(async () => {
    app.setAppUserModelId('com.kashoff.pos');
    await loadDataLocation();
    await startSyncHub(app.getPath('userData'));
    createWindow();
    createPrintWindow().catch((error) => console.error('Could not warm up receipt printer window:', error));
    app.on('activate', () => { if (BrowserWindow.getAllWindows().length === 0) createWindow(); });
  });

  app.on('window-all-closed', () => { if (process.platform !== 'darwin') app.quit(); });
  app.on('will-quit', () => { if (drawerWorker) { try { drawerWorker.kill(); } catch (error) {  } drawerWorker = null; drawerWorkerReady = null; } });
}

if (process.env.KASHOFF_TEST_LIBRARY === '1') module.exports = { enqueueReceiptPrint, renderReceiptInPrintWindow, getPrintMargins, readDatabaseDirectory, writePartitionedDatabase };
