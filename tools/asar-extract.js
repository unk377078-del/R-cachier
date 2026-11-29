// Extract an Electron .asar archive to a directory (no dependencies).
const fs = require('fs');
const path = require('path');

const asarPath = process.argv[2];
const outDir = process.argv[3];
const buf = fs.readFileSync(asarPath);
const start = buf.indexOf('{"files"');
if (start < 0) throw new Error('not an asar archive');
let depth = 0, inStr = false, esc = false, end = -1;
for (let i = start; i < buf.length; i++) {
  const c = buf[i];
  if (inStr) {
    if (esc) esc = false;
    else if (c === 92) esc = true;
    else if (c === 34) inStr = false;
    continue;
  }
  if (c === 34) inStr = true;
  else if (c === 123) depth++;
  else if (c === 125) { depth--; if (depth === 0) { end = i + 1; break; } }
}
const header = JSON.parse(buf.slice(start, end).toString('utf8'));
const baseOffset = end + ((4 - (end % 4)) % 4);

function walk(node, rel) {
  for (const [name, info] of Object.entries(node.files || {})) {
    const p = path.join(rel, name);
    if (info.files) {
      fs.mkdirSync(path.join(outDir, p), { recursive: true });
      walk(info, p);
    } else if (info.offset !== undefined) {
      const dest = path.join(outDir, p);
      fs.mkdirSync(path.dirname(dest), { recursive: true });
      const off = baseOffset + parseInt(info.offset, 10);
      fs.writeFileSync(dest, buf.slice(off, off + info.size));
    }
  }
}
fs.mkdirSync(outDir, { recursive: true });
walk(header, '');
console.log('extracted -> ' + outDir);
