// Pack a directory into an Electron .asar archive (no dependencies).
const fs = require('fs');
const path = require('path');

const srcDir = process.argv[2];
const outFile = process.argv[3];

const entries = [];
const root = { files: {} };

function walk(dir, meta, rel) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const abs = path.join(dir, entry.name);
    const relPath = rel ? rel + '/' + entry.name : entry.name;
    if (entry.name === '.gitignore') continue;
    if (entry.isDirectory()) {
      meta[entry.name] = { files: {} };
      walk(abs, meta[entry.name].files, relPath);
    } else if (entry.isFile()) {
      entries.push({ abs, rel: relPath });
    }
  }
}
walk(srcDir, root.files, '');

const contents = [];
let offset = 0;
for (const entry of entries) {
  const data = fs.readFileSync(entry.abs);
  const parts = entry.rel.split('/');
  let node = root.files;
  for (let i = 0; i < parts.length - 1; i++) node = node[parts[i]].files;
  node[parts[parts.length - 1]] = { size: data.length, offset: String(offset) };
  contents.push(data);
  offset += data.length;
}

const json = Buffer.from(JSON.stringify({ files: root.files }), 'utf8');
// chrome-pickle: payload = uint32 stringLength + string + zero padding to 4 bytes.
const bodySize = 4 + json.length;
const payloadSize = bodySize + ((4 - (bodySize % 4)) % 4);
const headerBuf = Buffer.alloc(4 + payloadSize);
headerBuf.writeUInt32LE(payloadSize, 0);
headerBuf.writeUInt32LE(json.length, 4);
json.copy(headerBuf, 8);

const sizeBuf = Buffer.alloc(8);
sizeBuf.writeUInt32LE(4, 0);
sizeBuf.writeUInt32LE(headerBuf.length, 4);

fs.writeFileSync(outFile, Buffer.concat([sizeBuf, headerBuf, ...contents]));
console.log('packed ' + entries.length + ' files -> ' + outFile + ' (' + fs.statSync(outFile).size + ' bytes)');
