const fs = require('node:fs');
const vm = require('node:vm');

const html = fs.readFileSync('index.html', 'utf8');
const scriptTags = /<script\b([^>]*)>([\s\S]*?)<\/script\s*>/gi;
let match;
let checked = 0;

while ((match = scriptTags.exec(html))) {
  if (/\bsrc\s*=/.test(match[1]) || !match[2].trim()) continue;
  checked += 1;
  new vm.Script(match[2], { filename: `index.html:inline-${checked}` });
}

console.log(`Parsed ${checked} inline script block(s).`);
