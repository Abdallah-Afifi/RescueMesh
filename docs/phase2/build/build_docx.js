// Markdown (a small, fixed subset) -> DOCX for the RescueMesh report.
// Usage: node build_docx.js input.md output.docx
const fs = require('fs');
const path = require('path');
const {
  Document, Packer, Paragraph, TextRun, HeadingLevel, AlignmentType, Table, TableRow, TableCell,
  WidthType, ShadingType, BorderStyle, ImageRun, ExternalHyperlink, PageBreak, Header,
  LevelFormat, PageNumber, TableLayoutType,
} = require('docx');

const [, , inPath, outPath] = process.argv;
if (!inPath || !outPath) { console.error('usage: node build_docx.js in.md out.docx'); process.exit(2); }
const baseDir = path.dirname(path.resolve(inPath));
const lines = fs.readFileSync(inPath, 'utf8').replace(/\r\n/g, '\n').split('\n');

const FONT = 'Times New Roman';
const MONO = 'Courier New';
const BODY = 24;      // half-points (12pt)
const SMALL = 21;     // 10.5pt
const TABLE_W = 9360; // 6.5in in DXA

// ---------- inline formatting ----------
// Tokens: **bold**, *italic*, `code`, [text](url). Nested bold/italic with code inside handled.
function inline(text, base = {}) {
  const out = [];
  let i = 0;
  let buf = '';
  const flush = (st) => { if (buf) { out.push(run(buf, st)); buf = ''; } };
  const st = { bold: !!base.bold, italics: !!base.italics, size: base.size || BODY };
  function run(t, s) {
    return new TextRun({ text: t, bold: s.bold, italics: s.italics, font: FONT, size: s.size });
  }
  while (i < text.length) {
    const c = text[i];
    if (c === '\\' && i + 1 < text.length && '*`[]_\\|'.includes(text[i + 1])) { buf += text[i + 1]; i += 2; continue; }
    if (c === '`') {
      const j = text.indexOf('`', i + 1);
      if (j > i) {
        flush(st);
        const sz = Math.max(16, (st.size || BODY) - 4);
        out.push(new TextRun({ text: text.slice(i + 1, j), font: MONO, size: sz, bold: st.bold, italics: st.italics }));
        i = j + 1; continue;
      }
    }
    if (c === '*' && text[i + 1] === '*') {
      flush(st); st.bold = !st.bold; i += 2; continue;
    }
    if (c === '*' && (st.italics || (text[i + 1] !== ' ' && /\S/.test(text[i + 1] || '')))) {
      // italic toggle: only if a closing * exists (when opening)
      if (st.italics || text.indexOf('*', i + 1) > i) { flush(st); st.italics = !st.italics; i += 1; continue; }
    }
    if (c === '[') {
      const m = /^\[([^\]]+)\]\(([^)\s]+)\)/.exec(text.slice(i));
      if (m) {
        flush(st);
        out.push(new ExternalHyperlink({
          link: m[2],
          children: [new TextRun({ text: m[1], style: 'Hyperlink', font: FONT, size: st.size, color: '0563C1', underline: {} })],
        }));
        i += m[0].length; continue;
      }
    }
    buf += c; i += 1;
  }
  flush(st);
  return out;
}

// ---------- numbering ----------
const numberingConfigs = [];
let listCounter = 0;
function newList(kind) {
  const ref = `list${listCounter++}`;
  const levels = [0, 1, 2].map((lvl) => ({
    level: lvl,
    format: kind === 'ol' && lvl === 0 ? LevelFormat.DECIMAL : (kind === 'ol' && lvl === 1 ? LevelFormat.LOWER_LETTER : LevelFormat.BULLET),
    text: kind === 'ol' && lvl === 0 ? '%1.' : (kind === 'ol' && lvl === 1 ? '%2)' : ['•', '–', '◦'][lvl]),
    alignment: AlignmentType.LEFT,
    style: { paragraph: { indent: { left: 360 + 360 * lvl, hanging: 360 } }, run: { font: FONT } },
  }));
  numberingConfigs.push({ reference: ref, levels });
  return ref;
}

// ---------- images ----------
function pngSize(buf) {
  if (buf.readUInt32BE(0) === 0x89504e47) return { w: buf.readUInt32BE(16), h: buf.readUInt32BE(20) };
  // JPEG: scan for SOF
  let i = 2;
  while (i < buf.length) {
    if (buf[i] !== 0xff) { i++; continue; }
    const marker = buf[i + 1];
    const len = buf.readUInt16BE(i + 2);
    if (marker >= 0xc0 && marker <= 0xc3) return { h: buf.readUInt16BE(i + 5), w: buf.readUInt16BE(i + 7) };
    i += 2 + len;
  }
  throw new Error('unknown image size');
}

// ---------- build ----------
const children = [];
let firstH1Seen = false;
let i = 0;

function para(runs, opts = {}) {
  return new Paragraph({ children: runs, spacing: { after: 120, line: 276 }, ...opts });
}

function caption(text) {
  return new Paragraph({
    children: inline(text, { italics: true, size: SMALL }),
    alignment: AlignmentType.CENTER,
    spacing: { before: 60, after: 200 },
  });
}

function parseTableRow(line) {
  let s = line.trim();
  if (s.startsWith('|')) s = s.slice(1);
  if (s.endsWith('|') && !s.endsWith('\\|')) s = s.slice(0, -1);
  const cells = [];
  let cur = '';
  for (let k = 0; k < s.length; k++) {
    if (s[k] === '\\' && s[k + 1] === '|') { cur += '|'; k++; continue; }
    if (s[k] === '|') { cells.push(cur.trim()); cur = ''; continue; }
    cur += s[k];
  }
  cells.push(cur.trim());
  return cells;
}

const plainLen = (t) => t.replace(/\*\*|`|\*/g, '').replace(/\[([^\]]+)\]\([^)]+\)/g, '$1').length;

function buildTable(rows) {
  const n = rows[0].length;
  const lens = new Array(n).fill(1);
  const wordMax = new Array(n).fill(1);
  rows.forEach((r) => r.forEach((c, k) => {
    const words = c.split(/[\s/]+/).map(plainLen);
    lens[k] = Math.max(lens[k], Math.min(plainLen(c), 60));
    wordMax[k] = Math.max(wordMax[k], ...words);
  }));
  // every column at least as wide as its longest word (no mid-word breaks)
  let minW = wordMax.map((w) => Math.min(0.4 * TABLE_W, w * 118 + 220));
  let sumMin = minW.reduce((a, b) => a + b, 0);
  let dxa;
  if (sumMin >= TABLE_W) {
    dxa = minW.map((w) => Math.floor((w / sumMin) * TABLE_W));
  } else {
    const extra = TABLE_W - sumMin;
    const want = lens.map((l, k) => Math.max(0, l * 118 + 220 - minW[k]));
    const sw = want.reduce((a, b) => a + b, 0) || 1;
    dxa = minW.map((w, k) => Math.floor(w + (want[k] / sw) * extra));
  }
  dxa[dxa.length - 1] += TABLE_W - dxa.reduce((a, b) => a + b, 0);
  const border = { style: BorderStyle.SINGLE, size: 4, color: '999999' };
  const borders = { top: border, bottom: border, left: border, right: border };
  const trs = rows.map((r, ri) => new TableRow({
    tableHeader: ri === 0,
    cantSplit: true,
    children: r.map((c, k) => new TableCell({
      width: { size: dxa[k], type: WidthType.DXA },
      borders,
      margins: { top: 60, bottom: 60, left: 100, right: 100 },
      shading: ri === 0 ? { type: ShadingType.CLEAR, fill: 'D9D9D9', color: 'auto' } : undefined,
      children: [new Paragraph({ children: inline(c, { bold: ri === 0, size: SMALL }), spacing: { after: 0, line: 252 } })],
    })),
  }));
  return new Table({ rows: trs, width: { size: TABLE_W, type: WidthType.DXA }, columnWidths: dxa, layout: TableLayoutType.FIXED });
}

function listLine(l) {
  const m = /^(\s*)([-*]|\d+\.)\s+(.*)$/.exec(l);
  if (!m) return null;
  return { indent: m[1].length, kind: /\d/.test(m[2]) ? 'ol' : 'ul', text: m[3], markerEnd: m[1].length + m[2].length + 1 };
}

while (i < lines.length) {
  const line = lines[i];
  const t = line.trim();

  if (t === '<!-- titlepage -->') {
    const block = [];
    i++;
    while (i < lines.length && lines[i].trim() !== '<!-- /titlepage -->') { if (lines[i].trim()) block.push(lines[i].trim()); i++; }
    i++;
    block.forEach((b, k) => {
      const isTitle = k === 0;
      const isLast = k === block.length - 1;
      children.push(new Paragraph({
        alignment: AlignmentType.CENTER,
        spacing: { before: isTitle ? 3600 : (isLast ? 480 : 200), after: isTitle ? 600 : 80 },
        children: inline(b, { bold: !isLast, size: isTitle ? 44 : (isLast ? 26 : 26) }),
      }));
    });
    children.push(new Paragraph({ children: [new PageBreak()] }));
    continue;
  }
  if (t === '<!-- pagebreak -->') { children.push(new Paragraph({ children: [new PageBreak()] })); i++; continue; }
  if (/^<!--.*-->$/.test(t)) { i++; continue; }
  if (t === '') { i++; continue; }

  // headings
  const h = /^(#{1,4})\s+(.*)$/.exec(t);
  if (h) {
    const lvl = h[1].length;
    const heading = [HeadingLevel.HEADING_1, HeadingLevel.HEADING_2, HeadingLevel.HEADING_3, HeadingLevel.HEADING_4][lvl - 1];
    const hsz = [40, 30, 26, 24][lvl - 1];
    const opts = {
      heading,
      children: inline(h[2], { bold: true, italics: lvl === 4, size: hsz }),
      spacing: { before: [240, 300, 240, 200][lvl - 1], after: [200, 120, 100, 80][lvl - 1] },
      keepNext: true,
      keepLines: true,
    };
    if (lvl === 1) {
      if (firstH1Seen) opts.pageBreakBefore = true;
      firstH1Seen = true;
    }
    children.push(new Paragraph(opts));
    i++; continue;
  }

  // code block
  if (t.startsWith('```')) {
    i++;
    const code = [];
    while (i < lines.length && !lines[i].trim().startsWith('```')) { code.push(lines[i]); i++; }
    i++;
    code.forEach((c, k) => children.push(new Paragraph({
      children: [new TextRun({ text: c.replace(/ /g, ' ') || ' ', font: MONO, size: 18 })],
      shading: { type: ShadingType.CLEAR, fill: 'F2F2F2', color: 'auto' },
      spacing: { before: k === 0 ? 120 : 0, after: k === code.length - 1 ? 160 : 0, line: 240 },
      keepLines: true,
      keepNext: k < code.length - 1,
    })));
    continue;
  }

  // image
  const im = /^!\[(.*)\]\(([^)]+)\)$/.exec(t);
  if (im) {
    const p = path.resolve(baseDir, im[2]);
    const buf = fs.readFileSync(p);
    const { w, h: hh } = pngSize(buf);
    const maxW = 624, maxH = 700; // points-ish px at 96 dpi: 6.5in = 624px, ~7.3in
    let sw = maxW, sh = Math.round((hh / w) * maxW);
    if (sh > maxH) { sh = maxH; sw = Math.round((w / hh) * maxH); }
    children.push(new Paragraph({
      alignment: AlignmentType.CENTER,
      keepNext: true,
      spacing: { before: 120, after: 0 },
      children: [new ImageRun({ type: /\.jpe?g$/i.test(p) ? 'jpg' : 'png', data: buf, transformation: { width: sw, height: sh } })],
    }));
    if (im[1]) children.push(caption(im[1]));
    i++; continue;
  }

  // table
  if (t.startsWith('|') && i + 1 < lines.length && /^\s*\|?\s*:?-{2,}/.test(lines[i + 1])) {
    const rows = [parseTableRow(t)];
    i += 2;
    while (i < lines.length && lines[i].trim().startsWith('|')) { rows.push(parseTableRow(lines[i])); i++; }
    const n = rows[0].length;
    rows.forEach((r) => { while (r.length < n) r.push(''); r.length = n; });
    children.push(buildTable(rows));
    // caption?
    let j = i;
    while (j < lines.length && lines[j].trim() === '') j++;
    if (j < lines.length && /^Table:\s*/.test(lines[j].trim())) {
      children.push(new Paragraph({
        children: inline(lines[j].trim().replace(/^Table:\s*/, ''), { italics: true, size: SMALL }),
        spacing: { before: 80, after: 200 },
      }));
      i = j + 1;
    } else {
      children.push(new Paragraph({ children: [], spacing: { after: 80 } }));
    }
    continue;
  }

  // lists
  const li = listLine(line);
  if (li) {
    // stack of {indent, markerEnd, kind, ref}
    const stack = [];
    const refs = {};
    let topKind = li.kind;
    const topRef = newList(li.kind);
    let items = []; // {level, kind, ref, text}
    while (i < lines.length) {
      const l = lines[i];
      if (l.trim() === '') {
        // blank line: list continues if next non-blank is a list line or an indented continuation
        let j = i + 1;
        while (j < lines.length && lines[j].trim() === '') j++;
        if (j < lines.length && (listLine(lines[j]) && (listLine(lines[j]).indent > 0 || listLine(lines[j]).kind === topKind))) { i = j; continue; }
        if (j < lines.length && stack.length && /^\s+\S/.test(lines[j]) && !listLine(lines[j]) && lines[j].search(/\S/) >= stack[0].markerEnd) {
          // indented paragraph inside an item: treat as continuation paragraph
          i = j;
          const ind = lines[i].search(/\S/);
          let txt = [];
          while (i < lines.length && lines[i].trim() !== '' && !listLine(lines[i])) { txt.push(lines[i].trim()); i++; }
          // attach to deepest item whose markerEnd <= ind
          let lvl = 0;
          for (let s = stack.length - 1; s >= 0; s--) if (stack[s].markerEnd <= ind) { lvl = s; break; }
          items.push({ level: lvl, cont: true, text: txt.join(' ') });
          continue;
        }
        break;
      }
      const m = listLine(l);
      if (m) {
        while (stack.length && m.indent < stack[stack.length - 1].markerEnd && m.indent <= stack[stack.length - 1].indent) stack.pop();
        if (!stack.length || m.indent >= stack[stack.length - 1].markerEnd) {
          if (stack.length && m.indent < stack[stack.length - 1].markerEnd) { /* sibling */ }
        }
        // determine level
        let lvl;
        if (!stack.length) { lvl = 0; stack.push({ indent: m.indent, markerEnd: m.markerEnd, kind: m.kind }); }
        else if (m.indent >= stack[stack.length - 1].markerEnd) {
          lvl = Math.min(stack.length, 2);
          if (stack.length < 3) stack.push({ indent: m.indent, markerEnd: m.markerEnd, kind: m.kind });
        } else {
          // sibling of top
          stack[stack.length - 1] = { indent: m.indent, markerEnd: m.markerEnd, kind: m.kind };
          lvl = stack.length - 1;
        }
        if (lvl === 0 && m.kind !== topKind) break; // a different list type at top: new list
        items.push({ level: lvl, kind: m.kind, text: m.text });
        i++;
        continue;
      }
      // continuation line (no marker)
      if (/^\s+\S/.test(l) && items.length) { items[items.length - 1].text += ' ' + l.trim(); i++; continue; }
      break;
    }
    // emit: nested numbered sublists get their own ref per parent run
    let subRefs = {};
    let lastLevel = 0;
    items.forEach((it) => {
      if (it.cont) {
        children.push(new Paragraph({
          children: inline(it.text),
          indent: { left: 360 + 360 * it.level },
          spacing: { after: 80, line: 276 },
        }));
        return;
      }
      let ref = topRef;
      if (it.level > 0) {
        if (it.level > lastLevel || !subRefs[it.level] || subRefs[it.level].kind !== it.kind) {
          subRefs[it.level] = { ref: newList(it.kind), kind: it.kind };
        }
        ref = subRefs[it.level].ref;
      } else {
        subRefs = {};
      }
      lastLevel = it.level;
      children.push(new Paragraph({
        numbering: { reference: ref, level: it.level },
        children: inline(it.text),
        spacing: { after: 60, line: 264 },
      }));
    });
    children.push(new Paragraph({ children: [], spacing: { after: 40 } }));
    continue;
  }

  // paragraph
  const buf = [t];
  i++;
  while (i < lines.length) {
    const n = lines[i];
    const nt = n.trim();
    if (nt === '' || /^#{1,4}\s/.test(nt) || nt.startsWith('```') || nt.startsWith('|') || /^!\[/.test(nt) || /^<!--/.test(nt) || listLine(n)) break;
    buf.push(nt); i++;
  }
  children.push(para(inline(buf.join(' '))));
}

const headingStyle = (id, name, size, extra = {}) => ({
  id, name, basedOn: 'Normal', next: 'Normal', quickFormat: true,
  run: { font: FONT, size, bold: true, color: '000000', ...(extra.run || {}) },
  paragraph: { spacing: { before: extra.before || 240, after: extra.after || 120 }, keepNext: true, keepLines: true, outlineLevel: extra.outline },
});

const doc = new Document({
  creator: 'Group 104',
  title: 'RescueMesh Phase 2 Technical Report',
  styles: {
    default: {
      document: { run: { font: FONT, size: BODY } },
      heading1: { run: { font: FONT, size: 40, bold: true, color: '000000' }, paragraph: { spacing: { before: 240, after: 200 }, keepNext: true } },
      heading2: { run: { font: FONT, size: 30, bold: true, color: '000000' }, paragraph: { spacing: { before: 300, after: 120 }, keepNext: true } },
      heading3: { run: { font: FONT, size: 26, bold: true, color: '000000' }, paragraph: { spacing: { before: 240, after: 100 }, keepNext: true } },
      heading4: { run: { font: FONT, size: 24, bold: true, italics: true, color: '000000' }, paragraph: { spacing: { before: 200, after: 80 }, keepNext: true } },
    },
  },
  numbering: { config: numberingConfigs },
  sections: [{
    properties: {
      titlePage: true,
      page: { size: { width: 12240, height: 15840 }, margin: { top: 1440, bottom: 1440, left: 1440, right: 1440 } },
    },
    headers: {
      first: new Header({ children: [new Paragraph({ children: [] })] }),
      default: new Header({
        children: [new Paragraph({
          alignment: AlignmentType.RIGHT,
          children: [new TextRun({ children: [PageNumber.CURRENT], font: FONT, size: 22 })],
        })],
      }),
    },
    children,
  }],
});

Packer.toBuffer(doc).then((b) => { fs.writeFileSync(outPath, b); console.log(`wrote ${outPath} (${children.length} blocks)`); });
