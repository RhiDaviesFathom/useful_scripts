// Tests for the pure helpers in Code.gs. Run with:
//   node --test apps_script/large_print_docs/Code.test.js
// Code.gs is loaded into a sandbox; helpers that call Apps Script services
// are not exercised here.

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const gs = {};
vm.createContext(gs);
vm.runInContext(fs.readFileSync(path.join(__dirname, 'Code.gs'), 'utf8'), gs);

// Values from the sandbox have its own prototypes; compare them as plain data.
const plain = (value) => JSON.parse(JSON.stringify(value));

const para = (blank, extra = {}) => ({ blank, hasObjects: false, isLast: false, ...extra });

test('blankParagraphsToRemove_ removes blank lines between text', () => {
  const facts = [para(false), para(true), para(true), para(false, { isLast: true })];
  assert.deepEqual(plain(gs.blankParagraphsToRemove_(facts)), [1, 2]);
});

test('blankParagraphsToRemove_ keeps paragraphs holding images or page breaks', () => {
  const facts = [para(false), para(true, { hasObjects: true }), para(false, { isLast: true })];
  assert.deepEqual(plain(gs.blankParagraphsToRemove_(facts)), []);
});

test('blankParagraphsToRemove_ keeps the last paragraph, which Docs requires', () => {
  const facts = [para(false), para(true, { isLast: true })];
  assert.deepEqual(plain(gs.blankParagraphsToRemove_(facts)), []);
});

test('snippet_ quotes the first words and marks cut-off text', () => {
  assert.equal(gs.snippet_('  Quarterly results for the north region  ', 3), 'Quarterly results for…');
  assert.equal(gs.snippet_('Short heading', 6), 'Short heading');
});

test('isBlank_ treats whitespace and line breaks as blank', () => {
  assert.ok(gs.isBlank_(' \n\t\u000b'));
  assert.ok(!gs.isBlank_(' a '));
});

test('fitWithin_ scales an image up to the page width, keeping its shape', () => {
  // A4 with 0.5in margins: 523pt x 770pt usable, i.e. about 698 x 1027 px.
  const pixels = vm.runInContext('PIXELS_PER_POINT', gs);
  const size = plain(gs.fitWithin_(200, 100, 523.3 * pixels, 769.9 * pixels));
  assert.ok(Math.abs(size.width - 523.3 * pixels) < 1e-6);
  assert.ok(Math.abs(size.height - size.width / 2) < 1e-6);
});

test('fitWithin_ limits tall images by the page height', () => {
  const size = plain(gs.fitWithin_(100, 400, 700, 1000));
  assert.deepEqual(size, { width: 250, height: 1000 });
});
