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

/**
 * A minimal stand-in for a Docs equation element: records the attributes
 * set on it and exposes its children like the real classes do.
 */
function fakePart(type, children = [], { failSet = false } = {}) {
  const part = {
    type,
    set: null,
    getType: () => type,
    setAttributes(attrs) {
      if (failSet) throw new Error('not supported');
      part.set = attrs;
      return part;
    },
  };
  for (const as of ['asEquation', 'asEquationFunction', 'asEquationSymbol', 'asText']) {
    part[as] = () => part;
  }
  if (type !== 'EQUATION_SYMBOL') {
    part.getNumChildren = () => children.length;
    part.getChild = (i) => children[i];
  }
  return part;
}

function withDocumentApp(fn) {
  gs.DocumentApp = {
    ElementType: {
      EQUATION: 'EQUATION', EQUATION_FUNCTION: 'EQUATION_FUNCTION',
      EQUATION_SYMBOL: 'EQUATION_SYMBOL', TEXT: 'TEXT',
      EQUATION_FUNCTION_ARGUMENT_SEPARATOR: 'EQUATION_FUNCTION_ARGUMENT_SEPARATOR',
    },
    Attribute: { FONT_SIZE: 'FONT_SIZE' },
  };
  try {
    return fn();
  } finally {
    delete gs.DocumentApp;
  }
}

test('setEquationFontSize_ sets 36pt on every part of a nested equation', () => {
  // x = (a + b) / 2, with the fraction as a function holding text and a symbol.
  const symbol = fakePart('EQUATION_SYMBOL');
  const numerator = fakePart('TEXT');
  const separator = fakePart('EQUATION_FUNCTION_ARGUMENT_SEPARATOR');
  const fraction = fakePart('EQUATION_FUNCTION', [numerator, separator, symbol]);
  const lead = fakePart('TEXT');
  const equation = fakePart('EQUATION', [lead, fraction]);

  const ok = withDocumentApp(() => gs.setEquationFontSize_(equation));

  assert.equal(ok, true);
  for (const part of [equation, lead, fraction, numerator, symbol]) {
    assert.deepEqual(plain(part.set), { FONT_SIZE: 36 }, part.type);
  }
  assert.equal(separator.set, null);
});

test('setEquationFontSize_ reports a part it could not set, and carries on', () => {
  const stubborn = fakePart('EQUATION_SYMBOL', [], { failSet: true });
  const after = fakePart('TEXT');
  const equation = fakePart('EQUATION', [stubborn, after]);

  const ok = withDocumentApp(() => gs.setEquationFontSize_(equation));

  assert.equal(ok, false);
  assert.deepEqual(plain(after.set), { FONT_SIZE: 36 });
});

test('fitWithin_ limits tall images by the page height', () => {
  const size = plain(gs.fitWithin_(100, 400, 700, 1000));
  assert.deepEqual(size, { width: 250, height: 1000 });
});
