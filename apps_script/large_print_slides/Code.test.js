// Tests for the pure helpers in Code.gs. Run with:
//   node --test apps_script/large_print_slides/Code.test.js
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

const PAGE_BOTTOM = 381; // 405pt-tall 16:9 slide minus a 24pt margin.
const GAP = 8;

/** A layout item that was not resized: original box == current box. */
function item(left, top, right, bottom, extra = {}) {
  return {
    left, top, right, bottom,
    origLeft: left, origTop: top, origRight: right, origBottom: bottom,
    isTitle: false, splittable: false, minHeight: 60,
    ...extra,
  };
}

/** An item whose box grew from `orig` to its current size. */
function grown(orig, current, extra = {}) {
  return {
    ...item(...current, extra),
    origLeft: orig[0], origTop: orig[1], origRight: orig[2], origBottom: orig[3],
  };
}

test('lineStarts_ wraps greedily at word boundaries', () => {
  assert.deepEqual(plain(gs.lineStarts_('', 10)), [0]);
  assert.deepEqual(plain(gs.lineStarts_('aaa bbb ccc', 7)), [0, 8]);
});

test('lineStarts_ honours soft breaks and hard-wraps long words', () => {
  assert.deepEqual(plain(gs.lineStarts_('aaa\u000bbbb', 20)), [0, 4]);
  assert.deepEqual(plain(gs.lineStarts_('abcdefghij', 4)), [0, 4, 8]);
  assert.deepEqual(plain(gs.lineStarts_('xx abcdefghij', 4)), [0, 3, 7, 11]);
});

test('wrapBreakOffset_ returns the start of the first line that does not fit', () => {
  assert.equal(gs.wrapBreakOffset_('aaa bbb ccc', 7, 1), 8);
  assert.equal(gs.wrapBreakOffset_('aaa bbb', 7, 1), -1);
});

test('countFitting_ counts leading paragraphs that fit', () => {
  assert.equal(gs.countFitting_([10, 10, 10], 25), 2);
  assert.equal(gs.countFitting_([30], 25), 0);
  assert.equal(gs.countFitting_([], 25), 0);
});

test('paragraphHeight_ includes the safety margin and paragraph spacing', () => {
  // Top-level consts aren't properties of the sandbox, so read them inside it.
  const factor = vm.runInContext('LINE_HEIGHT_EM * TEXT_HEIGHT_SAFETY', gs);
  const expected = 36 * factor + 4 + 6;
  assert.ok(Math.abs(gs.paragraphHeight_('hi', 30, 36, 100, 4, 6) - expected) < 1e-9);
});

/** Paragraph spans for a text, as Slides reports them (each ends in \n). */
function paragraphsOf(text) {
  const spans = [];
  let start = 0;
  for (let i = 0; i < text.length; i++) {
    if (text[i] === '\n') {
      spans.push({ start, end: i + 1, blank: text.slice(start, i).trim() === '' });
      start = i + 1;
    }
  }
  return spans;
}

/** Applies the deletions the way removeParagraphGaps_ does. */
function withoutGaps(text) {
  const ranges = plain(gs.blankParagraphDeletions_(paragraphsOf(text), text.length));
  return ranges.reduce((t, [a, b]) => t.slice(0, a) + t.slice(b), text);
}

test('blankParagraphDeletions_ removes blank lines between paragraphs', () => {
  assert.equal(withoutGaps('a\n\nb\n'), 'a\nb\n');
  assert.equal(withoutGaps('a\n  \n\nb\n\nc\n'), 'a\nb\nc\n');
});

test('blankParagraphDeletions_ removes leading and trailing blank lines', () => {
  assert.equal(withoutGaps('\n\na\nb\n'), 'a\nb\n');
  // The final newline can't be deleted, so the last kept paragraph's own
  // newline goes instead.
  assert.equal(withoutGaps('a\n\n\n'), 'a\n');
});

test('blankParagraphDeletions_ leaves text without gaps unchanged', () => {
  assert.equal(withoutGaps('a\nb\n'), 'a\nb\n');
  assert.deepEqual(plain(gs.blankParagraphDeletions_(paragraphsOf('\n\n'), 2)), []);
});

test('contrastRatio_ matches the WCAG extremes', () => {
  assert.ok(Math.abs(gs.contrastRatio_('#000000', '#ffffff') - 21) < 1e-9);
  assert.equal(gs.contrastRatio_('#ffffff', '#000000'), gs.contrastRatio_('#000000', '#ffffff'));
  assert.equal(gs.contrastRatio_('#3366CC', '#3366cc'), 1);
});

test('contrastRatio_ separates text that passes and fails the 4.5:1 cut-off', () => {
  const minimum = vm.runInContext('MIN_CONTRAST_RATIO', gs);
  // #767676 is the lightest grey that passes AA on white; #777777 just fails.
  assert.ok(gs.contrastRatio_('#767676', '#ffffff') >= minimum);
  assert.ok(gs.contrastRatio_('#777777', '#ffffff') < minimum);
  // White text that sat on a dark box fails once the box shows a white slide.
  assert.ok(gs.contrastRatio_('#ffffff', '#ffffff') < minimum);
  assert.ok(gs.contrastRatio_('#ffffff', '#1f3864') >= minimum);
});

test('fitWithin_ keeps the aspect ratio', () => {
  assert.deepEqual(plain(gs.fitWithin_(100, 50, 400, 400)), { width: 400, height: 200 });
});

test('layoutStack_ moves a box below grown text above it', () => {
  // Body text grew from 60pt to 160pt tall and now covers the caption below.
  const body = grown([24, 40, 400, 100], [24, 40, 400, 200]);
  const caption = item(24, 120, 400, 160);
  const [b, c] = plain(gs.layoutStack_([body, caption], PAGE_BOTTOM, GAP));
  assert.equal(b.pushed, false);
  assert.equal(c.pushed, true);
  assert.equal(c.top, 200 + GAP);
  assert.equal(c.move, false);
});

test('layoutStack_ leaves side-by-side columns alone', () => {
  const left = grown([24, 100, 340, 200], [24, 100, 340, 360]);
  const right = item(360, 100, 696, 300);
  const results = plain(gs.layoutStack_([left, right], PAGE_BOTTOM, GAP));
  assert.ok(results.every((r) => !r.pushed));
});

test('layoutStack_ leaves boxes that were layered on purpose', () => {
  // A caption deliberately placed over a photo.
  const photo = item(24, 60, 696, 360);
  const caption = item(48, 300, 400, 340);
  const results = plain(gs.layoutStack_([photo, caption], PAGE_BOTTOM, GAP));
  assert.ok(results.every((r) => !r.pushed));
});

test('layoutStack_ pushes a chain of boxes down in order', () => {
  const first = grown([24, 40, 400, 80], [24, 40, 400, 140]);
  const second = item(24, 100, 400, 140);
  const third = item(24, 160, 400, 200);
  const [, s, t] = plain(gs.layoutStack_([first, second, third], PAGE_BOTTOM, GAP));
  assert.equal(s.top, 140 + GAP);
  assert.equal(t.top, s.top + 40 + GAP);
});

test('layoutStack_ moves a text box pushed off by other text whole, not split', () => {
  // Keeps each text box's text on one slide when a new slide gives it room.
  const body = grown([24, 40, 400, 100], [24, 40, 400, 250]);
  const notes = item(24, 120, 400, 300, { splittable: true });
  const [, n] = plain(gs.layoutStack_([body, notes], PAGE_BOTTOM, GAP));
  assert.equal(n.move, true);
  assert.equal(n.shrinkTo, undefined);
});

test('layoutStack_ shortens a text box pushed off only by the title', () => {
  // A new slide would have the same title above it, so splitting is the
  // only way to fit its text.
  const title = grown([24, 24, 696, 70], [24, 24, 696, 150], { isTitle: true });
  const body = item(24, 80, 696, 370, { splittable: true });
  const [, b] = plain(gs.layoutStack_([title, body], PAGE_BOTTOM, GAP));
  assert.equal(b.move, false);
  assert.equal(b.top, 150 + GAP);
  assert.equal(b.shrinkTo, PAGE_BOTTOM - b.top);
});

test('layoutStack_ moves pushed-off items, and those below them, to a new slide', () => {
  const body = grown([24, 40, 400, 100], [24, 40, 400, 340]);
  const table = item(24, 120, 400, 220);
  const footer = item(24, 240, 400, 270, { splittable: true });
  const sideNote = item(420, 240, 696, 270);
  const [, t, f, s] = plain(gs.layoutStack_([body, table, footer, sideNote], PAGE_BOTTOM, GAP));
  assert.equal(t.move, true);
  assert.equal(f.move, true);
  assert.equal(s.move, false);
  assert.equal(s.pushed, false);
});

test('layoutStack_ never moves an item pushed only by the title', () => {
  // On a continuation slide the title may still push a tall table off the
  // bottom; moving it again would repeat forever, so it is flagged instead.
  const title = grown([24, 24, 696, 70], [24, 24, 696, 150], { isTitle: true });
  const table = item(24, 80, 696, 370);
  const [, t] = plain(gs.layoutStack_([title, table], PAGE_BOTTOM, GAP));
  assert.equal(t.move, false);
  assert.equal(t.offSlide, true);
  assert.equal(t.top, 150 + GAP);
});
