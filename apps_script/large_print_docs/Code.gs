/**
 * Large-print Google Docs.
 *
 * Adds an "Accessibility → Make large print (36pt)" menu to a Google Doc.
 * Running it edits the Doc in place, on every document tab:
 *
 *   - Sets page margins to PAGE_MARGIN_PT on all sides.
 *   - Removes headers, footers and footnotes.
 *   - Sets all body text, including headings, lists, tables and equations,
 *     to exactly FONT_SIZE points.
 *   - Removes the gaps between paragraphs: space before and after is set to
 *     0 and blank lines are deleted.
 *   - Scales images up to the page width and lists them for checking, since
 *     text inside pictures can't be resized.
 *   - Lists tables with more than MAX_TABLE_COLUMNS columns, drawings and
 *     other items the script can't change.
 *   - Ends with a summary listing what to check by hand.
 *
 * Text reflows onto new pages by itself in Docs, so unlike the Slides script
 * nothing needs to be resized to fit or split.
 *
 * Install: open the Doc, Extensions → Apps Script, paste this file, save,
 * then reload the Doc. See README.md in the repository for details.
 */

/** Font size, in points, applied to all text. */
const FONT_SIZE = 36;
/** Page margin on every side, in points (36pt = 0.5 inch). */
const PAGE_MARGIN_PT = 36;
/** Tables with more columns than this are listed for checking. */
const MAX_TABLE_COLUMNS = 3;
/** Images smaller than this fraction of the usable page are left alone. */
const MIN_IMAGE_AREA_FRACTION = 0.05;
/** Docs measures images in pixels at 96 per inch; pages are in points. */
const PIXELS_PER_POINT = 96 / 72;
/** Words of nearby text quoted to say where an item is. */
const SNIPPET_WORDS = 6;

// ---------------------------------------------------------------------------
// Menu and entry point
// ---------------------------------------------------------------------------

/** Adds the Accessibility menu when the Doc is opened. */
function onOpen() {
  DocumentApp.getUi()
    .createMenu('Accessibility')
    .addItem('Make large print (' + FONT_SIZE + 'pt)', 'makeLargePrint')
    .addToUi();
}

/** Asks for confirmation, converts the active Doc, and shows a summary. */
function makeLargePrint() {
  const ui = DocumentApp.getUi();
  const answer = ui.alert(
    'Make large print',
    'This sets all text to ' + FONT_SIZE + 'pt, removes blank lines and ' +
      'paragraph spacing, narrows the page margins and enlarges images.\n\n' +
      'It also DELETES all headers, footers and footnotes.\n\n' +
      'It edits this document in place. To undo, use ' +
      'File → Version history.\n\nContinue?',
    ui.ButtonSet.YES_NO
  );
  if (answer !== ui.Button.YES) {
    return;
  }
  const ctx = processDocument_(DocumentApp.getActiveDocument());
  const summary = formatSummary_(ctx);
  Logger.log(summary);
  ui.alert('Large print finished', summary, ui.ButtonSet.OK);
}

// ---------------------------------------------------------------------------
// Document processing
// ---------------------------------------------------------------------------

/**
 * Processes every document tab.
 * @param {DocumentApp.Document} doc
 * @return {Object} Run context with counts and issues.
 */
function processDocument_(doc) {
  const tabs = documentTabs_(doc);
  const ctx = {
    issues: [],
    tabs: tabs.length,
    footnotesRemoved: 0,
    headersFootersRemoved: 0,
    blankLinesRemoved: 0,
    imagesEnlarged: 0,
  };
  tabs.forEach(function (t) {
    ctx.location = tabs.length > 1 ? 'Tab "' + t.title + '"' : '';
    processTab_(t.tab, ctx);
  });
  return ctx;
}

/**
 * All document tabs, including nested ones. Falls back to the document
 * itself where tabs aren't available.
 * @param {DocumentApp.Document} doc
 * @return {{title: string, tab: Object}[]}
 */
function documentTabs_(doc) {
  if (typeof doc.getTabs !== 'function') {
    return [{ title: '', tab: doc }];
  }
  const out = [];
  const visit = function (tabs) {
    tabs.forEach(function (tab) {
      out.push({ title: tab.getTitle(), tab: tab.asDocumentTab() });
      visit(tab.getChildTabs());
    });
  };
  visit(doc.getTabs());
  return out;
}

/**
 * Applies every large-print change to one tab.
 * @param {Object} tab A DocumentTab (or the Document, without tabs).
 * @param {Object} ctx
 */
function processTab_(tab, ctx) {
  removeHeadersFootersAndFootnotes_(tab, ctx);

  const body = tab.getBody();
  body.setMarginTop(PAGE_MARGIN_PT);
  body.setMarginBottom(PAGE_MARGIN_PT);
  body.setMarginLeft(PAGE_MARGIN_PT);
  body.setMarginRight(PAGE_MARGIN_PT);

  const text = body.editAsText();
  if (text.getText().length > 0) {
    text.setFontSize(FONT_SIZE);
  }

  removeParagraphGaps_(body, ctx);
  enlargeImages_(body, ctx);
  flagTablesAndUnsupported_(body, ctx);
}

/**
 * Deletes the tab's header, footer and footnotes. Removing a footnote also
 * removes its number from the text.
 * @param {Object} tab
 * @param {Object} ctx
 */
function removeHeadersFootersAndFootnotes_(tab, ctx) {
  [tab.getHeader(), tab.getFooter()].forEach(function (section) {
    if (section) {
      section.removeFromParent();
      ctx.headersFootersRemoved++;
    }
  });
  tab.getFootnotes().forEach(function (footnote) {
    footnote.removeFromParent();
    ctx.footnotesRemoved++;
  });
}

/**
 * Sets space before and after every paragraph to 0 and deletes blank lines.
 * @param {DocumentApp.Body} body
 * @param {Object} ctx
 */
function removeParagraphGaps_(body, ctx) {
  const paragraphs = body.getParagraphs();
  const facts = paragraphs.map(function (p) {
    p.setSpacingBefore(0);
    p.setSpacingAfter(0);
    const parent = p.getParent();
    return {
      blank: isBlank_(p.getText()),
      hasObjects: hasNonTextChildren_(p),
      isLast: parent.getChildIndex(p) === parent.getNumChildren() - 1,
    };
  });
  // Remove from the end so earlier paragraphs are unaffected.
  blankParagraphsToRemove_(facts).reverse().forEach(function (i) {
    try {
      paragraphs[i].removeFromParent();
      ctx.blankLinesRemoved++;
    } catch (e) {
      // Docs refuses some removals, e.g. the paragraph between two tables.
    }
  });
}

/**
 * True if a paragraph holds anything besides text: an image, page break,
 * horizontal rule, equation, drawing and so on.
 * @param {DocumentApp.Paragraph} paragraph
 * @return {boolean}
 */
function hasNonTextChildren_(paragraph) {
  for (let i = 0; i < paragraph.getNumChildren(); i++) {
    if (paragraph.getChild(i).getType() !== DocumentApp.ElementType.TEXT) {
      return true;
    }
  }
  return paragraph.getPositionedImages().length > 0;
}

/**
 * Scales images up to the usable page size, keeping their shape, and lists
 * each one for checking.
 * @param {DocumentApp.Body} body
 * @param {Object} ctx
 */
function enlargeImages_(body, ctx) {
  const maxWidth = (body.getPageWidth() - body.getMarginLeft() -
    body.getMarginRight()) * PIXELS_PER_POINT;
  const maxHeight = (body.getPageHeight() - body.getMarginTop() -
    body.getMarginBottom()) * PIXELS_PER_POINT;

  const images = [];
  body.getImages().forEach(function (image) {
    images.push({ image: image, anchor: image });
  });
  body.getParagraphs().forEach(function (p) {
    p.getPositionedImages().forEach(function (image) {
      images.push({ image: image, anchor: p });
    });
  });

  images.forEach(function (item) {
    const image = item.image;
    const width = image.getWidth();
    const height = image.getHeight();
    const where = nearbyText_(item.anchor);
    if (!width || !height) {
      return;
    }
    if (width * height < MIN_IMAGE_AREA_FRACTION * maxWidth * maxHeight) {
      addIssue_(ctx, where, 'Small image (probably an icon) left as is. If ' +
        'it contains text, enlarge it by hand.');
      return;
    }
    const size = fitWithin_(width, height, maxWidth, maxHeight);
    image.setWidth(Math.round(size.width));
    image.setHeight(Math.round(size.height));
    ctx.imagesEnlarged++;
    addIssue_(ctx, where, 'Image enlarged to the page width. Check any ' +
      'text in it is readable; if not, remake it with larger text.');
  });
}

/**
 * Lists wide tables, and drawings or other items Apps Script can't change.
 * @param {DocumentApp.Body} body
 * @param {Object} ctx
 */
function flagTablesAndUnsupported_(body, ctx) {
  body.getTables().forEach(function (table) {
    let columns = 0;
    for (let r = 0; r < table.getNumRows(); r++) {
      columns = Math.max(columns, table.getRow(r).getNumCells());
    }
    if (columns > MAX_TABLE_COLUMNS) {
      addIssue_(ctx, nearbyText_(table), 'Table has ' + columns +
        ' columns, so its 36pt text may wrap a word or two per line. ' +
        'Check it is readable, or split it.');
    }
  });

  walk_(body, function (element) {
    const type = element.getType();
    if (type === DocumentApp.ElementType.INLINE_DRAWING) {
      addIssue_(ctx, nearbyText_(element), 'Drawing not changed. Check ' +
        'any text in it is readable.');
    } else if (type === DocumentApp.ElementType.EQUATION) {
      if (!setEquationFontSize_(element)) {
        addIssue_(ctx, nearbyText_(element), 'Equation could not be fully ' +
          'set to ' + FONT_SIZE + 'pt. Check it is readable.');
      }
    } else if (type === DocumentApp.ElementType.UNSUPPORTED) {
      addIssue_(ctx, nearbyText_(element), 'An item the script can\'t read ' +
        '(such as a chart or smart chip) was left as is. Check it.');
    }
  });
}

/**
 * Sets FONT_SIZE on an equation and every part of it: functions (such as
 * fractions and roots), symbols and text. The body-wide text size doesn't
 * reach inside equations, so each part is set directly.
 * @param {DocumentApp.Element} element An EQUATION element or any part of one.
 * @return {boolean} True if every part was set without an error.
 */
function setEquationFontSize_(element) {
  const T = DocumentApp.ElementType;
  const attributes = {};
  attributes[DocumentApp.Attribute.FONT_SIZE] = FONT_SIZE;
  let part;
  switch (element.getType()) {
    case T.EQUATION: part = element.asEquation(); break;
    case T.EQUATION_FUNCTION: part = element.asEquationFunction(); break;
    case T.EQUATION_SYMBOL: part = element.asEquationSymbol(); break;
    case T.TEXT: part = element.asText(); break;
    default: return true; // e.g. argument separators: nothing to size.
  }
  let ok = true;
  try {
    part.setAttributes(attributes);
  } catch (e) {
    ok = false;
  }
  if (typeof part.getNumChildren === 'function') {
    for (let i = 0; i < part.getNumChildren(); i++) {
      ok = setEquationFontSize_(part.getChild(i)) && ok;
    }
  }
  return ok;
}

// ---------------------------------------------------------------------------
// Element helpers
// ---------------------------------------------------------------------------

/**
 * Calls visit on an element and every element inside it.
 * @param {DocumentApp.Element} element
 * @param {function(DocumentApp.Element)} visit
 */
function walk_(element, visit) {
  visit(element);
  const container = asContainer_(element);
  if (!container) {
    return;
  }
  for (let i = 0; i < container.getNumChildren(); i++) {
    walk_(container.getChild(i), visit);
  }
}

/**
 * The element as a type that has children, or null.
 * @param {DocumentApp.Element} element
 */
function asContainer_(element) {
  const T = DocumentApp.ElementType;
  switch (element.getType()) {
    case T.BODY_SECTION: return element.asBody();
    case T.PARAGRAPH: return element.asParagraph();
    case T.LIST_ITEM: return element.asListItem();
    case T.TABLE: return element.asTable();
    case T.TABLE_ROW: return element.asTableRow();
    case T.TABLE_CELL: return element.asTableCell();
    case T.TABLE_OF_CONTENTS: return element.asTableOfContents();
    default: return null;
  }
}

/** The plain text of an element, or '' if it has none. */
function textOf_(element) {
  const T = DocumentApp.ElementType;
  switch (element.getType()) {
    case T.PARAGRAPH: return element.asParagraph().getText();
    case T.LIST_ITEM: return element.asListItem().getText();
    case T.TABLE: return element.asTable().getText();
    case T.TABLE_ROW: return element.asTableRow().getText();
    case T.TABLE_CELL: return element.asTableCell().getText();
    case T.TEXT: return element.asText().getText();
    default: return '';
  }
}

/**
 * A short quote of the nearest text at or before an element, to say where
 * it is in the summary.
 * @param {DocumentApp.Element} element
 * @return {string}
 */
function nearbyText_(element) {
  let current = element;
  for (let steps = 0; current && steps < 25; steps++) {
    if (current.getType() === DocumentApp.ElementType.BODY_SECTION) {
      break;
    }
    const text = textOf_(current);
    if (!isBlank_(text)) {
      return 'near "' + snippet_(text, SNIPPET_WORDS) + '"';
    }
    current = current.getPreviousSibling() || current.getParent();
  }
  return 'at the start of the document';
}

/** Records something for the user to check, with where it is. */
function addIssue_(ctx, where, message) {
  ctx.issues.push({
    where: (ctx.location ? ctx.location + ', ' : '') + where,
    message: message,
  });
}

/**
 * Builds the end-of-run summary.
 * @param {Object} ctx
 * @return {string}
 */
function formatSummary_(ctx) {
  const lines = [
    'Tabs processed: ' + ctx.tabs,
    'Blank lines removed: ' + ctx.blankLinesRemoved,
    'Headers and footers removed: ' + ctx.headersFootersRemoved,
    'Footnotes removed: ' + ctx.footnotesRemoved,
    'Images enlarged: ' + ctx.imagesEnlarged,
  ];
  if (ctx.issues.length > 0) {
    lines.push('', 'Check these by hand:');
    ctx.issues.forEach(function (issue) {
      const where = issue.where.charAt(0).toUpperCase() + issue.where.slice(1);
      lines.push(where + ': ' + issue.message);
    });
  } else {
    lines.push('', 'Nothing needs checking by hand.');
  }
  return lines.join('\n');
}

// ---------------------------------------------------------------------------
// Pure helpers (no Apps Script services; tested in Code.test.js)
// ---------------------------------------------------------------------------

/** True if the string has no visible characters. */
function isBlank_(s) {
  return s.replace(/\s/g, '') === '';
}

/**
 * The first words of a text, with an ellipsis if it was cut short.
 * @param {string} text
 * @param {number} maxWords
 * @return {string}
 */
function snippet_(text, maxWords) {
  const words = text.trim().split(/\s+/);
  const head = words.slice(0, maxWords).join(' ');
  return words.length > maxWords ? head + '…' : head;
}

/**
 * Which paragraphs to delete as blank lines. A paragraph is kept if it has
 * text or anything else in it (image, page break...), or if it is the last
 * in its section or table cell, which Docs won't let be deleted.
 * @param {{blank: boolean, hasObjects: boolean, isLast: boolean}[]} facts
 * @return {number[]} Indices in ascending order.
 */
function blankParagraphsToRemove_(facts) {
  const out = [];
  facts.forEach(function (f, i) {
    if (f.blank && !f.hasObjects && !f.isLast) {
      out.push(i);
    }
  });
  return out;
}

/**
 * Largest size with the same aspect ratio that fits in the area.
 * @return {{width: number, height: number}}
 */
function fitWithin_(width, height, areaWidth, areaHeight) {
  const scale = Math.min(areaWidth / width, areaHeight / height);
  return { width: width * scale, height: height * scale };
}
