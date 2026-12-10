/**
 * Large-print Google Slides.
 *
 * Adds an "Accessibility → Make large print (36pt)" menu to a Google Slides
 * deck. Running it edits the deck in place:
 *
 *   - Sets all slide text (text boxes, placeholders, tables, grouped boxes)
 *     to exactly FONT_SIZE points and turns off "shrink text on overflow".
 *   - Grows text boxes into the free space to their right and below them.
 *   - Moves text that still does not fit onto "(cont.)" slides.
 *   - Gives each large picture or linked chart its own "(figure)" slide,
 *     scaled to fill it.
 *   - Ends with a summary listing slides to check by hand.
 *
 * Apps Script cannot measure rendered text, so whether text fits is
 * estimated from character counts. Tune the constants below if text clips
 * (raise AVG_CHAR_WIDTH_EM) or boxes are split too eagerly (lower it).
 *
 * Install: open the deck, Extensions → Apps Script, paste this file, save,
 * then reload the deck. See README.md in the repository for details.
 */

/** Font size, in points, applied to all slide text. */
const FONT_SIZE = 36;
/** Space kept clear around the slide edge, in points. */
const SLIDE_MARGIN_PT = 24;
/** Space kept between a grown box and its neighbours, in points. */
const GAP_PT = 8;
/** Average character width as a fraction of the font size. */
const AVG_CHAR_WIDTH_EM = 0.55;
/** Line height as a fraction of the font size, at 100% line spacing. */
const LINE_HEIGHT_EM = 1.2;
/** Assumed inner padding of a text box on each side, in points. */
const BOX_INSET_PT = 7.2;
/** Pictures smaller than this fraction of the slide are left in place. */
const MIN_IMAGE_AREA_FRACTION = 0.05;
/** Suffix added to the title of slides holding overflow text. */
const CONT_SUFFIX = ' (cont.)';
/** Suffix added to the title of slides holding a moved picture or chart. */
const FIGURE_SUFFIX = ' (figure)';
/** Stop before Apps Script's 6-minute limit; re-running finishes the job. */
const MAX_RUNTIME_MS = 5.5 * 60 * 1000;
/** Safety cap on slides added in one run. */
const MAX_NEW_SLIDES = 500;

// ---------------------------------------------------------------------------
// Menu and entry point
// ---------------------------------------------------------------------------

/** Adds the Accessibility menu when the deck is opened. */
function onOpen() {
  SlidesApp.getUi()
    .createMenu('Accessibility')
    .addItem('Make large print (' + FONT_SIZE + 'pt)', 'makeLargePrint')
    .addToUi();
}

/** Asks for confirmation, converts the active deck, and shows a summary. */
function makeLargePrint() {
  const ui = SlidesApp.getUi();
  const answer = ui.alert(
    'Make large print',
    'This sets all text to ' + FONT_SIZE + 'pt, resizes text boxes and ' +
      'pictures, and adds slides where content no longer fits.\n\n' +
      'It edits this presentation in place. To undo, use ' +
      'File → Version history.\n\nContinue?',
    ui.ButtonSet.YES_NO
  );
  if (answer !== ui.Button.YES) {
    return;
  }
  const presentation = SlidesApp.getActivePresentation();
  const ctx = processPresentation_(presentation);
  const summary = formatSummary_(presentation, ctx);
  Logger.log(summary);
  ui.alert('Large print finished', summary, ui.ButtonSet.OK);
}

// ---------------------------------------------------------------------------
// Presentation and slide processing
// ---------------------------------------------------------------------------

/**
 * Processes every slide, including slides added along the way.
 * @param {SlidesApp.Presentation} presentation
 * @return {Object} Run context with counts and issues.
 */
function processPresentation_(presentation) {
  const ctx = {
    pageWidth: presentation.getPageWidth(),
    pageHeight: presentation.getPageHeight(),
    issues: [],
    slidesProcessed: 0,
    continuationSlides: 0,
    figureSlides: 0,
    stoppedEarly: false,
  };
  const startedAt = Date.now();
  let slides = presentation.getSlides();
  for (let i = 0; i < slides.length; i++) {
    if (
      Date.now() - startedAt > MAX_RUNTIME_MS ||
      ctx.continuationSlides + ctx.figureSlides > MAX_NEW_SLIDES
    ) {
      ctx.stoppedEarly = true;
      break;
    }
    const added = ctx.continuationSlides + ctx.figureSlides;
    processSlide_(slides[i], ctx);
    ctx.slidesProcessed++;
    if (ctx.continuationSlides + ctx.figureSlides !== added) {
      slides = presentation.getSlides();
    }
  }
  return ctx;
}

/**
 * Moves pictures out, enlarges text, then fits any lone picture.
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 */
function processSlide_(slide, ctx) {
  const lonePicture = extractFigures_(slide, ctx);
  const ignoreIds = lonePicture ? [lonePicture.getObjectId()] : [];
  processText_(slide, ctx, ignoreIds);
  if (lonePicture) {
    fitPictureBelowTitle_(slide, lonePicture, ctx);
  }
}

// ---------------------------------------------------------------------------
// Pictures and linked charts
// ---------------------------------------------------------------------------

/**
 * Gives each large picture or chart its own slide.
 *
 * If the slide holds nothing but the title and large pictures, the first
 * picture stays and is returned so it can be fitted in place.
 *
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 * @return {?SlidesApp.PageElement} The picture left alone on this slide.
 */
function extractFigures_(slide, ctx) {
  const elements = slide.getPageElements();
  const titleIndex = findTitleIndex_(elements);
  const slideArea = ctx.pageWidth * ctx.pageHeight;
  const pictures = [];
  let otherContent = 0;

  elements.forEach(function (el, idx) {
    if (idx === titleIndex) {
      return;
    }
    const type = el.getPageElementType();
    if (isPictureType_(type)) {
      const label = pictureLabel_(type);
      if (el.getRotation() !== 0) {
        addIssue_(ctx, slide, label + ' is rotated, so it was left as is. ' +
          'Check any text in it is readable.');
        otherContent++;
      } else if (el.getWidth() * el.getHeight() <
          MIN_IMAGE_AREA_FRACTION * slideArea) {
        addIssue_(ctx, slide, 'Small ' + label.toLowerCase() + ' left in ' +
          'place. If it contains text, enlarge it by hand.');
      } else {
        pictures.push(idx);
      }
    } else if (type === SlidesApp.PageElementType.GROUP) {
      flagGroupedPictures_(el, slide, ctx);
      otherContent++;
    } else if (isContent_(el)) {
      otherContent++;
    }
  });

  if (pictures.length === 0) {
    return null;
  }
  const keepIndex = otherContent === 0 ? pictures[0] : -1;
  const toExtract = pictures.filter(function (idx) {
    return idx !== keepIndex;
  });

  // duplicate() inserts straight after this slide, so go in reverse to keep
  // the figure slides in the same order as the pictures.
  for (let j = toExtract.length - 1; j >= 0; j--) {
    const copy = slide.duplicate();
    keepOnly_(copy, [titleIndex, toExtract[j]]);
    appendTitleSuffix_(copy, FIGURE_SUFFIX);
    ctx.figureSlides++;
  }
  toExtract
    .slice()
    .sort(function (a, b) { return b - a; })
    .forEach(function (idx) { elements[idx].remove(); });

  return keepIndex >= 0 ? elements[keepIndex] : null;
}

/**
 * Scales a picture to fill the slide below the title, keeping its shape.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} picture
 * @param {Object} ctx
 */
function fitPictureBelowTitle_(slide, picture, ctx) {
  const label = pictureLabel_(picture.getPageElementType());
  const elements = slide.getPageElements();
  const titleIndex = findTitleIndex_(elements);
  let top = SLIDE_MARGIN_PT;
  if (titleIndex >= 0) {
    const title = elements[titleIndex];
    if (!isBlank_(title.asShape().getText().asString())) {
      top = Math.max(top, title.getTop() + title.getHeight() + GAP_PT);
    }
  }
  const areaWidth = ctx.pageWidth - 2 * SLIDE_MARGIN_PT;
  const areaHeight = ctx.pageHeight - SLIDE_MARGIN_PT - top;
  if (areaHeight < FONT_SIZE * 2) {
    addIssue_(ctx, slide, label + ' could not be enlarged because the ' +
      'title fills the slide. Shorten the title.');
    return;
  }
  const size = fitWithin_(picture.getWidth(), picture.getHeight(),
    areaWidth, areaHeight);
  picture.setWidth(size.width);
  picture.setHeight(size.height);
  picture.setLeft(SLIDE_MARGIN_PT + (areaWidth - size.width) / 2);
  picture.setTop(top + (areaHeight - size.height) / 2);
  addIssue_(ctx, slide, label + ' enlarged to fill the slide. Check any ' +
    'text in it is readable; if not, remake it with larger text.');
}

/**
 * Flags pictures inside a group; grouped pictures are not moved.
 * @param {SlidesApp.PageElement} group
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 */
function flagGroupedPictures_(group, slide, ctx) {
  group.asGroup().getChildren().forEach(function (child) {
    const type = child.getPageElementType();
    if (isPictureType_(type)) {
      addIssue_(ctx, slide, pictureLabel_(type) + ' inside a group was not ' +
        'enlarged. Ungroup it and re-run, or enlarge it by hand.');
    } else if (type === SlidesApp.PageElementType.GROUP) {
      flagGroupedPictures_(child, slide, ctx);
    }
  });
}

// ---------------------------------------------------------------------------
// Text
// ---------------------------------------------------------------------------

/**
 * Enlarges text in every shape, table and group on the slide, top to bottom.
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 * @param {string[]} ignoreIds Elements that should not block box growth.
 */
function processText_(slide, ctx, ignoreIds) {
  const elements = slide.getPageElements();
  const order = elements
    .map(function (el, idx) { return { idx: idx, top: el.getTop() }; })
    .sort(function (a, b) { return a.top - b.top; });

  order.forEach(function (item) {
    const el = elements[item.idx];
    const type = el.getPageElementType();
    if (type === SlidesApp.PageElementType.SHAPE) {
      processShape_(slide, el, item.idx, elements, ctx, ignoreIds);
    } else if (type === SlidesApp.PageElementType.TABLE) {
      processTable_(slide, el, ctx);
    } else if (type === SlidesApp.PageElementType.GROUP) {
      if (processGroupText_(el)) {
        addIssue_(ctx, slide, 'Text in a group set to ' + FONT_SIZE + 'pt ' +
          'but not resized. Check it fits, or ungroup it and re-run.');
      }
    } else if (type === SlidesApp.PageElementType.WORD_ART) {
      addIssue_(ctx, slide, 'WordArt is not changed. Check it is readable.');
    }
  });
}

/**
 * Sets a shape's text size, grows the box, and splits overflow onto new slides.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} el
 * @param {number} idx Index of el in slide.getPageElements().
 * @param {SlidesApp.PageElement[]} elements All elements on the slide.
 * @param {Object} ctx
 * @param {string[]} ignoreIds
 */
function processShape_(slide, el, idx, elements, ctx, ignoreIds) {
  const shape = el.asShape();
  const text = shape.getText();
  if (isBlank_(text.asString())) {
    return;
  }
  disableAutofit_(shape);
  text.getTextStyle().setFontSize(FONT_SIZE);

  if (el.getRotation() !== 0) {
    addIssue_(ctx, slide, 'A rotated text box was set to ' + FONT_SIZE +
      'pt but not resized. Check it fits.');
    return;
  }

  const bounds = growBounds_(el, elements, ctx, ignoreIds);
  const textWidth = bounds.maxWidth - 2 * BOX_INSET_PT;
  const lineHeight = FONT_SIZE * LINE_HEIGHT_EM;
  if (textWidth < FONT_SIZE * 2 ||
      bounds.maxHeight < lineHeight + 2 * BOX_INSET_PT) {
    addIssue_(ctx, slide, 'A text box has no room to grow (it is at the ' +
      'slide edge or boxed in). Move it and re-run.');
    return;
  }
  el.setWidth(bounds.maxWidth);

  const paras = paragraphMetrics_(text, textWidth);
  const needed = 2 * BOX_INSET_PT + sum_(paras.map(function (p) {
    return p.height;
  }));
  if (needed <= bounds.maxHeight) {
    el.setHeight(Math.min(Math.max(needed, el.getHeight()), bounds.maxHeight));
    return;
  }
  el.setHeight(bounds.maxHeight);

  if (isTitleShape_(shape)) {
    addIssue_(ctx, slide, 'The title is probably too long to fit at ' +
      FONT_SIZE + 'pt. Shorten it.');
    return;
  }
  splitShape_(slide, el, idx, textWidth, bounds.maxHeight, ctx);
}

/**
 * Moves paragraphs that do not fit into a copy of the slide placed after it.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} el
 * @param {number} idx
 * @param {number} textWidth
 * @param {number} boxHeight
 * @param {Object} ctx
 */
function splitShape_(slide, el, idx, textWidth, boxHeight, ctx) {
  const text = el.asShape().getText();
  const available = boxHeight - 2 * BOX_INSET_PT;
  let paras = paragraphMetrics_(text, textWidth);
  let count = countFitting_(paras.map(function (p) { return p.height; }),
    available);

  if (count === 0) {
    // The first paragraph alone is too long: break it at a word boundary.
    const first = paras[0];
    const lineHeight = FONT_SIZE * LINE_HEIGHT_EM * first.lineSpacing / 100;
    const maxLines = Math.floor((available - first.spaceAbove) / lineHeight);
    const offset = maxLines > 0 ?
      wrapBreakOffset_(first.content, first.charsPerLine, maxLines) : -1;
    if (offset <= 0) {
      addIssue_(ctx, slide, 'A paragraph is too long to fit and could not ' +
        'be split. Shorten it.');
      return;
    }
    let at = first.start + offset;
    if (/\s/.test(first.content.charAt(offset - 1))) {
      text.clear(at - 1, at);
      at -= 1;
    }
    text.insertText(at, '\n');
    paras = paragraphMetrics_(text, textWidth);
    count = countFitting_(paras.map(function (p) { return p.height; }),
      available);
    if (count === 0) {
      addIssue_(ctx, slide, 'A paragraph is too long to fit and could not ' +
        'be split. Shorten it.');
      return;
    }
  }
  if (count >= paras.length) {
    return;
  }

  const total = text.asString().length;
  const splitAt = paras[count].start;
  const rest = paras.slice(count);
  const restIsBlank = rest.every(function (p) { return isBlank_(p.content); });
  if (restIsBlank) {
    // Only trailing empty lines overflow: drop them instead of adding a slide.
    text.clear(splitAt - 1, total - 1);
    return;
  }

  const copy = slide.duplicate();
  ctx.continuationSlides++;

  // Original keeps paragraphs [0, count). The shape's final newline cannot be
  // deleted, so remove from the newline ending the last kept paragraph.
  text.clear(splitAt - 1, total - 1);

  // Copy keeps paragraphs [count, end), the title, and nothing else.
  const copyElements = copy.getPageElements();
  copyElements[idx].asShape().getText().clear(0, splitAt);
  keepOnly_(copy, [idx, findTitleIndex_(copyElements)]);
  appendTitleSuffix_(copy, CONT_SUFFIX);
}

/**
 * Sets table text size and flags tables likely to run off the slide.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} el
 * @param {Object} ctx
 */
function processTable_(slide, el, ctx) {
  const table = el.asTable();
  const columnWidths = [];
  for (let c = 0; c < table.getNumColumns(); c++) {
    columnWidths.push(table.getColumn(c).getWidth());
  }
  let estimatedHeight = 0;
  for (let r = 0; r < table.getNumRows(); r++) {
    let rowHeight = table.getRow(r).getMinimumHeight();
    for (let c = 0; c < columnWidths.length; c++) {
      const cell = table.getCell(r, c);
      if (cell.getMergeState() === SlidesApp.CellMergeState.MERGED) {
        continue;
      }
      const cellText = cell.getText();
      if (isBlank_(cellText.asString())) {
        continue;
      }
      cellText.getTextStyle().setFontSize(FONT_SIZE);
      const span = cell.getColumnSpan();
      const width = sum_(columnWidths.slice(c, c + span)) - 2 * BOX_INSET_PT;
      const height = 2 * BOX_INSET_PT + sum_(
        paragraphMetrics_(cellText, width).map(function (p) {
          return p.height;
        })
      );
      rowHeight = Math.max(rowHeight, height);
    }
    estimatedHeight += rowHeight;
  }
  if (el.getTop() + estimatedHeight > ctx.pageHeight - SLIDE_MARGIN_PT) {
    addIssue_(ctx, slide, 'A table probably runs off the slide at ' +
      FONT_SIZE + 'pt. Split it across slides or simplify it by hand.');
  }
}

/**
 * Sets the size of all text inside a group, recursively. Boxes are not resized.
 * @param {SlidesApp.PageElement} group
 * @return {boolean} True if any text was found.
 */
function processGroupText_(group) {
  let found = false;
  group.asGroup().getChildren().forEach(function (child) {
    const type = child.getPageElementType();
    if (type === SlidesApp.PageElementType.SHAPE) {
      const shape = child.asShape();
      const text = shape.getText();
      if (!isBlank_(text.asString())) {
        disableAutofit_(shape);
        text.getTextStyle().setFontSize(FONT_SIZE);
        found = true;
      }
    } else if (type === SlidesApp.PageElementType.GROUP) {
      found = processGroupText_(child) || found;
    }
  });
  return found;
}

/**
 * Works out how far a box may grow: right and down, up to the slide margin or
 * the nearest neighbour in the way.
 * @param {SlidesApp.PageElement} el
 * @param {SlidesApp.PageElement[]} elements
 * @param {Object} ctx
 * @param {string[]} ignoreIds
 * @return {{maxWidth: number, maxHeight: number}}
 */
function growBounds_(el, elements, ctx, ignoreIds) {
  const box = boxOf_(el);
  const id = el.getObjectId();
  const others = elements
    .filter(function (o) {
      const oid = o.getObjectId();
      return oid !== id && ignoreIds.indexOf(oid) < 0 && isObstacle_(o);
    })
    .map(boxOf_);

  let rightLimit = ctx.pageWidth - SLIDE_MARGIN_PT;
  others.forEach(function (o) {
    const overlapsVertically = o.top < box.bottom && o.bottom > box.top;
    if (overlapsVertically && o.left >= box.right - 1) {
      rightLimit = Math.min(rightLimit, o.left - GAP_PT);
    }
  });

  let bottomLimit = ctx.pageHeight - SLIDE_MARGIN_PT;
  others.forEach(function (o) {
    const overlapsHorizontally = o.left < rightLimit && o.right > box.left;
    if (overlapsHorizontally && o.top >= box.bottom - 1) {
      bottomLimit = Math.min(bottomLimit, o.top - GAP_PT);
    }
  });

  // Never grow past the slide, but don't shrink a box that is already larger
  // than its free space unless it pokes off the slide.
  const slideRight = ctx.pageWidth - SLIDE_MARGIN_PT - box.left;
  const slideBottom = ctx.pageHeight - SLIDE_MARGIN_PT - box.top;
  return {
    maxWidth: Math.max(rightLimit - box.left,
      Math.min(box.right - box.left, slideRight)),
    maxHeight: Math.max(bottomLimit - box.top,
      Math.min(box.bottom - box.top, slideBottom)),
  };
}

/**
 * Measures each paragraph of a text range at FONT_SIZE.
 * @param {SlidesApp.TextRange} text
 * @param {number} textWidth Usable width in points.
 * @return {Object[]} One entry per paragraph.
 */
function paragraphMetrics_(text, textWidth) {
  return text.getParagraphs().map(function (paragraph) {
    const range = paragraph.getRange();
    const style = range.getParagraphStyle();
    const indent = style.getIndentStart() || 0;
    const lineSpacing = style.getLineSpacing() || 100;
    const spaceAbove = style.getSpaceAbove() || 0;
    const spaceBelow = style.getSpaceBelow() || 0;
    const content = range.asString().replace(/\n$/, '');
    const charsPerLine = charsPerLine_(textWidth - indent, FONT_SIZE);
    return {
      start: range.getStartIndex(),
      content: content,
      charsPerLine: charsPerLine,
      lineSpacing: lineSpacing,
      spaceAbove: spaceAbove,
      height: paragraphHeight_(content, charsPerLine, FONT_SIZE, lineSpacing,
        spaceAbove, spaceBelow),
    };
  });
}

// ---------------------------------------------------------------------------
// Slide helpers
// ---------------------------------------------------------------------------

/**
 * Removes every element except those at the given indices.
 * @param {SlidesApp.Slide} slide
 * @param {number[]} keepIndices Indices to keep; -1 entries are ignored.
 */
function keepOnly_(slide, keepIndices) {
  const elements = slide.getPageElements();
  for (let i = elements.length - 1; i >= 0; i--) {
    if (keepIndices.indexOf(i) < 0) {
      elements[i].remove();
    }
  }
}

/**
 * Appends a suffix to the slide's title unless it is already there.
 * @param {SlidesApp.Slide} slide
 * @param {string} suffix
 */
function appendTitleSuffix_(slide, suffix) {
  const elements = slide.getPageElements();
  const titleIndex = findTitleIndex_(elements);
  if (titleIndex < 0) {
    return;
  }
  const text = elements[titleIndex].asShape().getText();
  const content = text.asString().replace(/\n$/, '');
  if (isBlank_(content) || content.trim().endsWith(suffix.trim())) {
    return;
  }
  text.insertText(content.length, suffix);
}

/**
 * @param {SlidesApp.PageElement[]} elements
 * @return {number} Index of the title placeholder, or -1.
 */
function findTitleIndex_(elements) {
  for (let i = 0; i < elements.length; i++) {
    if (elements[i].getPageElementType() === SlidesApp.PageElementType.SHAPE &&
        isTitleShape_(elements[i].asShape())) {
      return i;
    }
  }
  return -1;
}

/** @param {SlidesApp.Shape} shape */
function isTitleShape_(shape) {
  try {
    const type = shape.getPlaceholderType();
    return type === SlidesApp.PlaceholderType.TITLE ||
      type === SlidesApp.PlaceholderType.CENTERED_TITLE;
  } catch (e) {
    return false;
  }
}

/** Turns off "shrink text on overflow", which would undo the new size. */
function disableAutofit_(shape) {
  try {
    shape.getAutofit().disableAutofit();
  } catch (e) {
    // Older shapes or types without autofit support: nothing to disable.
  }
}

/** True for pictures and linked Sheets charts. */
function isPictureType_(type) {
  return type === SlidesApp.PageElementType.IMAGE ||
    type === SlidesApp.PageElementType.SHEETS_CHART;
}

/** Human-readable name for a picture element type. */
function pictureLabel_(type) {
  return type === SlidesApp.PageElementType.SHEETS_CHART ?
    'A linked chart' : 'A picture';
}

/**
 * True if the element is something a reader looks at: text, a table,
 * picture, chart, group, video or WordArt. Empty placeholders, plain shapes
 * and lines are not.
 */
function isContent_(el) {
  const type = el.getPageElementType();
  if (type === SlidesApp.PageElementType.SHAPE) {
    return !isBlank_(el.asShape().getText().asString());
  }
  return type !== SlidesApp.PageElementType.LINE;
}

/** True if the element should stop a neighbouring box from growing into it. */
function isObstacle_(el) {
  if (el.getPageElementType() === SlidesApp.PageElementType.SHAPE) {
    return !isBlank_(el.asShape().getText().asString());
  }
  return el.getPageElementType() !== SlidesApp.PageElementType.LINE;
}

/** Bounding box of an element in points. */
function boxOf_(el) {
  const left = el.getLeft();
  const top = el.getTop();
  return {
    left: left,
    top: top,
    right: left + el.getWidth(),
    bottom: top + el.getHeight(),
  };
}

/** Records something for the user to check, against the slide's id. */
function addIssue_(ctx, slide, message) {
  ctx.issues.push({ slideId: slide.getObjectId(), message: message });
}

/**
 * Builds the end-of-run summary, numbering slides by their final position.
 * @param {SlidesApp.Presentation} presentation
 * @param {Object} ctx
 * @return {string}
 */
function formatSummary_(presentation, ctx) {
  const position = {};
  presentation.getSlides().forEach(function (s, i) {
    position[s.getObjectId()] = i + 1;
  });

  const lines = [
    'Slides processed: ' + ctx.slidesProcessed,
    'Continuation slides added: ' + ctx.continuationSlides,
    'Figure slides added: ' + ctx.figureSlides,
  ];
  if (ctx.stoppedEarly) {
    lines.push('', 'Stopped before the end to stay within Apps Script\'s ' +
      'time limit. Run it again to finish; finished slides won\'t change.');
  }

  const counts = {};
  const ordered = [];
  ctx.issues.forEach(function (issue) {
    const key = position[issue.slideId] + '\u0000' + issue.message;
    if (!(key in counts)) {
      counts[key] = 0;
      ordered.push({ slide: position[issue.slideId], message: issue.message,
        key: key });
    }
    counts[key]++;
  });
  ordered.sort(function (a, b) { return a.slide - b.slide; });

  if (ordered.length > 0) {
    lines.push('', 'Check these by hand:');
    ordered.forEach(function (item) {
      const times = counts[item.key] > 1 ? ' (x' + counts[item.key] + ')' : '';
      lines.push('Slide ' + item.slide + ': ' + item.message + times);
    });
  } else {
    lines.push('', 'Nothing needs checking by hand.');
  }
  return lines.join('\n');
}

// ---------------------------------------------------------------------------
// Pure helpers (no Apps Script services; safe to unit-test elsewhere)
// ---------------------------------------------------------------------------

/** True if the string has no visible characters. */
function isBlank_(s) {
  return s.replace(/\s/g, '') === '';
}

/** Sum of an array of numbers. */
function sum_(values) {
  return values.reduce(function (a, b) { return a + b; }, 0);
}

/**
 * Estimated characters per line for a width and font size.
 * @param {number} widthPt
 * @param {number} fontSize
 * @return {number} At least 1.
 */
function charsPerLine_(widthPt, fontSize) {
  return Math.max(1, Math.floor(widthPt / (fontSize * AVG_CHAR_WIDTH_EM)));
}

/**
 * Offsets where each wrapped line starts, using greedy word wrap.
 * Soft line breaks (\u000b, Shift+Enter in Slides) always start a new line,
 * and words longer than a line are broken mid-word.
 * @param {string} content Paragraph text without its trailing newline.
 * @param {number} charsPerLine
 * @return {number[]} Start offset of each line; always at least [0].
 */
function lineStarts_(content, charsPerLine) {
  const starts = [0];
  let lineLength = 0;
  const token = /\u000b|\S+/g;
  let match;
  while ((match = token.exec(content)) !== null) {
    if (match[0] === '\u000b') {
      starts.push(match.index + 1);
      lineLength = 0;
      continue;
    }
    let word = match[0];
    let pos = match.index;
    const withWord = lineLength === 0 ?
      word.length : lineLength + 1 + word.length;
    if (withWord <= charsPerLine) {
      lineLength = withWord;
      continue;
    }
    if (lineLength > 0) {
      starts.push(pos);
    }
    while (word.length > charsPerLine) {
      pos += charsPerLine;
      word = word.slice(charsPerLine);
      starts.push(pos);
    }
    lineLength = word.length;
  }
  return starts;
}

/**
 * Estimated rendered height of one paragraph, in points.
 * @param {string} content
 * @param {number} charsPerLine
 * @param {number} fontSize
 * @param {number} lineSpacingPct 100 = single spacing.
 * @param {number} spaceAbove
 * @param {number} spaceBelow
 * @return {number}
 */
function paragraphHeight_(content, charsPerLine, fontSize, lineSpacingPct,
    spaceAbove, spaceBelow) {
  const lines = lineStarts_(content, charsPerLine).length;
  return lines * fontSize * LINE_HEIGHT_EM * lineSpacingPct / 100 +
    spaceAbove + spaceBelow;
}

/**
 * How many leading paragraphs fit in the available height.
 * @param {number[]} heights
 * @param {number} available
 * @return {number}
 */
function countFitting_(heights, available) {
  let used = 0;
  for (let i = 0; i < heights.length; i++) {
    used += heights[i];
    if (used > available) {
      return i;
    }
  }
  return heights.length;
}

/**
 * Offset at which to break a paragraph so the first part fills maxLines.
 * @param {string} content
 * @param {number} charsPerLine
 * @param {number} maxLines
 * @return {number} Break offset, or -1 if the paragraph already fits.
 */
function wrapBreakOffset_(content, charsPerLine, maxLines) {
  const starts = lineStarts_(content, charsPerLine);
  return starts.length <= maxLines ? -1 : starts[maxLines];
}

/**
 * Largest size with the same aspect ratio that fits in the area.
 * @return {{width: number, height: number}}
 */
function fitWithin_(width, height, areaWidth, areaHeight) {
  const scale = Math.min(areaWidth / width, areaHeight / height);
  return { width: width * scale, height: height * scale };
}
