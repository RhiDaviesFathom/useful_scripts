/**
 * Large-print Google Slides.
 *
 * Adds an "Accessibility → Make large print (36pt)" menu to a Google Slides
 * deck. Running it edits the deck in place:
 *
 *   - Ungroups grouped items that contain text, so their boxes can be resized.
 *   - Sets all slide text (text boxes, placeholders, tables) to exactly
 *     FONT_SIZE points and turns off "shrink text on overflow".
 *   - Removes blank lines and paragraph spacing inside text boxes.
 *   - Grows text boxes into the free space to their right and below them.
 *   - Keeps each text box's text together: when a box doesn't fit, other
 *     items move to a "(cont.)" slide to make room, or the box moves whole.
 *     A box's text is split across slides only if it is too long for a
 *     slide on its own.
 *   - Gives each large picture or linked chart its own "(figure)" slide,
 *     scaled to fill it.
 *   - Moves items down so enlarged text doesn't overlap what sits below it,
 *     and moves items pushed off the bottom onto a "(cont.)" slide.
 *   - Ends with a summary listing slides to check by hand.
 *
 * A second menu item, "Make large print, no text box backgrounds", also makes
 * text box background colours transparent. Text colours are not changed;
 * text that may now be hard to read (contrast below MIN_CONTRAST_RATIO) is
 * listed in the summary.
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
/** Space kept clear around the slide edge, in points (0 = use the full slide). */
const SLIDE_MARGIN_PT = 0;
/** Space kept between a grown or moved box and its neighbours, in points. */
const GAP_PT = 8;
/** Average character width as a fraction of the font size. */
const AVG_CHAR_WIDTH_EM = 0.6;
/** Line height as a fraction of the font size, at 100% line spacing. */
const LINE_HEIGHT_EM = 1.2;
/** Extra height allowed on every text estimate, as a multiplier. */
const TEXT_HEIGHT_SAFETY = 1.1;
/** Assumed inner padding of a text box on each side, in points. */
const BOX_INSET_PT = 7.2;
/** Pictures smaller than this fraction of the slide are left in place. */
const MIN_IMAGE_AREA_FRACTION = 0.05;
/**
 * Lowest text contrast accepted after removing a text box background
 * (WCAG AA for normal text). Lower contrasts are flagged in the summary.
 */
const MIN_CONTRAST_RATIO = 4.5;
/** Suffix added to the title of slides holding overflow content. */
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
    .addItem('Make large print, no text box backgrounds',
      'makeLargePrintNoBackgrounds')
    .addToUi();
}

/** Menu item: large print, keeping text box backgrounds. */
function makeLargePrint() {
  runLargePrint_(false);
}

/** Menu item: large print, also removing text box background colours. */
function makeLargePrintNoBackgrounds() {
  runLargePrint_(true);
}

/**
 * Asks for confirmation, converts the active deck, and shows a summary.
 * @param {boolean} removeBackgrounds Also make text box backgrounds
 *     transparent.
 */
function runLargePrint_(removeBackgrounds) {
  const ui = SlidesApp.getUi();
  const answer = ui.alert(
    'Make large print',
    'This sets all text to ' + FONT_SIZE + 'pt, resizes and moves text ' +
      'boxes and pictures, ungroups grouped text, and adds slides where ' +
      'content no longer fits.' +
      (removeBackgrounds ?
        ' It also removes the background colour from text boxes.' : '') +
      '\n\nIt edits this presentation in place. To undo, use ' +
      'File → Version history.\n\nContinue?',
    ui.ButtonSet.YES_NO
  );
  if (answer !== ui.Button.YES) {
    return;
  }
  const presentation = SlidesApp.getActivePresentation();
  const ctx = processPresentation_(presentation,
    { removeBackgrounds: removeBackgrounds });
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
 * @param {{removeBackgrounds: boolean}=} options
 * @return {Object} Run context with counts and issues.
 */
function processPresentation_(presentation, options) {
  const ctx = {
    pageWidth: presentation.getPageWidth(),
    pageHeight: presentation.getPageHeight(),
    removeBackgrounds: Boolean(options && options.removeBackgrounds),
    issues: [],
    slidesProcessed: 0,
    continuationSlides: 0,
    figureSlides: 0,
    backgroundsRemoved: 0,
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
 * Ungroups text, moves pictures out, enlarges text, removes overlaps, then
 * fits any lone picture.
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 */
function processSlide_(slide, ctx) {
  ungroupText_(slide, ctx);
  const lonePicture = extractFigures_(slide, ctx);
  const ignoreIds = lonePicture ? [lonePicture.getObjectId()] : [];

  // Positions before any resizing, so items that were deliberately layered
  // (e.g. a caption over a photo) are not pulled apart later.
  const originals = {};
  slide.getPageElements().forEach(function (el) {
    originals[el.getObjectId()] = boxOf_(el);
  });

  // Where text is expected to end, by element id, when that is lower than
  // the bottom of its box (text spills out of a box once autofit is off).
  const extents = {};
  processText_(slide, ctx, ignoreIds, extents);
  tidyUp_(slide, ctx, ignoreIds, extents, originals);
  if (lonePicture) {
    fitPictureBelowTitle_(slide, lonePicture, ctx, extents);
  }
}

// ---------------------------------------------------------------------------
// Groups
// ---------------------------------------------------------------------------

/**
 * Ungroups every group that contains text, including nested groups, so the
 * boxes inside can be resized like any other box.
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 */
function ungroupText_(slide, ctx) {
  const failed = {};
  let ungroupedAny = false;
  let again = true;
  while (again) {
    again = false;
    slide.getPageElements().forEach(function (el) {
      const id = el.getObjectId();
      if (el.getPageElementType() !== SlidesApp.PageElementType.GROUP ||
          failed[id] || !groupHasText_(el)) {
        return;
      }
      try {
        el.asGroup().ungroup();
        ungroupedAny = true;
        again = true;
      } catch (e) {
        failed[id] = true;
      }
    });
  }
  if (ungroupedAny) {
    addIssue_(ctx, slide, 'Grouped items were ungrouped so their text ' +
      'could be resized. Check the layout.');
  }
}

/**
 * @param {SlidesApp.PageElement} group
 * @return {boolean} True if any shape in the group (at any depth) has text.
 */
function groupHasText_(group) {
  return group.asGroup().getChildren().some(function (child) {
    const type = child.getPageElementType();
    if (type === SlidesApp.PageElementType.SHAPE) {
      return !isBlank_(child.asShape().getText().asString());
    }
    return type === SlidesApp.PageElementType.GROUP && groupHasText_(child);
  });
}

/**
 * Fallback for groups that could not be ungrouped: sets the size of their
 * text, recursively, without resizing boxes.
 * @param {SlidesApp.PageElement} group
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 * @param {SlidesApp.PageElement[]} elements All elements on the slide.
 * @param {number} zIndex Index of the top-level group in elements.
 * @return {boolean} True if any text was found.
 */
function processGroupText_(group, slide, ctx, elements, zIndex) {
  let found = false;
  group.asGroup().getChildren().forEach(function (child) {
    const type = child.getPageElementType();
    if (type === SlidesApp.PageElementType.SHAPE) {
      const shape = child.asShape();
      const text = shape.getText();
      if (!isBlank_(text.asString())) {
        disableAutofit_(shape);
        text.getTextStyle().setFontSize(FONT_SIZE);
        removeParagraphGaps_(text);
        if (ctx.removeBackgrounds) {
          clearTextBoxFill_(shape, boxOf_(child), zIndex, elements, slide,
            ctx);
        }
        found = true;
      }
    } else if (type === SlidesApp.PageElementType.GROUP) {
      found = processGroupText_(child, slide, ctx, elements, zIndex) ||
        found;
    }
  });
  return found;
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
 * @param {Object} extents
 */
function fitPictureBelowTitle_(slide, picture, ctx, extents) {
  const label = pictureLabel_(picture.getPageElementType());
  const elements = slide.getPageElements();
  const titleIndex = findTitleIndex_(elements);
  let top = SLIDE_MARGIN_PT;
  if (titleIndex >= 0) {
    const title = elements[titleIndex];
    if (!isBlank_(title.asShape().getText().asString())) {
      top = Math.max(top, extentBoxOf_(title, extents).bottom + GAP_PT);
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
 * @param {Object} extents Filled with expected text bottoms by element id.
 */
function processText_(slide, ctx, ignoreIds, extents) {
  const elements = slide.getPageElements();
  const order = elements
    .map(function (el, idx) { return { idx: idx, top: el.getTop() }; })
    .sort(function (a, b) { return a.top - b.top; });

  for (let k = 0; k < order.length; k++) {
    const idx = order[k].idx;
    const el = elements[idx];
    const type = el.getPageElementType();
    if (type === SlidesApp.PageElementType.SHAPE) {
      if (processShape_(slide, el, elements, ctx, ignoreIds, extents)) {
        // Everything from here on is either moved to the next slide or
        // handled by giveShapeRoom_.
        giveShapeRoom_(slide, elements, order.slice(0, k), idx,
          order.slice(k + 1), ctx, ignoreIds, extents);
        return;
      }
    } else if (type === SlidesApp.PageElementType.TABLE) {
      processTable_(slide, el, ctx, extents);
    } else if (type === SlidesApp.PageElementType.GROUP) {
      // Only groups that could not be ungrouped still hold text here.
      if (processGroupText_(el, slide, ctx, elements, idx)) {
        addIssue_(ctx, slide, 'Text in a group set to ' + FONT_SIZE + 'pt ' +
          'but not resized because it could not be ungrouped. Check it ' +
          'fits.');
      }
    } else if (type === SlidesApp.PageElementType.WORD_ART) {
      addIssue_(ctx, slide, 'WordArt is not changed. Check it is readable.');
    }
  }
}

/**
 * Sets a shape's text size and grows the box to fit its text, keeping the
 * text in one box.
 *
 * The box first grows into free space. If that is not enough it may grow
 * down over the items below it; tidyUp_ then moves those items clear,
 * onto the next slide if need be.
 *
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} el
 * @param {SlidesApp.PageElement[]} elements All elements on the slide.
 * @param {Object} ctx
 * @param {string[]} ignoreIds
 * @param {Object} extents
 * @return {boolean} True if the text cannot fit from where the box is, even
 *     down to the bottom of the slide, so the box needs more room.
 */
function processShape_(slide, el, elements, ctx, ignoreIds, extents) {
  const shape = el.asShape();
  const text = shape.getText();
  if (isBlank_(text.asString())) {
    return false;
  }
  disableAutofit_(shape);
  text.getTextStyle().setFontSize(FONT_SIZE);
  removeParagraphGaps_(text);
  if (ctx.removeBackgrounds) {
    clearTextBoxFill_(shape, boxOf_(el), elements.indexOf(el), elements,
      slide, ctx);
  }

  if (el.getRotation() !== 0) {
    addIssue_(ctx, slide, 'A rotated text box was set to ' + FONT_SIZE +
      'pt but not resized. Check it fits.');
    return false;
  }

  const bounds = growBounds_(el, elements, ctx, ignoreIds, extents, false);
  const textWidth = bounds.maxWidth - 2 * BOX_INSET_PT;
  if (!hasRoomForText_(textWidth, bounds.maxHeight)) {
    addIssue_(ctx, slide, 'A text box has no room to grow (it is at the ' +
      'slide edge or boxed in). Move it and re-run.');
    return false;
  }
  el.setWidth(bounds.maxWidth);

  const needed = textHeight_(text, textWidth);
  if (needed <= bounds.maxHeight) {
    el.setHeight(Math.min(Math.max(needed, el.getHeight()), bounds.maxHeight));
    return false;
  }

  if (isTitleShape_(shape)) {
    // Titles are not split or moved; record where the text really ends so
    // the items below are moved clear of it.
    el.setHeight(bounds.maxHeight);
    extents[el.getObjectId()] = el.getTop() + needed;
    addIssue_(ctx, slide, 'The title is probably too long to fit at ' +
      FONT_SIZE + 'pt. Shorten it.');
    return false;
  }

  // Grow down over whatever is below; tidyUp_ moves those items on.
  const tall = growBounds_(el, elements, ctx, ignoreIds, extents, true);
  const tallWidth = tall.maxWidth - 2 * BOX_INSET_PT;
  if (hasRoomForText_(tallWidth, tall.maxHeight)) {
    const tallNeeded = textHeight_(text, tallWidth);
    if (tallNeeded <= tall.maxHeight) {
      el.setWidth(tall.maxWidth);
      el.setHeight(tallNeeded);
      return false;
    }
  }
  el.setHeight(bounds.maxHeight);
  return true;
}

/**
 * Makes room for a text box that cannot fit where it is, keeping its text
 * together and the slide's reading order:
 *   - If text comes before it on the slide, the box and everything after it
 *     move to a new "(cont.)" slide, where it is the first item.
 *   - Otherwise everything after it moves to the new slide, and the box
 *     takes the whole area below the title. Only if it still doesn't fit is
 *     its text split across slides.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement[]} elements slide.getPageElements().
 * @param {Object[]} earlier Items above the box, as {idx, top}.
 * @param {number} idx Index of the box in elements.
 * @param {Object[]} later Items below the box, as {idx, top}.
 * @param {Object} ctx
 * @param {string[]} ignoreIds Moved items are added to this.
 * @param {Object} extents
 */
function giveShapeRoom_(slide, elements, earlier, idx, later, ctx, ignoreIds,
    extents) {
  const movable = function (i) {
    const o = elements[i];
    return ignoreIds.indexOf(o.getObjectId()) < 0 && isContent_(o) &&
      !(o.getPageElementType() === SlidesApp.PageElementType.SHAPE &&
        isTitleShape_(o.asShape()));
  };
  // Pictures above the box (such as a logo) don't count as text before it.
  const textBefore = earlier.some(function (o) {
    return movable(o.idx) &&
      !isPictureType_(elements[o.idx].getPageElementType());
  });
  const after = later
    .map(function (o) { return o.idx; })
    .filter(movable);
  const moving = textBefore ? [idx].concat(after) : after;

  // Make the slide for moved items before any split, so split text lands
  // between this slide and the moved items, in reading order.
  if (moving.length > 0) {
    moveToContinuation_(slide, elements, moving.map(function (i) {
      return { idx: i, item: { top: elements[i].getTop() } };
    }), extents, ctx);
    moving.forEach(function (i) {
      ignoreIds.push(elements[i].getObjectId());
    });
    addIssue_(ctx, slide, textBefore ?
      'A long text box and the items after it were moved to the next ' +
        'slide so its text stays together.' :
      'Items after a long text box were moved to the next slide to make ' +
        'room for it.');
  }
  if (!textBefore) {
    fillSlideWithShape_(slide, elements[idx], idx, elements, ctx, ignoreIds,
      extents);
  }
  moving.forEach(function (i) { elements[i].remove(); });
}

/**
 * Gives a text box all the room below the title. If its text still doesn't
 * fit, the rest continues on the next slide.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} el
 * @param {number} idx Index of el in elements.
 * @param {SlidesApp.PageElement[]} elements
 * @param {Object} ctx
 * @param {string[]} ignoreIds
 * @param {Object} extents
 */
function fillSlideWithShape_(slide, el, idx, elements, ctx, ignoreIds,
    extents) {
  const titleIndex = findTitleIndex_(elements);
  let top = SLIDE_MARGIN_PT;
  if (titleIndex >= 0 && titleIndex !== idx) {
    top = Math.max(top,
      extentBoxOf_(elements[titleIndex], extents).bottom + GAP_PT);
  }
  el.setLeft(SLIDE_MARGIN_PT);
  el.setTop(top);

  const room = growBounds_(el, elements, ctx, ignoreIds, extents, false);
  const textWidth = room.maxWidth - 2 * BOX_INSET_PT;
  if (!hasRoomForText_(textWidth, room.maxHeight)) {
    addIssue_(ctx, slide, 'A text box has no room below the title. ' +
      'Shorten the title.');
    return;
  }
  el.setWidth(room.maxWidth);
  const text = el.asShape().getText();
  const needed = textHeight_(text, textWidth);
  if (needed <= room.maxHeight) {
    el.setHeight(needed);
    return;
  }
  el.setHeight(room.maxHeight);
  addIssue_(ctx, slide, 'A text box is too long for one slide at ' +
    FONT_SIZE + 'pt, so its text continues on the next slide.');
  splitShape_(slide, el, idx, textWidth, room.maxHeight, ctx);
}

/**
 * Removes the gaps between paragraphs in a text box: deletes blank lines
 * and sets the space above and below every paragraph to 0. Each paragraph
 * (and bullet) still starts on its own line.
 * @param {SlidesApp.TextRange} text The whole text of a shape.
 */
function removeParagraphGaps_(text) {
  // Doubled soft line breaks (Shift+Enter twice) leave an empty line.
  try {
    while (text.replaceAllText('\u000b\u000b', '\u000b') > 0) {
      // Repeat until no runs of soft breaks remain.
    }
  } catch (e) {
    // Leave soft breaks as they are rather than stop the whole run.
  }

  const paragraphs = text.getParagraphs().map(function (p) {
    const range = p.getRange();
    return {
      start: range.getStartIndex(),
      end: range.getEndIndex(),
      blank: isBlank_(range.asString()),
    };
  });
  blankParagraphDeletions_(paragraphs, text.asString().length)
    .forEach(function (r) { text.clear(r[0], r[1]); });

  text.getParagraphStyle().setSpaceAbove(0).setSpaceBelow(0);
}

// ---------------------------------------------------------------------------
// Text box backgrounds (optional)
// ---------------------------------------------------------------------------

/**
 * Makes a text box's solid background transparent, then flags the slide if
 * its text may now be hard to read against what shows through. Text
 * colours are never changed.
 * @param {SlidesApp.Shape} shape
 * @param {{left: number, top: number, right: number, bottom: number}} box
 *     The shape's position on the slide.
 * @param {number} zIndex Index of the shape (or its group) in elements;
 *     earlier elements are drawn behind it.
 * @param {SlidesApp.PageElement[]} elements
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 */
function clearTextBoxFill_(shape, box, zIndex, elements, slide, ctx) {
  let fill;
  try {
    fill = shape.getFill();
    if (fill.getType() !== SlidesApp.FillType.SOLID) {
      return;
    }
  } catch (e) {
    return;
  }
  fill.setTransparent();
  ctx.backgroundsRemoved++;

  const behind = colourBehind_(box, zIndex, elements, slide);
  if (behind === null) {
    addIssue_(ctx, slide, 'A text box background was removed, but there is ' +
      'a picture or gradient behind it. Check the text is readable.');
    return;
  }
  const colours = textColours_(shape.getText(), slide);
  if (colours.length === 0) {
    addIssue_(ctx, slide, 'A text box background was removed, but its text ' +
      'colour could not be read. Check the text is readable.');
    return;
  }
  const worst = Math.min.apply(null, colours.map(function (c) {
    return contrastRatio_(c, behind);
  }));
  if (worst < MIN_CONTRAST_RATIO) {
    addIssue_(ctx, slide, 'Text may be hard to read now its background is ' +
      'removed (contrast ' + worst.toFixed(1) + ':1, below ' +
      MIN_CONTRAST_RATIO + ':1). Check the colours.');
  }
}

/**
 * The colour that shows through behind a box: the nearest element behind it
 * that covers its centre, or else the slide background.
 * @return {?string} Hex colour, or null if a picture, chart or gradient is
 *     behind the box.
 */
function colourBehind_(box, zIndex, elements, slide) {
  const cx = (box.left + box.right) / 2;
  const cy = (box.top + box.bottom) / 2;
  for (let i = zIndex - 1; i >= 0; i--) {
    const other = elements[i];
    const b = boxOf_(other);
    if (cx < b.left || cx > b.right || cy < b.top || cy > b.bottom) {
      continue;
    }
    const type = other.getPageElementType();
    if (type === SlidesApp.PageElementType.SHAPE) {
      try {
        const fill = other.asShape().getFill();
        if (fill.getType() === SlidesApp.FillType.SOLID) {
          return resolveColourHex_(fill.getSolidFill().getColor(), slide);
        }
      } catch (e) {
        // No readable fill: look further back.
      }
    } else if (type !== SlidesApp.PageElementType.LINE) {
      return null;
    }
  }
  return slideBackgroundHex_(slide);
}

/**
 * The slide's background colour, falling back to its layout and master.
 * @return {?string} Hex colour, or null for a picture or gradient.
 */
function slideBackgroundHex_(slide) {
  const pages = [slide];
  try {
    const layout = slide.getLayout();
    if (layout) {
      pages.push(layout);
      pages.push(layout.getMaster());
    }
  } catch (e) {
    // No layout: use the slide alone.
  }
  for (let i = 0; i < pages.length; i++) {
    const background = pages[i].getBackground();
    const type = background.getType();
    if (type === SlidesApp.PageBackgroundType.SOLID) {
      return resolveColourHex_(background.getSolidFill().getColor(), slide);
    }
    if (type !== SlidesApp.PageBackgroundType.NONE) {
      return null;
    }
  }
  return '#ffffff'; // Slides' default background.
}

/**
 * Distinct colours of the visible text in a range, as hex. Text with no
 * colour of its own is taken to use the theme's main text colour (Dark 1).
 * @param {SlidesApp.TextRange} text
 * @param {SlidesApp.Slide} slide
 * @return {string[]}
 */
function textColours_(text, slide) {
  const seen = {};
  text.getRuns().forEach(function (run) {
    if (isBlank_(run.asString())) {
      return;
    }
    let hex = null;
    try {
      const colour = run.getTextStyle().getForegroundColor();
      hex = colour ? resolveColourHex_(colour, slide) :
        themeColourHex_(SlidesApp.ThemeColorType.DARK1, slide);
    } catch (e) {
      hex = null;
    }
    if (hex) {
      seen[hex.toLowerCase()] = true;
    }
  });
  return Object.keys(seen);
}

/**
 * Converts a Slides colour, including theme colours, to hex.
 * @param {SlidesApp.Color} colour
 * @param {SlidesApp.Slide} slide
 * @return {?string}
 */
function resolveColourHex_(colour, slide) {
  try {
    const type = colour.getColorType();
    if (type === SlidesApp.ColorType.RGB) {
      return colour.asRgbColor().asHexString();
    }
    if (type === SlidesApp.ColorType.THEME) {
      return themeColourHex_(colour.asThemeColor().getThemeColorType(), slide);
    }
  } catch (e) {
    // Unreadable colour.
  }
  return null;
}

/** Hex value of a theme colour in the slide's colour scheme, or null. */
function themeColourHex_(themeType, slide) {
  try {
    return slide.getColorScheme().getConcreteColor(themeType).asRgbColor()
      .asHexString();
  } catch (e) {
    return null;
  }
}

/** True if a box of this usable width and height can hold a line of text. */
function hasRoomForText_(textWidth, height) {
  return textWidth >= FONT_SIZE * 2 &&
    height >= FONT_SIZE * LINE_HEIGHT_EM * TEXT_HEIGHT_SAFETY +
      2 * BOX_INSET_PT;
}

/**
 * Moves paragraphs that do not fit into a copy of the slide placed after it.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} el
 * @param {number} idx Index of el in slide.getPageElements().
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
    const lineHeight = FONT_SIZE * LINE_HEIGHT_EM * TEXT_HEIGHT_SAFETY *
      first.lineSpacing / 100;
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
 * Sets table text size, records the table's likely height, and flags tables
 * likely to run off the slide.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement} el
 * @param {Object} ctx
 * @param {Object} extents
 */
function processTable_(slide, el, ctx, extents) {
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
      rowHeight = Math.max(rowHeight, textHeight_(cellText, width));
    }
    estimatedHeight += rowHeight;
  }
  const bottom = el.getTop() + estimatedHeight;
  if (bottom > el.getTop() + el.getHeight()) {
    extents[el.getObjectId()] = bottom;
  }
  if (bottom > ctx.pageHeight - SLIDE_MARGIN_PT) {
    addIssue_(ctx, slide, 'A table probably runs off the slide at ' +
      FONT_SIZE + 'pt. Split it across slides or simplify it by hand.');
  }
}

/**
 * Works out how far a box may grow: right and down, up to the slide margin or
 * the nearest neighbour in the way.
 * @param {SlidesApp.PageElement} el
 * @param {SlidesApp.PageElement[]} elements
 * @param {Object} ctx
 * @param {string[]} ignoreIds
 * @param {Object} extents
 * @param {boolean} ignoreBelow Grow down to the slide margin regardless of
 *     items below (they are moved later), but stay clear of items to the
 *     right anywhere down the slide.
 * @return {{maxWidth: number, maxHeight: number}}
 */
function growBounds_(el, elements, ctx, ignoreIds, extents, ignoreBelow) {
  const box = boxOf_(el);
  const id = el.getObjectId();
  const others = elements
    .filter(function (o) {
      const oid = o.getObjectId();
      return oid !== id && ignoreIds.indexOf(oid) < 0 && isObstacle_(o);
    })
    .map(function (o) { return extentBoxOf_(o, extents); });

  const pageBottom = ctx.pageHeight - SLIDE_MARGIN_PT;
  const spanBottom = ignoreBelow ? pageBottom : box.bottom;
  let rightLimit = ctx.pageWidth - SLIDE_MARGIN_PT;
  others.forEach(function (o) {
    const overlapsVertically = o.top < spanBottom && o.bottom > box.top;
    if (overlapsVertically && o.left >= box.right - 1) {
      rightLimit = Math.min(rightLimit, o.left - GAP_PT);
    }
  });

  let bottomLimit = pageBottom;
  if (!ignoreBelow) {
    others.forEach(function (o) {
      const overlapsHorizontally = o.left < rightLimit && o.right > box.left;
      if (overlapsHorizontally && o.top >= box.bottom - 1) {
        bottomLimit = Math.min(bottomLimit, o.top - GAP_PT);
      }
    });
  }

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
 * Estimated height of a whole text range, including the box's padding.
 * @param {SlidesApp.TextRange} text
 * @param {number} textWidth
 * @return {number}
 */
function textHeight_(text, textWidth) {
  return 2 * BOX_INSET_PT + sum_(paragraphMetrics_(text, textWidth)
    .map(function (p) { return p.height; }));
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
// Overlap tidy-up
// ---------------------------------------------------------------------------

/**
 * Moves items down so none overlaps the one above it. Items pushed off the
 * bottom (and everything below them in the same column) move whole to a
 * "(cont.)" slide. A text box pushed off only by a long title is shortened
 * and its text split instead, as a new slide would give it no more room.
 * @param {SlidesApp.Slide} slide
 * @param {Object} ctx
 * @param {string[]} ignoreIds
 * @param {Object} extents
 * @param {Object} originals Element boxes before resizing, by id.
 */
function tidyUp_(slide, ctx, ignoreIds, extents, originals) {
  const elements = slide.getPageElements();
  const entries = [];
  elements.forEach(function (el, idx) {
    const id = el.getObjectId();
    if (ignoreIds.indexOf(id) >= 0 || !isObstacle_(el) ||
        el.getRotation() !== 0) {
      return;
    }
    const box = extentBoxOf_(el, extents);
    const orig = originals[id] || box;
    const isShape = el.getPageElementType() === SlidesApp.PageElementType.SHAPE;
    const isTitle = isShape && isTitleShape_(el.asShape());
    entries.push({
      el: el,
      idx: idx,
      item: {
        left: box.left, top: box.top, right: box.right, bottom: box.bottom,
        origLeft: orig.left, origTop: orig.top,
        origRight: orig.right, origBottom: orig.bottom,
        isTitle: isTitle,
        splittable: isShape && !isTitle,
        minHeight: FONT_SIZE * LINE_HEIGHT_EM * TEXT_HEIGHT_SAFETY +
          2 * BOX_INSET_PT,
      },
    });
  });
  if (entries.length < 2) {
    return;
  }

  const results = layoutStack_(entries.map(function (e) { return e.item; }),
    ctx.pageHeight - SLIDE_MARGIN_PT, GAP_PT);
  const moved = [];
  const toSplit = [];
  let movedDown = false;
  results.forEach(function (r, k) {
    const e = entries[k];
    if (r.move) {
      moved.push(e);
      return;
    }
    if (!r.pushed) {
      return;
    }
    e.el.setTop(r.top);
    movedDown = true;
    if (r.shrinkTo !== undefined) {
      e.el.setHeight(r.shrinkTo);
      toSplit.push({ entry: e, height: r.shrinkTo });
    }
    if (r.offSlide) {
      addIssue_(ctx, slide, 'An item was moved down to clear the text ' +
        'above it and may now run off the slide. Check it.');
    }
  });

  // Each new slide is inserted straight after this one, so make the slide
  // for moved items first; split text then lands between the two.
  if (moved.length > 0) {
    moveToContinuation_(slide, elements, moved, extents, ctx);
  }
  toSplit.forEach(function (s) {
    splitShape_(slide, s.entry.el, s.entry.idx,
      s.entry.el.getWidth() - 2 * BOX_INSET_PT, s.height, ctx);
  });
  moved.forEach(function (e) { e.el.remove(); });

  if (movedDown || moved.length > 0) {
    addIssue_(ctx, slide, 'Items were moved so enlarged text doesn\'t ' +
      'overlap. Check the layout.');
  }
}

/**
 * Copies the slide, keeping only the title and the given items, and stacks
 * those items below the title. The caller removes them from the original.
 * @param {SlidesApp.Slide} slide
 * @param {SlidesApp.PageElement[]} elements slide.getPageElements().
 * @param {Object[]} moved Entries from tidyUp_.
 * @param {Object} extents
 * @param {Object} ctx
 */
function moveToContinuation_(slide, elements, moved, extents, ctx) {
  const titleIndex = findTitleIndex_(elements);
  let base = SLIDE_MARGIN_PT;
  if (titleIndex >= 0) {
    base = extentBoxOf_(elements[titleIndex], extents).bottom + GAP_PT;
  }
  const minTop = Math.min.apply(null, moved.map(function (e) {
    return e.item.top;
  }));

  const copy = slide.duplicate();
  ctx.continuationSlides++;
  const copyElements = copy.getPageElements();
  const targets = moved.map(function (e) {
    return { el: copyElements[e.idx], top: e.item.top };
  });
  keepOnly_(copy, [titleIndex].concat(moved.map(function (e) {
    return e.idx;
  })));
  targets.forEach(function (t) {
    t.el.setTop(base + (t.top - minTop));
  });
  appendTitleSuffix_(copy, CONT_SUFFIX);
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
  return isContent_(el);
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

/** Bounding box extended down to where its text is expected to end. */
function extentBoxOf_(el, extents) {
  const box = boxOf_(el);
  const extent = extents[el.getObjectId()];
  if (extent !== undefined && extent > box.bottom) {
    box.bottom = extent;
  }
  return box;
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
  if (ctx.removeBackgrounds) {
    lines.push('Text box backgrounds removed: ' + ctx.backgroundsRemoved);
  }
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
// Pure helpers (no Apps Script services; tested in Code.test.js)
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
 * Estimated rendered height of one paragraph, in points, including the
 * TEXT_HEIGHT_SAFETY margin.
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
  return lines * fontSize * LINE_HEIGHT_EM * TEXT_HEIGHT_SAFETY *
    lineSpacingPct / 100 + spaceAbove + spaceBelow;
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

/**
 * Character ranges to delete so a text has no blank paragraphs.
 *
 * Blank paragraphs before the last non-blank one are deleted whole. A text
 * always ends with a newline that cannot be deleted, so trailing blank
 * paragraphs are removed by deleting from the newline that ends the last
 * non-blank paragraph up to (not including) that final newline.
 *
 * @param {Object[]} paragraphs Each {start, end, blank}; end is exclusive
 *     and includes the paragraph's newline.
 * @param {number} total Length of the whole text.
 * @return {number[][]} [start, end) ranges, last first, so deleting them in
 *     order keeps the earlier offsets valid.
 */
function blankParagraphDeletions_(paragraphs, total) {
  let last = -1;
  paragraphs.forEach(function (p, i) {
    if (!p.blank) {
      last = i;
    }
  });
  if (last < 0) {
    return [];
  }
  const ranges = [];
  for (let i = 0; i < last; i++) {
    if (paragraphs[i].blank) {
      ranges.push([paragraphs[i].start, paragraphs[i].end]);
    }
  }
  if (last < paragraphs.length - 1) {
    ranges.push([paragraphs[last].end - 1, total - 1]);
  }
  return ranges.sort(function (a, b) { return b[0] - a[0]; });
}

/**
 * WCAG relative luminance of a hex colour such as '#1a2b3c'.
 * @param {string} hex
 * @return {number} 0 (black) to 1 (white).
 */
function relativeLuminance_(hex) {
  const value = hex.replace(/^#/, '');
  const channels = [0, 2, 4].map(function (i) {
    const c = parseInt(value.slice(i, i + 2), 16) / 255;
    return c <= 0.03928 ? c / 12.92 : Math.pow((c + 0.055) / 1.055, 2.4);
  });
  return 0.2126 * channels[0] + 0.7152 * channels[1] + 0.0722 * channels[2];
}

/**
 * WCAG contrast ratio between two hex colours.
 * @return {number} 1 (no contrast) to 21 (black on white).
 */
function contrastRatio_(hexA, hexB) {
  const a = relativeLuminance_(hexA);
  const b = relativeLuminance_(hexB);
  return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
}

/** True if two rectangles overlap (touching edges don't count). */
function rectsOverlap_(a, b) {
  return a.left < b.right && a.right > b.left &&
    a.top < b.bottom && a.bottom > b.top;
}

/**
 * Stacks items down the slide so none overlaps an item above it.
 *
 * Items are taken top to bottom. An item is moved below any earlier item
 * that shares some of its width and that it now overlaps. Pairs that
 * overlapped before resizing (orig* fields) were layered on purpose and are
 * left alone. When an item is pushed past pageBottom:
 *   - if something other than the title pushed it, it is marked to move,
 *     whole, to a new slide (move), along with every later item below it in
 *     the same column;
 *   - otherwise (only the title is above it, so a new slide would give it no
 *     more room) a splittable text box with room for a line is shortened
 *     (shrinkTo) so its text can be split;
 *   - otherwise it stays and is flagged (offSlide), so a slide holding just
 *     a title and one tall item is never moved again and again.
 *
 * @param {Object[]} items Each has left, top, right, bottom (current, with
 *     text extents), origLeft, origTop, origRight, origBottom, isTitle,
 *     splittable and minHeight.
 * @param {number} pageBottom Lowest allowed bottom edge.
 * @param {number} gap Space to leave below the item above.
 * @return {Object[]} Per item: top, height, pushed, move, offSlide and,
 *     when shortened, shrinkTo.
 */
function layoutStack_(items, pageBottom, gap) {
  const EPS = 0.5;
  const order = items
    .map(function (_, i) { return i; })
    .sort(function (a, b) {
      return items[a].top - items[b].top || items[a].left - items[b].left;
    });
  const results = items.map(function (it) {
    return { top: it.top, height: it.bottom - it.top, pushed: false,
      move: false, offSlide: false };
  });
  const original = function (it) {
    return { left: it.origLeft, top: it.origTop,
      right: it.origRight, bottom: it.origBottom };
  };
  const placed = [];
  const moved = [];

  order.forEach(function (i) {
    const it = items[i];
    const res = results[i];
    const sameColumn = function (j) {
      const other = items[j];
      return other.left < it.right && other.right > it.left &&
        !rectsOverlap_(original(other), original(it));
    };

    if (moved.some(function (j) {
      return sameColumn(j) && items[j].top <= it.top;
    }) && !it.isTitle) {
      res.move = true;
      res.pushed = true;
      moved.push(i);
      return;
    }

    let top = it.top;
    let pushedByContent = false;
    let changed = true;
    while (changed) {
      changed = false;
      placed.forEach(function (j) {
        if (!sameColumn(j)) {
          return;
        }
        const otherTop = results[j].top;
        const otherBottom = otherTop + results[j].height;
        if (otherTop < top + res.height - EPS && otherBottom > top + EPS) {
          top = otherBottom + gap;
          changed = true;
          if (!items[j].isTitle) {
            pushedByContent = true;
          }
        }
      });
    }
    res.top = top;
    res.pushed = top > it.top + EPS;

    if (res.pushed && top + res.height > pageBottom + EPS) {
      if (pushedByContent && !it.isTitle) {
        res.move = true;
        moved.push(i);
        return;
      } else if (it.splittable && pageBottom - top >= it.minHeight) {
        res.shrinkTo = pageBottom - top;
        res.height = res.shrinkTo;
      } else {
        res.offSlide = true;
      }
    }
    placed.push(i);
  });
  return results;
}
