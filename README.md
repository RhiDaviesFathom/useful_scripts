# num-tiles

A small CLI that counts how many unique Fathom tiles a set of coordinates falls into.

Give it a CSV with `Latitude` and `Longitude` columns and it reports the number of
distinct 1-degree tiles that cover those points.

Tiles are named after their lower-left corner (e.g. `n23e072`). They follow
Fathom's tile scheme, which is shifted north-west by 1/7200° (half a 3-arcsecond
pixel). That means a point on an exact whole-degree line counts towards the tile
to its south and east. The logic lives in
[`src/geometry_logic/tiles.py`](src/geometry_logic/tiles.py) and is tested against
values generated with `fathom-pyutils`.

## Prerequisites

Install [uv](https://docs.astral.sh/uv/getting-started/installation/):

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

## Setup

```bash
uv sync
uv run pre-commit install --hook-type pre-commit --hook-type pre-push
```

## Usage

```bash
uv run num-tiles --filepath path/to/coordinates.csv
uv run num-tiles -f path/to/coordinates.csv --verbose   # log the tile for every row
```

The input CSV must contain `Latitude` and `Longitude` columns. Other columns are
ignored, and whitespace around header names is stripped:

```csv
Latitude,Longitude
23.03,72.58
12.9789,77.5917
```

Exit codes:

| Code | Meaning                                   |
| ---- | ----------------------------------------- |
| 0    | Success                                   |
| 1    | Invalid CSV (missing columns, empty file) |
| 2    | Usage error (e.g. file does not exist)    |

## Large-print Google Slides

[`apps_script/large_print_slides/Code.gs`](apps_script/large_print_slides/Code.gs)
is a Google Apps Script that makes a Google Slides deck easier to read for people
with visual impairments. It is separate from the Python CLI above and runs inside
Google, not with `uv`.

Running it **edits the deck in place**:

- Ungroups grouped items that contain text, so their boxes can be resized.
- Sets all slide text (text boxes, placeholders, tables) to **36pt** and turns
  off "shrink text on overflow".
- Removes the gaps between paragraphs in text boxes: blank lines go, and the
  space above and below each paragraph is set to 0. Each paragraph and bullet
  still starts on its own line.
- Uses the whole slide, right up to the edges: no margin is kept.
- Grows each text box into the free space to its right and below it.
- Keeps each text box's text on one slide. When a box doesn't fit, the items
  after it move to a new slide titled "… (cont.)" to make room. If other text
  comes before it, the box itself moves there whole. A box's text is split
  across slides only if it is too long for a slide on its own.
- Gives each large picture or linked chart its own slide titled "… (figure)",
  scaled to fill it.
- Moves items down so enlarged text doesn't overlap what's below it. Items
  pushed off the bottom go onto a "… (cont.)" slide. Items layered on purpose,
  such as a caption over a photo, are left as they are.
- Shows a summary listing slides to check by hand.

### Install (once per deck)

1. Open the deck and choose **Extensions → Apps Script**.
2. Replace the contents of `Code.gs` with this repo's `Code.gs` and save.
3. Optional, to limit the script to the open deck: in **Project Settings**, tick
   "Show appsscript.json manifest file in editor", then replace `appsscript.json`
   with this repo's copy.
4. Reload the deck. An **Accessibility** menu appears.

### Run

Choose **Accessibility → Make large print (36pt)** and confirm. Google asks for
permission the first time.

To also remove the background colour from text boxes, choose **Accessibility →
Make large print, no text box backgrounds** instead. This makes solid
backgrounds on text boxes transparent. Text colours aren't changed. After
removing each background, the script compares every text colour in the box with
what's behind it: another shape, or the slide background. The summary lists any
box whose contrast is below 4.5:1 (the WCAG AA level), or that sits over a
picture or gradient it can't check. Shapes without text, table cells and borders
are left as they are. To undo, use **File → Version history**. It is safe to
run again: finished slides don't change.

### Limits

- **Text in pictures and charts.** The script can't read text inside pictures or
  charts. It enlarges them as far as the slide allows and lists every one for you
  to check. If a chart's labels are still small, remake it with bigger fonts.
  Linked charts are treated like pictures, and their source spreadsheet isn't
  touched.
- **Small pictures.** Pictures smaller than 5% of the slide are treated as icons
  or logos and left in place.
- **Estimated fit.** Apps Script can't measure rendered text, so whether text
  fits is estimated, with a 10% safety margin. If text still clips or overlaps,
  raise `AVG_CHAR_WIDTH_EM` or `TEXT_HEIGHT_SAFETY` at the top of `Code.gs`.
- **Grouping is lost.** Groups that contain text are ungrouped. Groups holding
  only pictures stay grouped and are flagged.
- **Items flagged, not changed.** Rotated boxes, WordArt and tables too tall for
  the slide are listed in the summary but not resized or split.
- **Not changed.** Speaker notes, masters and layouts.
- **Continuation slides.** Moving items to keep a box's text together can
  leave a slide shorter than before and add more slides. Continuation slides
  keep a copy of the original slide's speaker notes. Numbered lists that are
  split may restart at 1.
- **Run time.** Apps Script stops a run after 6 minutes. For very large decks the
  script stops early and asks you to run it again.

## Development

| Task                 | Command                                |
| -------------------- | -------------------------------------- |
| Run tests + coverage | `uv run pytest`                        |
| Lint                 | `uv run ruff check .`                  |
| Format               | `uv run ruff format .`                 |
| Type-check           | `uv run ty check`                      |
| Apps Script tests    | `node --test apps_script/large_print_slides/Code.test.js` |
| All hooks            | `uv run pre-commit run --all-files`    |
| Add a dependency     | `uv add <package>`                     |
| Add a dev dependency | `uv add --dev <package>`               |
| Upgrade the lockfile | `uv lock --upgrade`                    |
| Update hook versions | `uv run pre-commit autoupdate`         |

Commit `pyproject.toml` and `uv.lock` together. Pre-commit runs ruff, ty and
`uv lock` on every commit, and the test suite on every push.

CI (`.github/workflows/ci.yaml`) runs ruff and then installs dependencies from
`uv.lock` (failing if the lockfile is out of date). Finally it runs ty and
pytest, then the Apps Script tests with Node. It needs no secrets.

Dependabot (`.github/dependabot.yml`) opens weekly PRs. Minor and patch updates
are grouped into one PR for runtime dependencies, one for dev dependencies and
one for GitHub Actions. Each major update gets its own PR. Pre-commit hook
versions aren't covered here; update them with `uv run pre-commit autoupdate`.

## Project layout

```text
apps_script/large_print_slides/
  Code.gs           # Google Slides large-print script (Apps Script)
  appsscript.json   # its manifest (scopes)
  Code.test.js      # Node tests for its layout and text-fit helpers
src/geometry_logic/
  num_tiles.py      # CLI entry point: load the CSV, count unique tiles
  tiles.py          # point -> tile name
tests/
  conftest.py       # shared fixtures
  test_num_tiles.py
  test_tiles.py     # golden values from fathom-pyutils
pyproject.toml      # project metadata, dependencies and tool config
uv.lock             # pinned dependency versions
```
