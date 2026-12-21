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

## Large-print Google Docs

[`apps_script/large_print_docs/Code.gs`](apps_script/large_print_docs/Code.gs) is
a Google Apps Script that makes a Google Doc easier to read for people with visual
impairments. It is separate from the Python CLI above and runs inside Google, not
with `uv`.

Running it **edits the Doc in place**, on every document tab:

- Sets page margins to 0.5 inch on all sides.
- **Deletes all headers, footers and footnotes.** Removing a footnote also
  removes its number from the text.
- Sets all text, including headings, lists, tables and equations, to **36pt**.
  Heading styles are kept, so screen readers still announce headings.
- Removes the gaps between paragraphs: blank lines go, and the space before and
  after each paragraph is set to 0.
- Scales images up to the page width, keeping their shape.
- Shows a summary of what to check by hand. Each item is identified by the
  nearest text, for example `Near "Quarterly results for…": Table has 5 columns…`.

Text flows onto new pages by itself, so nothing needs to be resized to fit or
split.

### Install (once per Doc)

1. Open the Doc and choose **Extensions → Apps Script**.
2. Replace the contents of `Code.gs` with this repo's
   `apps_script/large_print_docs/Code.gs` and save.
3. Optional, to limit the script to the open Doc: in **Project Settings**, tick
   "Show appsscript.json manifest file in editor", then replace `appsscript.json`
   with this repo's copy.
4. Reload the Doc. An **Accessibility** menu appears.

### Run

Choose **Accessibility → Make large print (36pt)** and confirm. Google asks for
permission the first time. To undo, including getting deleted headers, footers
and footnotes back, use **File → Version history**.

### Limits

- **Images.** Text inside images can't be read or resized. Every enlarged image is
  listed for you to check. Images smaller than 5% of the page are treated as
  icons and left as they are.
- **Items flagged, not changed.** Tables with more than 3 columns, drawings, and
  items Apps Script can't read (such as charts and smart chips) are listed in
  the summary. An equation is listed only if part of it couldn't be set to
  36pt.
- **Not changed.** Background colours, highlighting, fonts, line spacing and
  alignment.
- **Blank lines kept.** Docs won't let the last paragraph of the document or of
  a table cell be deleted, so a blank line there stays. Blank lines made with
  Shift+Enter inside a paragraph also stay.
- **Headers.** Only each tab's main header and footer are removed. If a Doc uses
  a different first-page header, check it.

## Development

| Task                 | Command                                |
| -------------------- | -------------------------------------- |
| Run tests + coverage | `uv run pytest`                        |
| Lint                 | `uv run ruff check .`                  |
| Format               | `uv run ruff format .`                 |
| Type-check           | `uv run ty check`                      |
| Apps Script tests    | `node --test apps_script/*/Code.test.js` |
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
apps_script/large_print_docs/
  Code.gs           # Google Docs large-print script (Apps Script)
  appsscript.json   # its manifest (scopes)
  Code.test.js      # Node tests for its pure helpers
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
