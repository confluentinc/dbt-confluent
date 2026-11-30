# Markdown Link Rules

Rules for references between the repo's documents (`README.md`, `MATERIALIZATIONS.md`, `CHANGELOG.md`,
`CONTRIBUTING.md`, `RELEASING.md`, ...) and for files that feed them, such as the towncrier fragments in `changes/`.

## Inter-document references must be formal links
  1. Any reference from one repo document to another, or to a section within one, must be a formal Markdown link:
     `[text](relative/path.md#anchor)`. GitHub does not auto-link bare filenames or `file.md#anchor` text, so
     `See MATERIALIZATIONS.md#schema-drift-detection` renders as plain text.
  2. Prefer a link to the specific section over a link to the whole file, e.g.
     `[MATERIALIZATIONS.md#schema-drift-detection](MATERIALIZATIONS.md#schema-drift-detection)`.
  3. Paths are relative to the file containing the link, not the repo root, **except in towncrier fragments**
     (`changes/*.md`): their text is inserted into the root-level `CHANGELOG.md`, so fragment links are written
     relative to the repo root (`[MATERIALIZATIONS.md#function](MATERIALIZATIONS.md#function)`, never
     `../MATERIALIZATIONS.md#function`, which would point outside the repository once rendered in the changelog).
  4. Links that point at the section by name (`see the "Foo" section in X.md`) must still include the link, and the
     named heading must still exist. Renaming or removing a heading means updating every link and mention of it.
  5. Mentions inside code spans or fenced code blocks never render as links. That is fine for file names used as
     file names (e.g. "compiles fragments into `CHANGELOG.md`"), but not for a reference the reader is meant to follow.

## Verify anchors against GitHub, not the editor preview
  1. VS Code's Markdown preview auto-links bare filenames and is more forgiving than GitHub, so a document that looks
     right in the preview can still be broken on GitHub. Do not treat the preview as verification.
  2. GitHub derives a heading's anchor by lowercasing it, dropping punctuation other than hyphens, and replacing each
     space with a hyphen. Spaces are not collapsed, so `Materialized Table: Evolution / State Impact` becomes
     `materialized-table-evolution--state-impact` (note the double hyphen). Duplicate headings get `-1`, `-2` suffixes.
  3. Every `#anchor` you add or touch must match the slug of an existing heading in the target file.

## The changelog is generated
  1. `CHANGELOG.md` is compiled by towncrier from fragments in `changes/`. A fix to a changelog entry for an
     unreleased change belongs in its fragment; edit `CHANGELOG.md` directly only for already-released entries.
  2. Changelog fragments follow the same link rules as any other document, with the path exception above: they are
     resolved as if they were already in the root-level `CHANGELOG.md`.

## Checking before raising a pull request
  1. Before raising a PR, search every changed `.md` file and every added `changes/` fragment for bare references to
     other repo documents, e.g. `grep -nE '(README|CHANGELOG|CONTRIBUTING|RELEASING|MATERIALIZATIONS)(\.md)?' <file>`,
     and confirm each hit is either inside a formal link, or a code-formatted file name that isn't meant to be followed.
  2. Confirm every new or edited `#anchor` against the target's headings, per the section above.
