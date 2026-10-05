# Excluding raters from a week's quality metrics

Use this when some raters' work must not count in the Quality Dashboard for a given week, for
example raters still in **training** who work in the same queues as production raters.

You never edit the raw export: keep uploading it exactly as downloaded. Instead, add one small
**exclusion file** to the same week folder.

## 1. Name and place

- Put the file in the **same week folder** as that week's raw data (e.g. `WE 2026.09.25`).
- Name it `_exclusion.csv` or `_exclusion.xlsx`. Anything starting with `exclusion` works
  (e.g. `_exclusion_WE0925.xlsx`), but don't put the raw-file keywords of your project (like `HA`)
  in the name.
- One file per week. It applies to every raw file of that week only.

## 2. Content

Either of these works:

- **Just the IDs**: one column with the SRT IDs to exclude. A header (e.g. `SRT ID`) is optional.
- **Your roster as-is**: e.g. a copy of the roster's Data tab, with the SRT ID column **and** a role
  column (`Role`, `Status`, `Stage`, ...). Only the rows whose role is **Training** are used; every
  other row (Production, Termed, ...) is ignored. You don't need to filter the roster yourself.

IDs can be plain numbers, start with `'` or `#`, or be CrowdGen UUIDs.

If the file has several ID-like columns, name the right one `SRT ID`.

## 3. Watch out for Excel

Long SRT IDs typed or pasted into Excel as numbers can get truncated (shown as `6.15564E+13`, or with
the last digits turned into `0`). Store the IDs as text, or keep the `'` prefix. If an ID to exclude is
broken, the pipeline **does not process the week** and the ingestion report says which IDs to fix,
so the trainees never slip back into the metrics unnoticed.

## 4. Changes and past weeks

- Adding, changing or removing the file re-processes that week automatically on the next run.
- To fix a past week, put (or update) the file in that week's folder.
- When a rater moves to production, just leave them out of the next week's file.

## 5. Checking the result

The ingestion report next to the raw file (`<rawfile>_report_<timestamp>.txt`) always says
whether an exclusion file was provided for that week (`Exclusion file :` line), and has a
**RATER EXCLUSION FILE** section with:

- which column was read as IDs and which as role;
- how many rows were excluded, and the list of excluded SRT IDs found in the data;
- IDs of the file that never appear in the data. That's usually a typo, or simply a trainee with
  no audited work that week.
