# COMMENTS.DONE.141 — M27/P4

- **141-1 (Low, process) — resolved.** The two unpushed commits were re-split as plan §10 asks:
  `bdb445166` carries the code, its unit tests and the import count 1033, so it passes
  `TheSweepFindsEveryDllImport` on its own; `aaecc8b73` carries the two broker tests. The final tree is identical to
  the reviewed tip `1adce5d87` (`git diff 1adce5d87 aaecc8b73` is empty).

## Docs round (uncommitted Stage 4 rule texts)

- **141-D1 (Low) — resolved.** PLAN §15 names the ledger, `DOTNET-PORT-DECISIONS.md` outside the repo (STATUS.md:328), confirms 653 against its last row (652), drafts row 653 in its seven columns and the "Amended by row 653" note for row 300, for the owner to apply; the ledger was read, not edited.
- **141-D2 (Low) — resolved.** Row 653 and row 300's note supersede only choice (c), "the OptionsBuilder for every record"; pins, header copy and `finally` frees stand; FM §A4 and CL:411 both cite "ledger 653, proposed, superseding ledger 300's every-record build".
- **141-D3 (Low) — resolved.** FM §A2 category 2 now says each handle is freed in a `finally` once the call that copies it has returned (the table below), true of PSM:303-319 and :243-248.
- **141-D4 (Low) — resolved.** Row 653 gives the 1 KiB numbers (laptop −3.4% / +0.9%, cloud −2.0% / +2.7%) with the four later laptop sessions at 430,995–434,442, "not settled"; no "within noise".
- **141-D5 (Low) — resolved.** The Python note cites `python/_confluentkafka.c:2487-2542` and lists the header block (:2493-2509) first.
- **141-D6 (Low) — resolved.** Row 300 takes the supersession form: its Status becomes "Superseded by 653", as for 597/598 → 608 and 139 → 140. Row 653's ID ends "; supersedes 300" and its notes end "Supersedes 300."; the amendment note and both "stand" clauses are gone.
- **141-D7 (Low) — resolved.** Row 653 is Agreed, dated 2026-12-28, quoting "Agreed, keep it". FM:739 and CL:411 cite plain "ledger 653". PLAN §15 drops the ", proposed" instruction and says the owner adds 653 and sets 300's Status together with this commit. The Python note's "(§6, 141-D4)" is replaced by the facts.
