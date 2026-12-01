# AI use and validation disclosure (DS 6021)

## Tools
GitHub Copilot (agent mode in VS Code). The underlying model name is not exposed by the tool.

## What AI generated
| File | AI contribution |
|---|---|
| `src/prep.py`, `src/datasets.py`, `src/modeling.py`, `tests/test_prep.py` | Drafted in full |
| `tools/nbutil.py`, `tools/build_eda_notebook.py`, `tools/build_nb02/03/04_*.py` | Drafted in full |
| `notebooks/01_eda.ipynb` to `04_rq3_*.ipynb` | Generated from the build scripts (code and interpretation text), executed by the AI with `nbconvert` |
| `README.md`, `AGENTS.md`, `.gitignore`, `requirements.txt`, `docs/LEAKAGE_AND_DESIGN.md` | Drafted by the AI from executed output |

The research questions were written by the team. Every design choice below was proposed by the AI and has NOT been reviewed by the team: 365-day horizon, 90-day supplementary prediction time, 30-day TMDb/BOM date tolerance, chronological split years, the major/top-5 festival substring lists, hyperparameter grids, the K-means parsimony rule (k=5), and feature lists. LightGBM was not used; CatBoost was an optional extra.

## Validation performed
1. Every notebook was executed top to bottom with `nbconvert --execute`; all code cells ran with 0 errors (checked programmatically). Reruns with the same seeds gave identical metrics.
2. `pytest tests/` (4 synthetic tests): date cleaning, festival as-of cutoff, one row per film, genre parsing.
3. In-notebook assertions: merge cardinality (`validate=`), no leaky columns in feature lists, no outcome columns in clustering features, and festival counts for 300 sampled films recomputed independently against the cutoff.
4. Leakage controls: preprocessing inside sklearn Pipelines fit on training rows only; tuning on a validation period; test scored once; whole-record summary columns dropped.
5. Baselines (prevalence / training mean, metadata-only) and bootstrap CIs for every comparison.
6. Numbers in the interpretation text and README were compared with executed output; one mismatch (ARI 0.50 vs 0.65) was found and fixed.
7. The original MLproject snapshot was not modified; data is read via a git-ignored symlink.

## Not yet validated (team TODO)
- No independent human recomputation of counts or spot checks against raw CSVs.
- Column semantics (`us_theatrical`, `first_theatrical`) were inferred from names and the source README.
- "No US release" means not recorded, not confirmed absent.
- Box Office Mojo coverage and selection bias in RQ2.
- About 800 RQ1 positives fall 0-7 days after the festival (sensitivity check included, unresolved).
- `windows.csv` is truncated at 32 MiB and unused; `inputs/` stubs are empty.
- Cluster names in RQ3 are descriptive labels, not validated categories.

## Per-notebook log
| Date | File | Prompt summary | Human reviewer | Result |
|---|---|---|---|---|
| 2026-11 | `01_eda.ipynb`, `src/prep.py` | Build repo + EDA + leakage review | _pending_ | _pending_ |
| 2026-12 | `02`-`04` notebooks, `src/datasets.py`, `src/modeling.py` | Implement and execute three research notebooks | _pending_ | _pending_ |
