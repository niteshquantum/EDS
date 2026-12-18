# EDS historical generation on Windows

## Setup after the merge to main

Install Git and Python 3.12. In PowerShell, enter your repository URL when prompted.

```powershell
$repo = Read-Host 'Git repository URL'
git clone --branch main --single-branch $repo EDS-work
Set-Location .\EDS-work\EDS
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e '.[dev]'
```

Run all commands from the inner `EDS` directory containing `generate.py` and `pyproject.toml`.
If activation is unavailable, replace `python` with `.\.venv\Scripts\python.exe` in the install
and run commands. The editable install reads dependencies from `pyproject.toml`.

## Generate

Choose one command. Start with a January run. Both date endpoints are inclusive.

```powershell
python generate.py --config docs/generation/retail-30d.yaml
python generate.py --config docs/generation/healthcare-30d.yaml
python generate.py --config docs/generation/retail-181d.yaml
```

**Diagnostic only.** The six-month Healthcare run produces invalid dates in June.
Do not use it as a historical baseline until the date rules are resolved.

```powershell
python generate.py --config docs/generation/healthcare-181d.yaml
```

A successful run prints `Status: COMPLETED` and `Stages completed: 4/4`.
Check the exit code with `$LASTEXITCODE`. Zero means success.

### Run again without losing data

The runner creates `project_dir` and its missing parents. It refuses **any existing target**,
including an empty directory or a file. Keep failed projects for diagnosis. For a second run,
copy the template, edit just the output path and save as UTF-8 with or without a BOM.

```powershell
Copy-Item docs/generation/retail-30d.yaml ./my-retail.yaml -Confirm
notepad ./my-retail.yaml
```

For example, set `project_dir: ./output/retail-30d-run02`. Do not pre-create that folder.

```powershell
python generate.py --config ./my-retail.yaml
```

The demos use fixed paths relative to the current directory. Run them in fresh working
directories if `my-shop` or `my-hospital` already exists.

## Customize a batch

- Set `start_date` and `end_date` as quoted ISO dates, e.g. `'2026-01-01'` and `'2026-01-30'`.
  Keep `mode: batch`. Both domains have January 1, 2026 lower bounds in some generators.
- Set integer `seed` (default 42) and a fresh `project_dir` in the batch YAML.
  These override the platform seed and output directory. Relative paths use the working directory.
- The runner reads `simulation.yaml` and the selected domain subfolder under
  `domain_config_dir`. It validates domain settings before creating the project.
  To customize counts, copy the configuration tree and point your batch YAML to the copy.

```powershell
$custom = "./output/configs-$([guid]::NewGuid())"
New-Item -ItemType Directory -Path ./output -Force | Out-Null
Copy-Item -LiteralPath ./configs -Destination $custom -Recurse
Write-Host "Use domain_config_dir: $custom"
```

Edit the relevant files inside the copy. Population fields in the batch YAML are ignored.

| Domain file | Fields and current defaults |
| --- | --- |
| retail/customers.yaml | customer_count 1000 |
| retail/master_data.yaml | product_count 1000 |
| retail/evolution.yaml | new_customers_per_day 5, active_customer_rate 0.02 |
| healthcare/healthcare_patients.yaml | patient_count 1000 |
| healthcare/healthcare_providers.yaml | provider_count 50 |
| healthcare/healthcare_evolution.yaml | new_patients_per_day 5, active_patient_rate 0.02 |

Growth starts on day two. Expect 1,145 customers or patients after 30 days and 1,900
after 181 days with these defaults.

## Inspect Parquet

Set the project path to match the YAML. The scheduler counts repeated writes.
Sum the final file heights to count stored rows.

```powershell
$project = './output/healthcare-30d'
Get-Content "$project/state.json"
Get-ChildItem "$project/data/*.parquet"
python -c "import sys, pathlib, polars as pl; files=sorted(pathlib.Path(sys.argv[1]).glob('*.parquet')); counts={p.stem:pl.read_parquet(p).height for p in files}; print(counts); print(len(files), 'files,', sum(counts.values()), 'rows')" "$project/data"
python -c "import sys, polars as pl; print(pl.read_parquet_schema(sys.argv[1]))" "$project/data/patients.parquet"
```

For Retail, substitute `customers.parquet` for `patients.parquet`. Expect 39 Retail or
35 Healthcare files. Review the project state date and all four completed stages.

## Prior test failures by triage owner

The last broader run had 1,643 passes and 44 failures. These are assigned by test area.
The underlying causes may cross domains, especially shared uniqueness checks.

| Owner | Failures | First checks |
| --- | ---: | --- |
| Shared framework | 9 | Platform domain discovery, dependency boundaries, project/run validation and scheduler errors |
| Retail | 28 | Runner and temporal tests (6), customers (5), checkout and carts (4), downstream commerce and validation (13) |
| Healthcare | 7 | Additional generators and schema checks detailed below |

## Healthcare developer handover

- The January template with seed 42 completed all 30 dates with 1,145 patients, 50 providers,
  6,412 encounters and 94,154 stored rows in 35 files. Repeat with a fresh path.
- Under `eds/domains/healthcare/generators/`, the patient, allergy, insurance, provider
  and specialty generators use January 1, 2026 as a lower bound. Insurance expiry also
  uses June 1. Check `patients/insurance_generator.py:27-34`.
- `encounters/encounter_generator.py:57-59`, `billing/billing_generator.py:35-36` and
  `billing/claim_generator.py:32-33` cap dates at June 1. In the verified 181-day batch,
  2,765 discharges and 4,029 bills preceded admission. All affected values were June 1
  for June 2-30 admissions. Define how events extending past the simulation end should
  be handled before changing these rules.
- `eds/domains/healthcare/temporal/rules.py:14-19` returns an empty issue list.
  Check discharge versus admission and join billing to encounters by encounter_id to
  check billing dates. Check claim processing against submission too.
- Seven previous failures in `eds/tests/test_healthcare_additional.py` involved Polars
  string-to-date conversion for lab results, radiology reports, medication administration,
  admissions, discharge summaries, referrals and the combined schema test.
  Reproduce with `python -m pytest -q eds/tests/test_healthcare_additional.py`.
