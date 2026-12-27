"""Verify CSV numerical coverage metrics and compatibility classifications against reports."""

import csv
import re
from collections import defaultdict
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT_DIR / "docs" / "reports" / "GLOBAL_EXPORT_COVERAGE_2015_2023.csv"
SUMMARY_MD_PATH = ROOT_DIR / "docs" / "reports" / "GLOBAL_EXPORT_COVERAGE_SUMMARY.md"
COMPAT_MD_PATH = ROOT_DIR / "docs" / "reports" / "HS_CLASSIFICATION_COMPATIBILITY.md"

EXPECTED_8542_REGIME = {
    "H2": "8542_H2_LEGACY",
    "H3": "8542_PRE2017_H3_H4",
    "H4": "8542_PRE2017_H3_H4",
    "H5": "8542_POST2017_H5_H6",
    "H6": "8542_POST2017_H5_H6",
}


def expected_status(cmd: str, year: int) -> str:
    """Return the expected reconciled compatibility status for a commodity and year."""
    if cmd in ("151211", "151219", "2709"):
        return "compatible_1to1"
    if cmd in ("3102", "3105"):
        return "compatible_4digit_H2_H6"
    if cmd == "8542":
        if year in (2015, 2016):
            return "pre2017_H3_H4 (H2 excluded)"
        if year == 2017:
            return "split_regime_transition_2017"
        if year == 2018:
            return "post2017_H5_H6 (minor legacy)"
        return "post2017_H5_H6 (primary)"
    raise AssertionError(f"Unexpected cmd_code: {cmd}")


def main() -> None:
    """Verify CSV rows, compatibility regimes, and Markdown summary metrics."""
    with CSV_PATH.open(encoding="utf-8") as handle:
        csv_rows = list(csv.DictReader(handle))
    assert len(csv_rows) == 6244, f"Expected 6244 CSV rows, got {len(csv_rows)}"

    by_cy: dict[tuple[str, int], list[dict[str, str]]] = defaultdict(list)
    for row in csv_rows:
        cmd = row["cmd_code"]
        year = int(row["year"])
        cls = row["classification_code"]
        exp_status = expected_status(cmd, year)
        assert row["hs_status"] == exp_status, (cmd, year, row["hs_status"], exp_status)

        if cmd in ("151211", "151219", "2709"):
            assert row["hs_regime"] == "H2_H6_1TO1"
            assert row["hs_compatible_included"] == "True"
        elif cmd in ("3102", "3105"):
            assert row["hs_regime"] == "H2_H6_4DIGIT_HEADING"
            assert row["hs_compatible_included"] == "True"
        elif cmd == "8542":
            assert row["hs_regime"] == EXPECTED_8542_REGIME[cls], (year, cls, row["hs_regime"])
            if year in (2015, 2016):
                exp_inc = "True" if cls in ("H3", "H4") else "False"
            else:
                exp_inc = "True" if cls in ("H5", "H6") else "False"
            assert row["hs_compatible_included"] == exp_inc, (
                year,
                cls,
                row["hs_compatible_included"],
            )

        by_cy[(cmd, year)].append(row)

    summary_md = SUMMARY_MD_PATH.read_text(encoding="utf-8")
    compat_md = COMPAT_MD_PATH.read_text(encoding="utf-8")

    assert "split_regime_transition_2017" in summary_md
    assert "split_regime_transition_2017" in compat_md
    assert "Quantity estimated" in summary_md and "Net weight estimated" in summary_md
    assert "Quantity estimated" in compat_md and "Net weight estimated" in compat_md

    pat = re.compile(
        r"^\|\s*(\d+)\s*\|\s*(\d{4})\s*\|\s*\w+\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|\s*(\d+)\s*\|\s*"
        r"\$([0-9,]+\.\d{2})\s*\|\s*(\d+)\s*\|\s*([0-9.]+)%\s*\|\s*([^|]+?)\s*\|",
        re.M,
    )
    matches = pat.findall(summary_md)
    assert len(matches) == 54, f"Expected 54 table rows, got {len(matches)}"

    for cmd, y_s, n_tot_s, n_comp_s, n_inc_s, val_s, k90_s, cov_s, status_s in matches:
        year = int(y_s)
        rs = by_cy[(cmd, year)]
        assert int(n_tot_s) == len(rs)
        assert status_s == expected_status(cmd, year), (cmd, year, status_s)

        comp = [r for r in rs if r["hs_compatible_included"] == "True"]
        incomp = [r for r in rs if r["hs_compatible_included"] == "False"]
        assert int(n_comp_s) == len(comp), (cmd, year)
        assert int(n_inc_s) == len(incomp), (cmd, year)

        comp_sorted = sorted(comp, key=lambda r: float(r["primary_value_usd"]), reverse=True)
        tot = sum(float(r["primary_value_usd"]) for r in comp_sorted)
        assert f"{tot:,.2f}" == val_s, (cmd, year, tot, val_s)

        cum = 0.0
        k90 = 0
        cov = 0.0
        for idx, r in enumerate(comp_sorted, start=1):
            cum += float(r["primary_value_usd"])
            if cum / tot >= 0.90:
                k90 = idx
                cov = cum / tot
                break

        assert int(k90_s) == k90, (cmd, year, k90_s, k90)
        assert f"{cov * 100:.2f}" == cov_s, (cmd, year, cov_s, cov)
        for r in comp:
            assert int(r["min_exporters_90pct_compatible"]) == k90
            assert f"{float(r['achieved_coverage_compatible']) * 100:.2f}" == cov_s

    print("All 6,244 CSV rows, compatibility regimes/statuses, and 54 summary rows verified!")


if __name__ == "__main__":
    main()
