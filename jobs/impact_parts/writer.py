# Saves the impact report as impact.json and impact_by_promo.csv under evidence/findings/<env>/.
import csv  # writes the per-promotion CSV
import json  # writes the report JSON
import os  # folder creation and path joining


def write_report(s, report: dict, rows: list[dict]) -> None:  # saves the JSON and CSV and prints the JSON
    """Writes impact.json and impact_by_promo.csv to the findings folder and prints the JSON report."""
    out_dir = os.path.join(s.evidence_dir, "findings", s.env)  # evidence folder for this environment
    os.makedirs(out_dir, exist_ok=True)  # creates it if needed
    with open(os.path.join(out_dir, "impact.json"), "w") as f:  # the report file
        json.dump(report, f, indent=2, default=str)  # writes the report
    with open(os.path.join(out_dir, "impact_by_promo.csv"), "w", newline="") as f:  # the per-promotion file
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))  # one column per field
        w.writeheader()  # header row
        w.writerows(rows)  # one row per promotion
    print(json.dumps(report, indent=2, default=str))  # shows the report to the operator
