#!/usr/bin/env python3
"""Build artifacts/verification-summary.json from a verify.sh run."""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = REPO_ROOT / "artifacts"


def parse_test_output(text: str) -> dict:
    ran = 0
    match = re.search(r"Ran\s+(\d+)\s+tests?\s+in\s+([0-9.]+)s", text)
    if match:
        ran = int(match.group(1))
        duration = float(match.group(2))
    else:
        duration = 0.0
    status = "passed" if re.search(r"^OK\b", text, re.MULTILINE) else "failed"
    failures = len(re.findall(r"^FAIL:", text, re.MULTILINE))
    errors = len(re.findall(r"^ERROR:", text, re.MULTILINE))
    return {"tests_run": ran, "duration_seconds": duration, "status": status,
            "failures": failures, "errors": errors}


def main() -> int:
    test_output = (ARTIFACTS / "test-output.txt").read_text(encoding="utf-8", errors="replace")
    test_info = parse_test_output(test_output)
    benchmark = json.loads((ARTIFACTS / "verification-benchmark.json").read_text(encoding="utf-8"))
    demo_output_path = ARTIFACTS / "demo-output.txt"
    demo_exit = 0
    demo_meta = ARTIFACTS / "demo-exit.txt"
    if demo_meta.exists():
        demo_exit = int(demo_meta.read_text(encoding="utf-8").strip() or "1")

    contract = benchmark["contract"]
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "command": "python3 -m unittest discover -s tests -v",
        "exit_code": 0 if test_info["status"] == "passed" and demo_exit == 0 else 1,
        **test_info,
        "contracts": {
            "duplicate_sequences": contract["duplicate_sequences"],
            "sequence_gaps": contract["sequence_gaps"],
            "uncommitted_records_visible": contract["uncommitted_records_visible"],
            "recovery_limit_seconds": contract["recovery_limit_seconds"],
        },
        "benchmark_verification": benchmark,
        "demo_command": "python3 demo.py",
        "demo_exit_code": demo_exit,
        "demo_output_tail": demo_output_path.read_text(encoding="utf-8", errors="replace")[-2000:]
        if demo_output_path.exists() else "",
        "verify_script": "./scripts/verify.sh",
    }
    (ARTIFACTS / "verification-summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps({
        "status": summary["status"],
        "tests_run": summary["tests_run"],
        "contracts": summary["contracts"],
        "demo_exit_code": demo_exit,
        "summary": str(ARTIFACTS / "verification-summary.json"),
    }, ensure_ascii=False, indent=2))
    return summary["exit_code"]


if __name__ == "__main__":
    sys.exit(main())
