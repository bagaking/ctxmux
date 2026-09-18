"""Recompute the sustained block-write gate from a sealed Farm report."""

import argparse
import hashlib
import json
import math
from pathlib import Path


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def counter_delta(before, after, key):
    start, end = before[key], after[key]
    require(type(start) is int and type(end) is int and 0 <= start <= end,
            f"{key} is absent or went backwards")
    return end - start


def write_verdict(before, after, population):
    """Use the two endpoints where the original fixture bytes were committed."""
    require(type(population) is int and before["runs"] == after["runs"] == population > 0,
            "commit endpoints do not cover the original population")
    previous, current = before["owner"], after["owner"]
    require(all(type(previous[key]) is int and previous[key] == current[key] > 0
                for key in ("pid", "start_ticks")), "the daemon owner changed within the window")
    start, end = before["monotonic"], after["monotonic"]
    require(all(type(value) in (int, float) and math.isfinite(value) for value in (start, end))
            and 0 <= start < end, "the commit endpoints do not bound a measured time window")
    committed = counter_delta(before, after, "original_bytes")
    written = counter_delta(previous, current, "write_bytes")
    cancelled = counter_delta(previous, current, "cancelled_write_bytes")
    require(committed > 0 and written > 0, "sustained output requires positive committed and written bytes")
    return {
        "status": "pass" if written <= 3 * committed else "fail",
        "window_seconds": end - start,
        "committed_original_bytes": committed,
        "daemon_write_bytes": written,
        "daemon_cancelled_write_bytes": cancelled,
        "written_per_committed_byte": written / committed,
    }


def check_report(report, role, expected_daemon):
    require(isinstance(report, dict) and "arms" in report,
            "the summary lacks matched commit-window records")
    require(report["archive"]["release"] == "verified_removed",
            "the Farm archive has no verified release receipt")
    require(report["identities"][role]["ctxmuxd"] == expected_daemon,
            "the executed daemon differs from the selected artifact")
    arm = report["arms"][role]
    population = report["workload"]["population"]
    required = ("active", "mixed", "sustained", "shared_probe", "independent_probe",
                "first_close", "cleanup", "same_owner_reuse")
    require(arm["population"] == arm["accepted"] == arm["first_pass"] == population
            and all(arm["checks"][key] is True for key in required),
            "the original lifecycle, byte or probe checks failed or are missing")
    require(isinstance(arm.get("storage_window"), dict), "same-window committed counters are missing")
    window = arm["storage_window"]
    verdict = write_verdict(window["before"], window["after"], population)
    require(all(window[key] == verdict[key]
                for key in ("committed_original_bytes", "daemon_write_bytes",
                            "daemon_cancelled_write_bytes")),
            "recorded totals disagree with the original counters")
    return verdict


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path, help="sealed Farm pair-summary.json")
    parser.add_argument("--role", required=True, help="executed role in the archive")
    parser.add_argument("--daemon-sha256", required=True)
    args = parser.parse_args()
    try:
        require(len(args.daemon_sha256) == 64 and all(char in "0123456789abcdef"
                    for char in args.daemon_sha256), "expected a lowercase daemon SHA-256")
        raw = args.report.read_bytes()
        receipt = args.report.with_name("report.sha256").read_text().splitlines()
        digest = hashlib.sha256(raw).hexdigest()
        require(f"{digest}  {args.report.name}" in receipt,
                "the report does not match its archive digest")
        result = check_report(json.loads(raw), args.role, args.daemon_sha256)
    except (ValueError, TypeError, KeyError, OSError) as error:
        result = {"status": "unqualified", "reason": str(error)}
    print(json.dumps({"scope": "sustained-daemon-block-writes", "role": args.role,
                      "daemon_sha256": args.daemon_sha256, **result}, indent=2))
    return {"pass": 0, "fail": 1, "unqualified": 2}[result["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
