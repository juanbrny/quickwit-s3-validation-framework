"""
Layer 2 (docs/background/02_test_methodology.md): scripted, functional checks of the
specific S3 behaviors Quickwit's `storage.s3.*` config knobs exist to route
around (docs/background/01_s3_interaction_analysis.md section 2).

Each check returns (passed: bool, detail: str). `probe_flavor()` tries the
built-in Quickwit flavors in order and reports the first one that
gets every check passing, mirroring exactly how a user would pick
`storage.s3.flavor: <x>` in their own config.
"""
from __future__ import annotations

import uuid
from pathlib import Path

from .qw_s3_client import (
    AUTO_PROBE_ORDER,
    QwS3Client,
    QwS3Config,
    equivalent_flavors,
    flavor_note,
    flavor_signature,
)


def check_path_style_addressing(client: QwS3Client, bucket: str,
                                prefix: str = "compat") -> tuple[bool, str]:
    key = f"{prefix}/path-style-{uuid.uuid4().hex}.txt"
    res = client.put_split(bucket, key, b"path-style-check")
    return res["ok"], res.get("error", "ok")


def check_multipart_upload(client: QwS3Client, bucket: str,
                           prefix: str = "compat") -> tuple[bool, str]:
    """
    Goes through client.put_split(), which respects
    cfg.disable_multipart_upload -- exactly like Quickwit's own storage
    layer would. For a flavor that disables multipart (e.g. gcs), this
    means the check exercises (and must pass) the single-PutObject fallback
    for a large object instead of raw multipart, since that's what Quickwit
    would actually do in that configuration. For flavors that don't disable
    it, this forces the multipart code path with a small part-size override
    so we don't move 5GB in a compat check.
    """
    key = f"{prefix}/multipart-{uuid.uuid4().hex}.split"
    payload = uuid.uuid4().bytes * (12 * 1024 * 1024 // 16)  # 12MB
    if client.cfg.disable_multipart_upload:
        res = client.put_split(bucket, key, payload)
        return res["ok"], res.get("error", "ok (multipart disabled -> single PutObject)")
    try:
        resp = client._multipart_put(bucket, key, payload, part_size=5 * 1024 * 1024)
        return True, "ok (multipart)"
    except Exception as e:
        return False, str(e)


def check_multi_object_delete(client: QwS3Client, bucket: str,
                              prefix: str = "compat") -> tuple[bool, str]:
    """
    Goes through client.delete_batch(), which respects
    cfg.disable_multi_object_delete -- so a flavor that disables bulk delete
    (e.g. gcs, digital_ocean) is checked against the per-object DeleteObject
    fallback Quickwit actually uses in that mode, not against raw
    DeleteObjects, which is exactly the operation that flavor exists to
    avoid.
    """
    keys = [f"{prefix}/mod-{uuid.uuid4().hex}.txt" for _ in range(5)]
    for k in keys:
        client.put_split(bucket, k, b"x")
    res = client.delete_batch(bucket, keys)
    detail = "ok" if res["ok"] else str(res.get("errors") or res.get("error"))
    return res["ok"], f"{detail} (mode={res['op']})"


def check_range_get(client: QwS3Client, bucket: str,
                    prefix: str = "compat") -> tuple[bool, str]:
    key = f"{prefix}/range-{uuid.uuid4().hex}.txt"
    payload = bytes(range(256)) * 100  # 25,600 bytes, content is checkable
    client.put_split(bucket, key, payload)
    checks = []
    try:
        # start-end range
        r1 = client._client.get_object(Bucket=bucket, Key=key, Range="bytes=0-99")
        checks.append(r1["Body"].read() == payload[0:100])
        # open-ended range
        r2 = client._client.get_object(Bucket=bucket, Key=key, Range=f"bytes={len(payload)-50}-")
        checks.append(r2["Body"].read() == payload[-50:])
        # suffix range
        r3 = client._client.get_object(Bucket=bucket, Key=key, Range="bytes=-50")
        checks.append(r3["Body"].read() == payload[-50:])
        return all(checks), f"start-end={checks[0]} open-ended={checks[1]} suffix={checks[2]}"
    except Exception as e:
        return False, str(e)


def check_checksum_algorithm(client: QwS3Client, bucket: str,
                             prefix: str = "compat") -> tuple[bool, str]:
    key = f"{prefix}/checksum-{uuid.uuid4().hex}.split"
    res = client.put_split(bucket, key, b"checksum-check-payload")
    return res["ok"], res.get("error", f"ok (algorithm={client.cfg.checksum_algorithm})")


CHECKS = [
    ("path_style_addressing", check_path_style_addressing),
    ("multipart_upload", check_multipart_upload),
    ("multi_object_delete", check_multi_object_delete),
    ("range_get_semantics", check_range_get),
    ("checksum_algorithm", check_checksum_algorithm),
]


def run_all_checks(client: QwS3Client, bucket: str, prefix: str = "compat") -> dict:
    results = {}
    for name, fn in CHECKS:
        try:
            ok, detail = fn(client, bucket, prefix)
        except Exception as e:
            ok, detail = False, f"unhandled exception: {e}"
        results[name] = {"passed": ok, "detail": detail}
    return results


# When every flavor fails before any check runs, the cause is the connection,
# not compatibility. These are the common causes, in plain words.
SETUP_ERROR_HINTS = (
    ("SignatureDoesNotMatch",
     "The secret key does not belong to the access key. Check which keys this"
     " run used; the source is printed at the start of the run."),
    ("InvalidAccessKeyId",
     "This endpoint does not know the access key. The keys may be for another"
     " account or another storage system."),
    ("ExpiredToken",
     "The temporary keys have expired. Get new ones, with their session token."),
    ("InvalidToken",
     "The session token is missing or wrong. Temporary keys need it."),
    ("AccessDenied",
     "The keys work, but they may not read, write or create this bucket."),
    ("CERTIFICATE_VERIFY_FAILED",
     "The endpoint certificate is not trusted. Pass --ca-bundle."),
    ("SSLError",
     "The secure connection failed. Pass --ca-bundle, or check the port."),
    ("EndpointConnectionError",
     "The endpoint cannot be reached. Check the address, the port and the network."),
)


def setup_failure(result: dict):
    """The shared error, when no flavor got far enough to run a check."""
    attempts = result.get("attempts", {}).values()
    if not attempts or any("results" in a for a in attempts):
        return None
    error = next((a.get("error") for a in attempts if a.get("error")), "")
    hint = next((h for code, h in SETUP_ERROR_HINTS if code in error), None)
    return {"error": error, "hint": hint}


def probe_flavor(endpoint_url: str, access_key: str, secret_key: str, bucket: str,
                  region: str = "us-east-1", verify_tls=True,
                  session_token=None, include=None, prefix="compat") -> dict:
    """
    Try every known flavor in order; return the first one
    where every check passes, plus the full per-flavor results for the
    report. This directly answers "what storage.s3.yaml block should this
    vendor's users ship?"

    `include` names a flavor the operator has chosen. The probe normally stops
    at the first flavor that passes, so a chosen flavor later in the order
    would never be tested. It is always tested here, so a run never measures
    performance with settings nobody checked.
    """
    attempts = {}
    # Some flavors hold the same knob values, for example `seaweedfs` and
    # `scality`. Probing them twice costs time and shows two identical
    # columns in the report. Copy the earlier result instead, and say so.
    by_signature = {}

    def attempt(flavor):
        signature = flavor_signature(flavor)
        twin = by_signature.get(signature)
        if twin:
            attempts[flavor] = dict(attempts[twin], same_settings_as=twin)
            return attempts[flavor]["all_passed"]
        by_signature[signature] = flavor
        cfg = QwS3Config.from_flavor(
            flavor, endpoint_url, access_key, secret_key, region,
            verify_tls=verify_tls, session_token=session_token,
        )
        client = QwS3Client(cfg)
        try:
            client.ensure_bucket(bucket)
        except Exception as e:
            attempts[flavor] = {"error": f"bucket setup failed: {e}", "all_passed": False}
            return False
        results = run_all_checks(client, bucket, prefix)
        all_passed = all(r["passed"] for r in results.values())
        attempts[flavor] = {"results": results, "all_passed": all_passed,
                             "yaml": cfg.as_quickwit_yaml() if all_passed else None}
        return all_passed

    recommended = None
    for flavor in AUTO_PROBE_ORDER:
        if attempt(flavor):
            recommended = flavor
            break
    if include and include not in attempts:
        attempt(include)
    return {
        "recommended_flavor": recommended,
        # Several vendors need the same four settings. Name them all, so an
        # operator recognises their own product.
        "equivalent_flavors": equivalent_flavors(recommended) if recommended else [],
        "attempts": attempts,
    }


def render_compat_markdown(compat_result: dict, out_path: Path):
    """
    Renders the flavor x check comparison table in the same format shown in
    the customer-facing deck (Quickwit-S3-Write-Read-Patterns.pptx, slide
    "A Pass/Fail Table, Not a Guess") -- one column per flavor attempted by
    probe_flavor(), one row per check, plus the recommended flavor's
    storage.s3.yaml block. This is the Layer 2 report; see
    docs/background/02_test_methodology.md for how it gates Layer 3.
    """
    attempts = compat_result.get("attempts", {})
    rec = compat_result.get("recommended_flavor")

    # Union of check names across attempts, in first-seen order, so a flavor
    # that errored out before running any checks doesn't reorder the table.
    check_names: list[str] = []
    for a in attempts.values():
        for name in a.get("results", {}):
            if name not in check_names:
                check_names.append(name)

    flavors = list(attempts.keys())
    lines = [
        "# S3 API Compatibility Check",
        "",
        "One row per check, one column per flavor attempted. "
        "See docs/background/01_s3_interaction_analysis.md section 2 for what each check "
        "corresponds to in the storage settings.",
        "",
    ]

    failure = setup_failure(compat_result)
    if not flavors or failure:
        lines.append("**No check ran. The tool could not connect to the endpoint.**")
        if failure:
            lines += ["", "```", failure["error"], "```"]
            if failure["hint"]:
                lines += ["", "Likely cause: " + failure["hint"]]
        out_path.write_text("\n".join(lines))
        return

    header = "| Check | " + " | ".join(f"`{f}`" for f in flavors) + " |"
    sep = "|---|" + "---|" * len(flavors)
    lines += [header, sep]

    for name in check_names:
        row = [name]
        for f in flavors:
            r = attempts[f].get("results", {}).get(name)
            if r is None:
                row.append("\u2014")  # this flavor never got this far (e.g. bucket setup failed)
            else:
                row.append("\u2705" if r["passed"] else "\u274c")
        lines.append("| " + " | ".join(row) + " |")

    twins = {f: a["same_settings_as"] for f, a in attempts.items()
              if a.get("same_settings_as")}
    if twins:
        lines.append("")
        for f, twin in twins.items():
            lines.append(f"`{f}` holds the same settings as `{twin}`. "
                          "The probe runs the checks once and reuses the result.")
    lines.append("")
    if rec:
        lines.append(f"**Recommended flavor: `{rec}`**")
        same = compat_result.get("equivalent_flavors") or []
        if same:
            lines.append("")
            lines.append(
                "The same settings also carry these names: "
                + ", ".join(f"`{f}`" for f in same)
                + "."
            )
        note = flavor_note(rec)
        if note:
            lines.append("")
            lines.append(note)
        yaml_block = attempts[rec].get("yaml")
        if yaml_block:
            lines.append("\n```yaml\n" + yaml_block + "\n```")
        lines.append(
            "\nThis is a pass/fail gate, not a performance result. Passing it means it's "
            "worth running the throughput-tier load tests (Layer 3) -- not that the "
            "endpoint passes at any particular ingestion tier. See "
            "docs/background/02_test_methodology.md."
        )
    else:
        lines.append(
            "**No working flavor/config combination found.** None of the "
            "flavors get every check passing against this endpoint -- see the "
            "per-flavor detail in the accompanying `compat_*.json` for which checks failed "
            "and why, since that's the starting point for a custom `storage.s3.*` override."
        )

    out_path.write_text("\n".join(lines))
