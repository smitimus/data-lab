#!/usr/bin/env python3
"""RustFS solidity battery — the checks the data-lab S3 path depends on.

Companion to ``e2e-testing/test-rustfs-battery.sh`` (card t_ed910a6f). The shell
script owns the container lifecycle (pull, boot, SIGKILL, restart, cleanup); this
file owns the S3 protocol checks and the two-phase durability comparison.

Subcommands
-----------
  probe            import boto3/botocore, print versions, exit 0 (2 if missing)
  battery          run every protocol check, write the pre-kill snapshot
  verify-restart   compare the snapshot with what the restarted server serves

Environment
-----------
  S3_ENDPOINT_URL  http://127.0.0.1:<port>   (required)
  S3_AK / S3_SK    credentials               (required; no defaults — the shell
                                              generates a fresh pair per run so no
                                              credential literal lives in the tree)
  SNAP             snapshot path for battery/verify-restart (required)
  OUT              results JSON path, battery only (optional)
  BATTERY_FAULT    empty (normal), or the injected fault the shell asked for.
                   ``bad-bucket`` swaps the primary bucket for a name RustFS is
                   required to REFUSE, so bucket creation fails and the gate goes
                   red — the non-vacuity control. ``wrong-secret`` is a
                   server/client mismatch handled entirely in the shell.

Exit codes: 0 every check passed, 1 a check failed, 2 configuration/environment.
"""

import concurrent.futures as cf
import hashlib
import io
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

RESULTS = []
FAULT = os.environ.get("BATTERY_FAULT", "").strip()


def env(name, required=True):
    value = os.environ.get(name, "")
    if required and not value:
        print(f"CONFIG: {name} is not set", file=sys.stderr)
        sys.exit(2)
    return value


def check(name, fn):
    t0 = time.time()
    try:
        detail = fn()
        ok, err = True, None
    except Exception as exc:  # noqa: BLE001 - any failure is a finding, not a crash
        detail, ok, err = None, False, f"{type(exc).__name__}: {str(exc)[:300]}"
    RESULTS.append({"check": name, "ok": ok, "detail": detail, "error": err,
                    "seconds": round(time.time() - t0, 2)})
    print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail if ok else err}")
    return ok


def build_client(boto3, Config, ak, sk, endpoint):
    cfg = Config(s3={"addressing_style": "path"},
                 retries={"max_attempts": 2},
                 signature_version="s3v4")
    return boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=ak,
                        aws_secret_access_key=sk, region_name="us-east-1", config=cfg)


def do_probe():
    try:
        import boto3
        import botocore
    except ImportError as exc:  # pragma: no cover - environment guard
        print(f"CONFIG: boto3/botocore not importable ({exc})", file=sys.stderr)
        print("CONFIG: install them (e.g. `uv pip install boto3`) or point "
              "BATTERY_PYTHON at an interpreter that has them", file=sys.stderr)
        return 2
    print(f"boto3 {boto3.__version__} / botocore {botocore.__version__}")
    return 0


def do_battery():
    import boto3
    import botocore.exceptions
    from boto3.s3.transfer import TransferConfig
    from botocore.config import Config

    endpoint = env("S3_ENDPOINT_URL")
    ak, sk = env("S3_AK"), env("S3_SK")
    snap_path = env("SNAP")
    out_path = os.environ.get("OUT", "")

    # The primary bucket is the one an injected bad-bucket fault makes
    # uncreatable. RustFS refuses uppercase/underscore bucket names (S3 rule),
    # so `bad-bucket` proves a failed create_bucket is not swallowed.
    prime = "Reports_Bad_Name" if FAULT == "bad-bucket" else "reports"
    raw = "raw-landing"
    dotted = "lab.reports.archive"

    s3 = build_client(boto3, Config, ak, sk, endpoint)

    def c_basic():
        for bucket in (prime, raw):
            s3.create_bucket(Bucket=bucket)
        body = b"id,gross\n1,42.5\n"
        key = "exec-report/2026-12-09/kpi.csv"
        s3.put_object(Bucket=prime, Key=key, Body=body,
                      ContentType="text/csv", Metadata={"run": "test-1"})
        got = s3.get_object(Bucket=prime, Key=key)
        assert got["Body"].read() == body
        assert got["ContentType"] == "text/csv", got["ContentType"]
        assert got["Metadata"].get("run") == "test-1", got["Metadata"]
        assert s3.head_object(Bucket=prime, Key=key)["ContentLength"] == len(body)
        return "put/get/head + content-type + user metadata"

    def c_missing_404():
        try:
            s3.head_object(Bucket=prime, Key="nope/missing.csv")
        except botocore.exceptions.ClientError as exc:
            code = exc.response["Error"]["Code"]
            assert code in ("404", "NoSuchKey"), code
            return f"missing object -> {code}"
        raise AssertionError("missing object returned 200")

    def c_credentials():
        for bad_ak, bad_sk in (("x" * 10, "y" * 10), (ak, "wrong" + sk)):
            try:
                build_client(boto3, Config, bad_ak, bad_sk, endpoint).list_buckets()
            except botocore.exceptions.ClientError as exc:
                text = str(exc)
                assert ("InvalidAccessKeyId" in text
                        or "SignatureDoesNotMatch" in text), text[:160]
                continue
            raise AssertionError("bad credentials accepted")
        return "wrong key and wrong secret both rejected"

    def c_odd_keys():
        good = [
            "exec-report/2026-12-09/report with spaces.csv",
            "weird/a+b%20c&d=e.csv",
            "unicode/\u65e5\u672c\u8a9e/\u30c7\u30fc\u30bf.csv",
            "nested/deep/" + "x" * 180 + ".json",
            ".hidden/file.csv",
            "k=a:b.csv",
        ]
        for key in good:
            s3.put_object(Bucket=prime, Key=key, Body=b"ok")
        listed = {o["Key"] for o in
                  s3.list_objects_v2(Bucket=prime).get("Contents", [])}
        missing = [k for k in good if k not in listed]
        assert not missing, missing
        assert s3.get_object(Bucket=prime, Key=good[2])["Body"].read() == b"ok"
        for key in good:
            s3.delete_object(Bucket=prime, Key=key)
        # Deviation from AWS (docs/rustfs.md): RustFS refuses these shapes.
        refused = {}
        for bad in ("dots/../not-traversal.txt", "a//b.csv", "bad\nname.csv"):
            try:
                s3.put_object(Bucket=prime, Key=bad, Body=b"x")
                refused[repr(bad)] = "ACCEPTED"
            except botocore.exceptions.ClientError as exc:
                refused[repr(bad)] = exc.response["Error"]["Code"]
        assert all(v == "InvalidArgument" for v in refused.values()), refused
        return f"{len(good)} keys round-tripped; refused {refused}"

    def c_pagination():
        n = 1200

        def put(i):
            build_client(boto3, Config, ak, sk, endpoint).put_object(
                Bucket=raw, Key=f"pos/sales/2026-12-09/page-{i:05d}.json",
                Body=b"{}")

        with cf.ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(put, range(n)))
        pages = seen = 0
        for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=raw, Prefix="pos/sales/2026-12-09/"):
            pages += 1
            seen += len(page.get("Contents", []))
        assert seen == n, f"expected {n}, saw {seen}"
        assert pages >= 2, pages
        return f"{seen} objects over {pages} list pages"

    def c_multipart():
        size = 64 * 1024 * 1024
        chunk = hashlib.sha256(b"seed").digest() * 2048  # 64 KiB
        payload = chunk * (size // len(chunk))
        cfg = TransferConfig(multipart_threshold=8 * 1024 * 1024,
                             multipart_chunksize=8 * 1024 * 1024)
        s3.upload_fileobj(io.BytesIO(payload), raw, "bulk/64mb.bin", Config=cfg)
        head = s3.head_object(Bucket=raw, Key="bulk/64mb.bin")
        assert head["ContentLength"] == size, head["ContentLength"]
        digest = hashlib.sha256()
        for part in s3.get_object(Bucket=raw, Key="bulk/64mb.bin")["Body"].iter_chunks(
                1024 * 1024):
            digest.update(part)
        expected = hashlib.sha256(payload).hexdigest()
        assert digest.hexdigest() == expected, "checksum mismatch"
        return f"64 MB multipart upload, sha256 {expected[:12]} identical"

    def c_concurrent():
        def one(i):
            client = build_client(boto3, Config, ak, sk, endpoint)
            key = f"concurrent/{i:03d}.json"
            client.put_object(Bucket=raw, Key=key,
                              Body=json.dumps({"i": i}).encode())
            return client.get_object(Bucket=raw, Key=key)["Body"].read()

        with cf.ThreadPoolExecutor(max_workers=20) as pool:
            out = list(pool.map(one, range(200)))
        assert all(json.loads(o)["i"] == i for i, o in enumerate(out))
        return "200 objects, 20 concurrent writers, all reads correct"

    def c_presign_get():
        url = s3.generate_presigned_url(
            "get_object", Params={"Bucket": prime,
                                  "Key": "exec-report/2026-12-09/kpi.csv"},
            ExpiresIn=120)
        with urllib.request.urlopen(url, timeout=15) as resp:
            assert resp.status == 200
            assert resp.read().startswith(b"id,gross")
        return "presigned GET 200"

    def c_presign_post_policy():
        """CVE-2026-27607 class: policy conditions must actually be enforced."""
        post = s3.generate_presigned_post(
            Bucket=raw, Key="uploads/${filename}",
            Fields={"Content-Type": "text/csv"},
            Conditions=[["content-length-range", 1, 1024],
                        ["starts-with", "$key", "uploads/"],
                        {"Content-Type": "text/csv"}],
            ExpiresIn=300)
        fields = dict(post["fields"])
        boundary = "----rustfs-battery"

        def submit(extra_fields, filename, payload):
            merged = dict(fields)
            merged.update(extra_fields)
            body = b""
            for key, value in merged.items():
                body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                         f"name=\"{key}\"\r\n\r\n{value}\r\n").encode()
            body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                     f"name=\"file\"; filename=\"{filename}\"\r\n"
                     f"Content-Type: text/csv\r\n\r\n").encode() + payload + b"\r\n"
            body += f"--{boundary}--\r\n".encode()
            req = urllib.request.Request(
                post["url"], data=body,
                headers={"Content-Type":
                         f"multipart/form-data; boundary={boundary}"})
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    return resp.status
            except urllib.error.HTTPError as exc:
                return exc.code

        out = {"valid": submit({}, "ok.csv", b"a,b\n1,2\n"),
               "oversize": submit({}, "big.csv", b"x" * 4096),
               "wrong_prefix": submit({"key": "outside/ok.csv"}, "ok.csv", b"a,b\n")}
        assert out["valid"] in (200, 204), out
        assert out["oversize"] in (400, 403), out
        assert out["wrong_prefix"] in (400, 403), out
        return (f"valid={out['valid']} oversize={out['oversize']} "
                f"wrong-prefix={out['wrong_prefix']}")

    def c_dotted_bucket():
        s3.create_bucket(Bucket=dotted)
        s3.put_object(Bucket=dotted, Key="a.txt", Body=b"x")
        assert s3.get_object(Bucket=dotted, Key="a.txt")["Body"].read() == b"x"
        return "bucket name with dots works (path-style)"

    def c_versioning():
        s3.put_bucket_versioning(Bucket=prime,
                                 VersioningConfiguration={"Status": "Enabled"})
        state = s3.get_bucket_versioning(Bucket=prime)
        assert state.get("Status") == "Enabled", state
        s3.put_object(Bucket=prime, Key="versioned.txt", Body=b"v1")
        s3.put_object(Bucket=prime, Key="versioned.txt", Body=b"v2")
        versions = s3.list_object_versions(
            Bucket=prime, Prefix="versioned.txt").get("Versions", [])
        assert len(versions) >= 2, versions
        return f"versioning enabled, {len(versions)} versions retained"

    def c_copy_delimiter_head():
        s3.copy_object(Bucket=raw, Key="bulk/64mb-copy.bin",
                       CopySource={"Bucket": raw, "Key": "bulk/64mb.bin"})
        assert s3.head_object(
            Bucket=raw, Key="bulk/64mb-copy.bin")["ContentLength"] == 64 * 1024 * 1024
        resp = s3.list_objects_v2(Bucket=raw, Prefix="pos/sales/2026-12-09/",
                                  Delimiter="/")
        assert resp.get("KeyCount", 0) >= 1, resp
        assert s3.head_bucket(
            Bucket=prime)["ResponseMetadata"]["HTTPStatusCode"] == 200
        return "server-side copy 64MB + delimiter listing + head_bucket"

    def c_delete_batch():
        keys = [{"Key": f"concurrent/{i:03d}.json"} for i in range(200)]
        resp = s3.delete_objects(Bucket=raw,
                                 Delete={"Objects": keys, "Quiet": False})
        assert not resp.get("Errors"), resp.get("Errors")
        assert len(resp.get("Deleted", [])) == 200, len(resp.get("Deleted", []))
        left = s3.list_objects_v2(
            Bucket=raw, Prefix="concurrent/").get("KeyCount", 0)
        assert left == 0, left
        return "200 deletions, prefix now empty"

    def c_snapshot():
        snap = {"buckets": {}, "objects": {}}
        for bucket in s3.list_buckets()["Buckets"]:
            name = bucket["Name"]
            keys = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=name):
                keys += [o["Key"] for o in page.get("Contents", [])]
            snap["buckets"][name] = len(keys)
            for key in keys:
                if key in ("bulk/64mb.bin", "exec-report/2026-12-09/kpi.csv"):
                    body = s3.get_object(Bucket=name, Key=key)["Body"].read()
                    snap["objects"][f"{name}/{key}"] = hashlib.sha256(body).hexdigest()
        assert len(snap["buckets"]) == 3, snap["buckets"]
        assert snap["buckets"].get(raw, 0) >= 1202, snap["buckets"]
        with open(snap_path, "w", encoding="utf-8") as fh:
            json.dump(snap, fh, indent=2, sort_keys=True)
        return f"snapshot {snap['buckets']}, {len(snap['objects'])} checksums"

    def c_final_inventory():
        names = {b["Name"] for b in s3.list_buckets()["Buckets"]}
        assert names == {prime, raw, dotted}, names
        # Paginate: a single list_objects_v2 caps at 1,000 keys and would report
        # a 1,200-object prefix as 1,000 — the check has to ask the same way the
        # ingestion path does.
        pages = 0
        for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=raw, Prefix="pos/sales/2026-12-09/"):
            pages += len(page.get("Contents", []))
        versions = len(s3.list_object_versions(
            Bucket=prime).get("Versions", []))
        assert pages == 1200, pages
        assert versions >= 2, versions
        return f"raw-landing pos pages={pages}, {prime} versions={versions}"

    sequence = [
        ("basic put/get/head", c_basic),
        ("missing object is 404", c_missing_404),
        ("credential rejection", c_credentials),
        ("odd object keys + documented refusals", c_odd_keys),
        ("list pagination >1000", c_pagination),
        ("64MB multipart + checksum", c_multipart),
        ("concurrent writers", c_concurrent),
        ("presigned GET", c_presign_get),
        ("presigned POST policy enforcement", c_presign_post_policy),
        ("dotted bucket name", c_dotted_bucket),
        ("versioning", c_versioning),
        ("copy + delimiter + head_bucket", c_copy_delimiter_head),
        ("batch delete", c_delete_batch),
        ("inventory snapshot", c_snapshot),
        ("final inventory", c_final_inventory),
    ]
    if FAULT:
        print(f"FAULT INJECTED: {FAULT}")
    for name, fn in sequence:
        check(name, fn)

    failed = [r for r in RESULTS if not r["ok"]]
    summary = {"endpoint": endpoint, "fault": FAULT or None,
               "checks": RESULTS, "passed": len(RESULTS) - len(failed),
               "failed": len(failed)}
    if out_path:
        with open(out_path, "w", encoding="utf-8") as fh:
            json.dump(summary, fh, indent=2)
    print(f"\nBATTERY: {summary['passed']}/{len(RESULTS)} checks passed")
    return 1 if failed else 0


def do_verify_restart():
    import boto3
    from botocore.config import Config

    endpoint = env("S3_ENDPOINT_URL")
    ak, sk = env("S3_AK"), env("S3_SK")
    snap_path = env("SNAP")
    with open(snap_path, encoding="utf-8") as fh:
        snap = json.load(fh)
    s3 = build_client(boto3, Config, ak, sk, endpoint)

    problems = []
    buckets = {b["Name"]: b for b in s3.list_buckets()["Buckets"]}
    for name, expected in snap["buckets"].items():
        if name not in buckets:
            problems.append(f"bucket {name} missing after restart")
            continue
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=name):
            keys += [o["Key"] for o in page.get("Contents", [])]
        if len(keys) != expected:
            problems.append(f"bucket {name}: {len(keys)} objects, expected {expected}")
        else:
            print(f"OK   bucket {name}: {len(keys)} objects")

    for key, digest in snap["objects"].items():
        bucket, obj = key.split("/", 1)
        body = s3.get_object(Bucket=bucket, Key=obj)["Body"].read()
        got = hashlib.sha256(body).hexdigest()
        if got != digest:
            problems.append(f"{key}: checksum {got[:12]} != {digest[:12]}")
        else:
            print(f"OK   checksum {key} ({len(body)} bytes)")

    # Versioning must survive the crash too, not just the object bytes.
    versioned = [b for b in snap["buckets"] if b == "reports"]
    for bucket in versioned:
        state = s3.get_bucket_versioning(Bucket=bucket).get("Status")
        if state != "Enabled":
            problems.append(f"{bucket}: versioning {state!r} after restart")
        else:
            print(f"OK   versioning still Enabled on {bucket}")

    if problems:
        print("\nFAIL: " + "; ".join(problems))
        return 1
    print("\nPASS: inventory, checksums and versioning intact across SIGKILL + restart")
    return 0


def do_free_port():
    """Print a currently-free loopback TCP port (the shell binds it explicitly so
    the mapping survives a container restart — a random `-p :9000` binding is
    re-drawn on every `docker start`)."""
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        print(sock.getsockname()[1])
    return 0


def main(argv):
    if len(argv) != 2 or argv[1] not in ("probe", "free-port", "battery",
                                         "verify-restart"):
        print("usage: rustfs_battery.py "
              "{probe|free-port|battery|verify-restart}", file=sys.stderr)
        return 2
    if argv[1] == "probe":
        return do_probe()
    if argv[1] == "free-port":
        return do_free_port()
    if argv[1] == "battery":
        return do_battery()
    return do_verify_restart()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
