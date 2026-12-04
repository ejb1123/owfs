#!/usr/bin/env bash
# An AWS SDK client (boto3: SigV4, multipart, ranges, listing, copy) against
# owfs-s3d (in-memory backend) on 127.0.0.1. Uses the system python3-boto3.
#
#   scripts/remote.sh run 'cargo build --release -p owfs-s3gw && scripts/gateway/s3-client-test.sh'
set -euo pipefail
cd "$(dirname "$0")/../.."
BIN=${BIN:-target/release/owfs-s3d}
BACKEND=${BACKEND:-mem}   # or owfs:<meta url>
PORT=${PORT:-$((30000 + $(echo -n "$PWD" | cksum | cut -d' ' -f1) % 10000))}
WORK=$(mktemp -d /tmp/owfs-s3-test.XXXXXX)
PID=
cleanup() { [ -n "$PID" ] && kill "$PID" 2>/dev/null || true; rm -rf "$WORK"; }
trap cleanup EXIT

cat >"$WORK/creds" <<EOT
OWFSTESTKEY owfs-test-secret-1234567890 1000 1000
OTHERKEY other-secret-1234567890 2000 2000
EOT
"$BIN" --listen 127.0.0.1:$PORT --credentials "$WORK/creds" --root /s3 --backend "$BACKEND" >"$WORK/log" 2>&1 &
PID=$!
for _ in $(seq 50); do grep -q serving "$WORK/log" && break; sleep 0.1; done
grep -q serving "$WORK/log" || { cat "$WORK/log"; exit 1; }

python3 -I - "http://127.0.0.1:$PORT" "$WORK" <<'EOF' || { tail -20 "$WORK/log"; exit 1; }
import hashlib, os, sys
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from boto3.s3.transfer import TransferConfig

url, work = sys.argv[1], sys.argv[2]
def client(key, secret):
    return boto3.client("s3", endpoint_url=url, region_name="us-east-1",
                        aws_access_key_id=key, aws_secret_access_key=secret,
                        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1}))
s3 = client("OWFSTESTKEY", "owfs-test-secret-1234567890")
def check(cond, msg):
    if not cond:
        print("FAIL:", msg); sys.exit(1)
def err(fn, *a, **k):
    try:
        fn(*a, **k)
    except ClientError as e:
        return e.response["Error"]["Code"]
    return None

print("== buckets")
s3.create_bucket(Bucket="alpha"); s3.create_bucket(Bucket="beta")
check([b["Name"] for b in s3.list_buckets()["Buckets"]] == ["alpha", "beta"], "list buckets")
check(err(s3.create_bucket, Bucket="alpha") == "BucketAlreadyOwnedByYou", "duplicate bucket")

print("== put/get, metadata, ranges, conditionals")
r = s3.put_object(Bucket="alpha", Key="dir/small.txt", Body=b"hello s3", ContentType="text/plain", Metadata={"color": "blue"})
check(r["ETag"].strip('"') == hashlib.md5(b"hello s3").hexdigest(), "etag = md5")
h = s3.head_object(Bucket="alpha", Key="dir/small.txt")
check(h["ContentType"] == "text/plain" and h["Metadata"] == {"color": "blue"} and h["ContentLength"] == 8, f"head {h}")
check(s3.get_object(Bucket="alpha", Key="dir/small.txt", Range="bytes=6-7")["Body"].read() == b"s3", "range")
check(err(s3.get_object, Bucket="alpha", Key="dir/small.txt", IfMatch='"nope"') == "PreconditionFailed", "if-match")
check(err(s3.get_object, Bucket="alpha", Key="missing") == "NoSuchKey", "missing key")
check(err(s3.get_object, Bucket="nobucket", Key="x") == "NoSuchBucket", "missing bucket")

print("== multipart via upload_file (40 MiB, 8 MiB parts)")
big = os.path.join(work, "big")
with open(big, "wb") as f:
    f.write(os.urandom(40 << 20))
cfg = TransferConfig(multipart_threshold=8 << 20, multipart_chunksize=8 << 20, max_concurrency=4)
s3.upload_file(big, "alpha", "big.bin", Config=cfg)
h = s3.head_object(Bucket="alpha", Key="big.bin")
check(h["ETag"].strip('"').endswith("-5") and h["ContentLength"] == 40 << 20, f"multipart head {h['ETag']}")
back = os.path.join(work, "big.back")
s3.download_file("alpha", "big.bin", back, Config=cfg)  # ranged parallel GETs
check(open(big, "rb").read() == open(back, "rb").read(), "multipart data")
up = s3.create_multipart_upload(Bucket="alpha", Key="aborted")["UploadId"]
s3.upload_part(Bucket="alpha", Key="aborted", UploadId=up, PartNumber=1, Body=b"x" * 10)
check([u["UploadId"] for u in s3.list_multipart_uploads(Bucket="alpha").get("Uploads", [])] == [up], "list uploads")
s3.abort_multipart_upload(Bucket="alpha", Key="aborted", UploadId=up)
check(not s3.list_multipart_uploads(Bucket="alpha").get("Uploads"), "abort")

print("== listing")
for k in ["t/a/1", "t/a/b/2", "t/a/b/3", "t/c/4", "t/top"]:
    s3.put_object(Bucket="beta", Key=k, Body=k.encode())
keys = [o["Key"] for o in s3.list_objects_v2(Bucket="beta", Prefix="t/")["Contents"]]
check(keys == ["t/a/1", "t/a/b/2", "t/a/b/3", "t/c/4", "t/top"], f"recursive {keys}")
r = s3.list_objects_v2(Bucket="beta", Prefix="t/", Delimiter="/")
check([p["Prefix"] for p in r["CommonPrefixes"]] == ["t/a/", "t/c/"] and [o["Key"] for o in r["Contents"]] == ["t/top"], f"delimiter {r}")
pages = s3.get_paginator("list_objects_v2").paginate(Bucket="beta", PaginationConfig={"PageSize": 2})
check(sum(len(p.get("Contents", [])) for p in pages) == 5, "pagination")
r = s3.list_objects(Bucket="beta", Marker="t/a/b/3")
check([o["Key"] for o in r["Contents"]] == ["t/c/4", "t/top"], "v1 marker")

print("== copy, tagging, delete")
s3.copy_object(Bucket="beta", Key="copied.txt", CopySource={"Bucket": "alpha", "Key": "dir/small.txt"})
check(s3.get_object(Bucket="beta", Key="copied.txt")["Body"].read() == b"hello s3", "copy")
s3.put_object_tagging(Bucket="beta", Key="copied.txt", Tagging={"TagSet": [{"Key": "k", "Value": "v"}]})
check(s3.get_object_tagging(Bucket="beta", Key="copied.txt")["TagSet"] == [{"Key": "k", "Value": "v"}], "tagging")
r = s3.delete_objects(Bucket="beta", Delete={"Objects": [{"Key": k} for k in keys]})
check(len(r.get("Deleted", [])) == 5, "multi-delete")
check(err(s3.delete_bucket, Bucket="beta") == "BucketNotEmpty", "rb non-empty")
s3.delete_object(Bucket="beta", Key="copied.txt")
s3.delete_bucket(Bucket="beta")
check([b["Name"] for b in s3.list_buckets()["Buckets"]] == ["alpha"], "rb")

print("== auth and permissions")
check(err(client("OWFSTESTKEY", "wrong").list_objects_v2, Bucket="alpha") == "SignatureDoesNotMatch", "bad secret")
check(err(client("NOPE", "x").list_buckets) == "InvalidAccessKeyId", "unknown key")
other = client("OTHERKEY", "other-secret-1234567890")
check(other.get_object(Bucket="alpha", Key="dir/small.txt")["Body"].read() == b"hello s3", "other user reads (0644)")
check(err(other.put_object, Bucket="alpha", Key="x", Body=b"x") == "AccessDenied", "other user can't write (0755 bucket)")
print("ALL S3 CLIENT TESTS PASSED")
EOF
