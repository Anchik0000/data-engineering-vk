import argparse
import csv
import io
import itertools
import json
import os
import resource
import time
import tracemalloc
from collections import defaultdict

import boto3


def get_peak_rss_mb() -> float:
    """Return peak resident set size in MB (Linux ru_maxrss is in KB)."""
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss_kb / 1024.0


def get_s3_client(endpoint: str, access_key: str, secret_key: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )


def process_rows(reader):
    pair_counts = defaultdict(int)
    single_counts = defaultdict(int)
    total_rows = 0
    matched_rows = 0

    for row in reader:
        total_rows += 1
        role = row.get("role", "") or ""
        name = row.get("name", "") or ""
        if "ПРОГРАММИСТ" in role.upper() and "1С" in name.upper():
            matched_rows += 1
            skills_str = row.get("key_skills", "") or ""
            if not skills_str:
                continue
            skills = sorted([s.strip() for s in skills_str.split(";") if s.strip()])
            for s in skills:
                single_counts[s] += 1
            for pair in itertools.combinations(skills, 2):
                pair_counts[f"{pair[0]} + {pair[1]}"] += 1

    return total_rows, matched_rows, single_counts, pair_counts


def run_full(args):
    tracemalloc.start()
    t0 = time.time()

    if args.input_file:
        print(f"[FULL] Reading local file: {args.input_file}", flush=True)
        with open(args.input_file, "r", encoding="utf-8", errors="ignore") as f:
            reader = csv.DictReader(f)
            total_rows, matched_rows, single_counts, pair_counts = process_rows(reader)
    else:
        print(f"[FULL] Reading S3: {args.endpoint}/{args.bucket}/{args.key}", flush=True)
        s3 = get_s3_client(args.endpoint, args.access_key, args.secret_key)
        obj = s3.get_object(Bucket=args.bucket, Key=args.key)
        text_stream = io.TextIOWrapper(obj["Body"], encoding="utf-8", errors="ignore")
        reader = csv.DictReader(text_stream)
        total_rows, matched_rows, single_counts, pair_counts = process_rows(reader)

    elapsed = time.time() - t0
    _, traced_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_peak_mb = get_peak_rss_mb()

    top10_pairs = sorted(pair_counts.items(), key=lambda x: x[1], reverse=True)[:10]
    top5_single = sorted(single_counts.items(), key=lambda x: x[1], reverse=True)[:5]

    print(f"[FULL] Done in {elapsed:.2f}s | rows={total_rows} | matched_1c={matched_rows}", flush=True)
    print(f"[FULL] Peak tracemalloc: {traced_peak / (1024*1024):.2f} MiB | Peak RSS (ru_maxrss): {rss_peak_mb:.2f} MiB", flush=True)
    print("[FULL] Top-5 single skills:", top5_single, flush=True)
    print("[FULL] Top-10 skill pairs:", flush=True)
    for idx, (pair, cnt) in enumerate(top10_pairs, 1):
        print(f"  {idx:2d}. {pair}: {cnt}", flush=True)

    result = {
        "mode": "full",
        "total_rows": total_rows,
        "matched_1c": matched_rows,
        "elapsed_sec": round(elapsed, 2),
        "peak_rss_mib": round(rss_peak_mb, 2),
        "peak_tracemalloc_mib": round(traced_peak / (1024 * 1024), 2),
        "top5_single": top5_single,
        "top10_pairs": top10_pairs,
    }
    if args.output_file:
        with open(args.output_file, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)


def iter_s3_lines_in_range(s3, bucket: str, key: str, raw_start: int, raw_end: int, file_size: int, is_first: bool, is_last: bool):
    """Stream UTF-8 lines whose start byte lies in [raw_start, raw_end) with minimal memory."""
    skip_first_partial = False
    if not is_first:
        prev_byte = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={raw_start - 1}-{raw_start - 1}")["Body"].read(1)
        skip_first_partial = (prev_byte != b"\n")

    fetch_end = file_size - 1 if is_last else min(file_size - 1, raw_end + 65536)
    obj = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={raw_start}-{fetch_end}")
    body = obj["Body"]

    buf = b""
    bytes_consumed = 0
    skipped = not skip_first_partial

    for chunk in body.iter_chunks(chunk_size=65536):
        buf += chunk
        while True:
            nl = buf.find(b"\n")
            if nl == -1:
                break
            line_bytes = buf[: nl + 1]
            buf = buf[nl + 1 :]
            bytes_consumed += len(line_bytes)

            if not skipped:
                skipped = True
                if not is_last and (raw_start + bytes_consumed >= raw_end):
                    return
                continue

            yield line_bytes.decode("utf-8", errors="ignore")
            if not is_last and (raw_start + bytes_consumed >= raw_end):
                return

    if buf and skipped:
        yield buf.decode("utf-8", errors="ignore")


def run_map(args):
    part_idx = args.part_index if args.part_index is not None else int(os.environ.get("JOB_COMPLETION_INDEX", "0"))
    total_parts = args.total_parts

    tracemalloc.start()
    t0 = time.time()
    s3 = get_s3_client(args.endpoint, args.access_key, args.secret_key)

    head = s3.head_object(Bucket=args.bucket, Key=args.key)
    file_size = head["ContentLength"]

    # Read first 4KB to extract CSV header and exact header_end byte offset
    hdr_obj = s3.get_object(Bucket=args.bucket, Key=args.key, Range="bytes=0-4095")
    hdr_bytes = hdr_obj["Body"].read()
    nl_pos = hdr_bytes.find(b"\n")
    if nl_pos == -1:
        raise RuntimeError("CSV header exceeds 4096 bytes")
    header_line = hdr_bytes[: nl_pos + 1].decode("utf-8", errors="ignore")
    fieldnames = next(csv.reader([header_line]))
    header_end = nl_pos + 1

    data_size = file_size - header_end
    raw_start = header_end + (part_idx * data_size) // total_parts
    raw_end = header_end + ((part_idx + 1) * data_size) // total_parts

    print(
        f"[MAP part {part_idx}/{total_parts}] file_size={file_size}, raw=[{raw_start}, {raw_end})",
        flush=True,
    )

    lines_iter = iter_s3_lines_in_range(
        s3,
        args.bucket,
        args.key,
        raw_start,
        raw_end,
        file_size,
        is_first=(part_idx == 0),
        is_last=(part_idx == total_parts - 1),
    )
    reader = csv.DictReader(lines_iter, fieldnames=fieldnames)
    total_rows, matched_rows, single_counts, pair_counts = process_rows(reader)

    elapsed = time.time() - t0
    _, traced_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_peak_mb = get_peak_rss_mb()

    out_key = f"{args.parts_prefix}/part-{part_idx}.json"
    payload = {
        "part_index": part_idx,
        "total_parts": total_parts,
        "total_rows": total_rows,
        "matched_1c": matched_rows,
        "elapsed_sec": round(elapsed, 2),
        "peak_rss_mib": round(rss_peak_mb, 2),
        "single_counts": dict(single_counts),
        "pair_counts": dict(pair_counts),
    }
    s3.put_object(
        Bucket=args.bucket,
        Key=out_key,
        Body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
    )
    print(
        f"[MAP part {part_idx}] Done in {elapsed:.2f}s | rows={total_rows} | matched_1c={matched_rows} | RSS={rss_peak_mb:.2f} MiB -> s3://{args.bucket}/{out_key}",
        flush=True,
    )


def run_reduce(args):
    t0 = time.time()
    s3 = get_s3_client(args.endpoint, args.access_key, args.secret_key)

    total_rows = 0
    matched_rows = 0
    agg_pairs = defaultdict(int)
    agg_singles = defaultdict(int)

    for i in range(args.total_parts):
        key = f"{args.parts_prefix}/part-{i}.json"
        obj = s3.get_object(Bucket=args.bucket, Key=key)
        data = json.loads(obj["Body"].read().decode("utf-8"))
        total_rows += data["total_rows"]
        matched_rows += data["matched_1c"]
        for k, v in data["single_counts"].items():
            agg_singles[k] += v
        for k, v in data["pair_counts"].items():
            agg_pairs[k] += v
        print(f"[REDUCE] Loaded {key}: rows={data['total_rows']}, matched_1c={data['matched_1c']}", flush=True)

    top10_pairs = sorted(agg_pairs.items(), key=lambda x: x[1], reverse=True)[:10]
    top5_single = sorted(agg_singles.items(), key=lambda x: x[1], reverse=True)[:5]
    elapsed = time.time() - t0

    print(f"[REDUCE] Done in {elapsed:.2f}s | total_rows={total_rows} | total_matched_1c={matched_rows}", flush=True)
    print("[REDUCE] Top-5 single skills:", top5_single, flush=True)
    print("[REDUCE] Top-10 skill pairs:", flush=True)
    for idx, (pair, cnt) in enumerate(top10_pairs, 1):
        print(f"  {idx:2d}. {pair}: {cnt}", flush=True)

    result = {
        "mode": "reduce",
        "total_parts": args.total_parts,
        "total_rows": total_rows,
        "matched_1c": matched_rows,
        "elapsed_sec": round(elapsed, 2),
        "top5_single": top5_single,
        "top10_pairs": top10_pairs,
    }
    s3.put_object(
        Bucket=args.bucket,
        Key=args.result_key,
        Body=json.dumps(result, ensure_ascii=False, indent=2).encode("utf-8"),
    )
    print(f"[REDUCE] Saved final result to s3://{args.bucket}/{args.result_key}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="1C Skill Pairs Analyzer for Kubernetes")
    parser.add_argument("--mode", choices=["full", "map", "reduce"], default="full")
    parser.add_argument("--input-file", default=None, help="Local CSV path (optional for full mode)")
    parser.add_argument("--output-file", default=None, help="Local JSON output path")
    parser.add_argument("--endpoint", default=os.environ.get("S3_ENDPOINT", "http://rustfs:9000"))
    parser.add_argument("--access-key", default=os.environ.get("S3_ACCESS_KEY", "hhadmin"))
    parser.add_argument("--secret-key", default=os.environ.get("S3_SECRET_KEY", "hhadmin-secret"))
    parser.add_argument("--bucket", default=os.environ.get("S3_BUCKET", "hh-lake"))
    parser.add_argument("--key", default=os.environ.get("S3_KEY", "it_vacancies_2024.csv"))
    parser.add_argument("--part-index", type=int, default=None)
    parser.add_argument("--total-parts", type=int, default=int(os.environ.get("TOTAL_PARTS", "4")))
    parser.add_argument("--parts-prefix", default="parts")
    parser.add_argument("--result-key", default="results/top10_pairs.json")
    parser.add_argument("--sleep-after", type=int, default=0)
    args = parser.parse_args()

    if args.mode == "full":
        run_full(args)
    elif args.mode == "map":
        run_map(args)
    elif args.mode == "reduce":
        run_reduce(args)

    if args.sleep_after > 0:
        print(f"Sleeping {args.sleep_after}s...", flush=True)
        time.sleep(args.sleep_after)


if __name__ == "__main__":
    main()
