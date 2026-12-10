"""Pinned free research subsets. Never executes downloaded code."""

import hashlib
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import urlopen

from ml_support import can_download

ROOT = Path(__file__).resolve().parents[1] / "outputs/ml_lab"
SOURCES = [
    (
        "Slinky21/Pumpfun_Memecoin_Corpus",
        "13bec2bf3089d56d50c35e602616d1b993bb37f5",
        [
            (
                "tokens.parquet",
                214405469,
                "c005d86d424013e5c78701161b025f3d8c3d472afb61466e0ad6fd5afe9e8ea6",
            ),
            (
                "snapshots.parquet",
                570740794,
                "41b6a221dca6ea01d68fac2129c3c5cd3966a27839f267e0f6aa4e980b6fc7d8",
            ),
        ],
    ),
    (
        "pumpdatafun/pump-fun-trades-sample",
        "60ab4739e4a0d4f99e1aae7486e9b6320602c50b",
        [
            (
                "launches/pumpdata-2026-10-15-launches.parquet",
                3435410,
                "04a6f8ace521b583293f681a04b4668511d71d5f8223770c957d27cf9d1c3b5c",
            ),
            (
                "data/pumpdata-2026-10-15-00003-of-00004.parquet",
                220259269,
                "18fea31f9c88c5e8c24626b47bde26d71c1933e0a735b5af8279ca89bbadb7c6",
            ),
            (
                "data/pumpdata-2026-10-15-00000-of-00004.parquet",
                433811129,
                "66ebe6f395192e6c1a512cd66937b89388c8d792dec0d602a6f0fdc018a2edbd",
            ),
            (
                "data/pumpdata-2026-10-15-00001-of-00004.parquet",
                423759973,
                "cdb248d92d4689e44d76ac8584fdca4b9855d96f22a8eacc532be365d49a5146",
            ),
            (
                "data/pumpdata-2026-10-15-00002-of-00004.parquet",
                411359433,
                "6e8c3be8aa5681d352c5bb1f2d1b1c5bb3d2d7c337518ba8dfde25f4114f8fc0",
            ),
        ],
    ),
]

LOOPHOLETAPE_REVISION = "daed547e9a015cc6c0367946180558762b2e9690"
LOOPHOLETAPE_TREE = (
    "https://huggingface.co/api/datasets/loopholetape/pumpfun-launches/tree/"
    + LOOPHOLETAPE_REVISION
    + "/data/launches?recursive=true&expand=true"
)


def download():
    raw = ROOT / "raw"
    raw.mkdir(exist_ok=True, parents=True)
    manifest = []
    for repo, revision, files in SOURCES:
        for name, size, digest in files:
            dest = raw / Path(name).name
            part = dest.with_suffix(".part")
            if not dest.exists():
                if not can_download(raw, size):
                    raise RuntimeError(
                        "Download paused: preserve 50 GiB free and keep project storage below 100 GiB"
                    )
                url = f"https://huggingface.co/datasets/{repo}/resolve/{revision}/{name}"
                subprocess.run(
                    [
                        "curl",
                        "-fsSL",
                        "--retry",
                        "3",
                        "--connect-timeout",
                        "15",
                        "--max-time",
                        "1200",
                        "-o",
                        str(part),
                        url,
                    ],
                    check=True,
                )
            candidate = dest if dest.exists() else part
            with candidate.open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            if actual != digest or candidate.stat().st_size != size:
                raise ValueError(f"Checksum or length mismatch for {name}")
            if candidate == part:
                part.replace(dest)
            manifest.append(
                dict(
                    repo=repo,
                    revision=revision,
                    file=name,
                    bytes=size,
                    sha256=digest,
                    license="MIT metadata; see dataset card for caveats"
                    if repo.startswith("Slinky21/")
                    else "CC-BY-4.0",
                )
            )
            print(name, size, "verified", flush=True)

    # A separate attribution/licensing-compatible dataset with 2.3m one-row-
    # per-launch observations. Download only the documented complete-decoder
    # launches subset; do not fetch the much larger, repeated feature table.
    with urlopen(LOOPHOLETAPE_TREE, timeout=30) as response:
        tree = json.load(response)
    files = [
        x for x in tree if x.get("path", "").endswith(".parquet") and isinstance(x.get("lfs"), dict)
    ]
    if not files:
        raise RuntimeError("Pinned Loopholetape dataset tree returned no parquet files")
    total = sum(int(x["size"]) for x in files)
    missing_bytes = sum(
        int(item["size"])
        for item in files
        if not (raw / "loopholetape_launches" / Path(item["path"]).name).exists()
    )
    if not can_download(raw, missing_bytes):
        raise RuntimeError(
            "Download paused: preserve 50 GiB free and keep project storage below 100 GiB"
        )
    subdir = raw / "loopholetape_launches"
    subdir.mkdir(exist_ok=True)

    def fetch(item):
        name = Path(item["path"]).name
        size = int(item["size"])
        digest = item["lfs"]["oid"]
        dest = subdir / name
        part = dest.with_suffix(".part")
        if dest.exists():
            candidate = dest
        else:
            url = (
                "https://huggingface.co/datasets/loopholetape/pumpfun-launches/resolve/"
                + LOOPHOLETAPE_REVISION
                + "/"
                + item["path"]
            )
            subprocess.run(
                [
                    "curl",
                    "-fsSL",
                    "--retry",
                    "3",
                    "--connect-timeout",
                    "15",
                    "--max-time",
                    "300",
                    "-o",
                    str(part),
                    url,
                ],
                check=True,
            )
            candidate = part
        with candidate.open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != digest or candidate.stat().st_size != size:
            raise ValueError(f"Checksum or length mismatch for {item['path']}")
        if candidate == part:
            part.replace(dest)
        return dict(
            repo="loopholetape/pumpfun-launches",
            revision=LOOPHOLETAPE_REVISION,
            file=item["path"],
            bytes=size,
            sha256=digest,
            license="CC-BY-4.0",
            attribution="loopholetape, pump.fun launches with outcomes (2026)",
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        for item in pool.map(fetch, files):
            manifest.append(item)
    print(
        f"Loopholetape complete-decoder subset: {len(files)} files, {total} bytes verified",
        flush=True,
    )
    (ROOT / "sources.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")


if __name__ == "__main__":
    download()
