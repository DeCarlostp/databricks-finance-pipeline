"""Check or strip metadata in the PNGs under docs/images.

    uv run python scripts/image_metadata.py --check docs/images
    uv run python scripts/image_metadata.py --strip docs/images

A PNG is a list of chunks. Pixels live in IDAT; EXIF lives in an eXIf
chunk, XMP and other text (software, author, comments) in tEXt, zTXt and
iTXt chunks, and the save time in tIME. Stripping copies only the chunks in
KEEP, byte for byte, and drops the rest. IHDR and IDAT are never decoded or
re-encoded, so the pixels, bit depth and colour type stay exactly as they
were: no quality setting, no palette, no loss.

--check fails (exit 1) if any image:
  - is not a PNG (only PNGs are allowed in docs/images),
  - has EXIF, XMP, text or a timestamp, or any chunk not in KEEP,
  - is palette based or greyscale (colour type 0, 3 or 4), because
    screenshots should be full colour RGB or RGBA.
"""

import argparse
import struct
import sys
from pathlib import Path

SIGNATURE = b"\x89PNG\r\n\x1a\n"

# Chunks that hold pixels, transparency or how to show colour. None of them
# can carry EXIF, XMP or free text.
KEEP = {
    b"IHDR",
    b"PLTE",
    b"IDAT",
    b"IEND",
    b"tRNS",
    b"cHRM",
    b"gAMA",
    b"iCCP",
    b"sBIT",
    b"sRGB",
    b"cICP",
    b"pHYs",
    b"bKGD",
}

# Colour types from the PNG spec: 2 is RGB, 6 is RGBA.
FULL_COLOUR = {2, 6}
IMAGE_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif", ".webp", ".heic", ".tif", ".tiff"}


def chunks(data: bytes) -> list[tuple[bytes, bytes]]:
    """The (type, raw chunk bytes) of every chunk, in order."""
    if not data.startswith(SIGNATURE):
        raise ValueError("not a PNG")
    out, i = [], len(SIGNATURE)
    while i < len(data):
        if i + 8 > len(data):
            raise ValueError("truncated chunk header")
        (length,) = struct.unpack(">I", data[i : i + 4])
        kind = data[i + 4 : i + 8]
        end = i + 12 + length
        if end > len(data):
            raise ValueError(f"truncated {kind!r} chunk")
        out.append((kind, data[i:end]))
        i = end
        if kind == b"IEND":
            break
    if not out or out[0][0] != b"IHDR" or out[-1][0] != b"IEND":
        raise ValueError("a PNG must start with IHDR and end with IEND")
    return out


def colour_type(data: bytes) -> int:
    _, ihdr = chunks(data)[0]
    return ihdr[8 + 9]


def strip(data: bytes) -> bytes:
    """The PNG with every chunk outside KEEP removed, the rest unchanged."""
    return SIGNATURE + b"".join(raw for kind, raw in chunks(data) if kind in KEEP)


def problems(path: Path) -> list[str]:
    """What is wrong with one image, in plain English. Empty if nothing."""
    if path.suffix.lower() != ".png":
        return ["not a PNG; only PNGs are allowed in docs/images"]
    try:
        data = path.read_bytes()
        found = chunks(data)
    except ValueError as error:
        return [f"can't be read as a PNG: {error}"]
    issues = []
    extra = sorted({k.decode("latin-1") for k, _ in found if k not in KEEP})
    if extra:
        issues.append(f"has metadata chunks {', '.join(extra)}; run --strip")
    if colour_type(data) not in FULL_COLOUR:
        issues.append(
            f"colour type {colour_type(data)} is not RGB or RGBA "
            "(palette or greyscale); export the original screenshot again"
        )
    return issues


def images(folder: Path) -> list[Path]:
    return sorted(
        p
        for p in folder.rglob("*")
        if p.is_file() and p.suffix.lower() in IMAGE_SUFFIXES
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="fail on metadata")
    mode.add_argument("--strip", action="store_true", help="remove metadata")
    parser.add_argument("folder", type=Path, nargs="?", default=Path("docs/images"))
    args = parser.parse_args(argv)

    failed = 0
    for path in images(args.folder):
        if args.strip and path.suffix.lower() == ".png":
            data = path.read_bytes()
            cleaned = strip(data)
            if cleaned != data:
                path.write_bytes(cleaned)
                print(f"stripped {path} ({len(data) - len(cleaned)} bytes)")
        issues = problems(path)
        for issue in issues:
            print(f"FAIL {path}: {issue}")
        failed += bool(issues)
    print(f"{len(images(args.folder))} image(s) checked, {failed} with problems")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
