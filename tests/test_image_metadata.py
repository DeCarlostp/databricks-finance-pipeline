"""scripts/image_metadata.py: CI fails on image metadata, and stripping it
leaves the pixels exactly as they were."""

import importlib.util
import struct
import zlib
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
_spec = importlib.util.spec_from_file_location(
    "image_metadata", ROOT / "scripts" / "image_metadata.py"
)
image_metadata = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(image_metadata)


def chunk(kind: bytes, body: bytes) -> bytes:
    crc = zlib.crc32(kind + body) & 0xFFFFFFFF
    return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", crc)


def png(colour: int = 6, extra: bytes = b"", width: int = 4, height: int = 3):
    """A small valid PNG; `extra` chunks go right after IHDR."""
    channels = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}[colour]
    rows = b"".join(
        b"\x00" + bytes((x * 37 + y * 11) % 256 for x in range(width * channels))
        for y in range(height)
    )
    palette = chunk(b"PLTE", bytes(range(48))) if colour == 3 else b""
    return (
        image_metadata.SIGNATURE
        + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, colour, 0, 0, 0))
        + extra
        + palette
        + chunk(b"IDAT", zlib.compress(rows))
        + chunk(b"IEND", b"")
    )


XMP = chunk(b"iTXt", b"XML:com.adobe.xmp\x00\x00\x00\x00\x00<x:xmpmeta/>")
EXIF = chunk(b"eXIf", b"MM\x00*\x00\x00\x00\x08\x00\x00")
SOFTWARE = chunk(b"tEXt", b"Software\x00macOS screenshot")
TIME = chunk(b"tIME", struct.pack(">HBBBBB", 2026, 12, 23, 9, 0, 0))
APPLE = chunk(b"iDOT", b"\x00" * 28)
SRGB = chunk(b"sRGB", b"\x00")
PHYS = chunk(b"pHYs", struct.pack(">IIB", 5669, 5669, 1))


def idat_and_ihdr(data: bytes) -> list[bytes]:
    return [
        raw for kind, raw in image_metadata.chunks(data) if kind in (b"IHDR", b"IDAT")
    ]


@pytest.mark.parametrize(
    "extra",
    [XMP, EXIF, SOFTWARE, TIME, APPLE],
    ids=["xmp", "exif", "text", "time", "idot"],
)
def test_check_fails_on_metadata(tmp_path, extra):
    path = tmp_path / "shot.png"
    path.write_bytes(png(extra=extra))
    assert image_metadata.problems(path)
    assert image_metadata.main(["--check", str(tmp_path)]) == 1


def test_check_passes_a_clean_png_with_colour_chunks(tmp_path):
    (tmp_path / "shot.png").write_bytes(png(extra=SRGB + PHYS))
    assert image_metadata.main(["--check", str(tmp_path)]) == 0


@pytest.mark.parametrize("colour", [0, 3, 4], ids=["grey", "palette", "grey-alpha"])
def test_check_fails_on_palette_or_greyscale(tmp_path, colour):
    path = tmp_path / "shot.png"
    path.write_bytes(png(colour=colour))
    assert any("not RGB or RGBA" in p for p in image_metadata.problems(path))


def test_check_fails_on_other_image_formats(tmp_path):
    (tmp_path / "shot.jpg").write_bytes(b"\xff\xd8\xff\xe1Exif")
    assert image_metadata.main(["--check", str(tmp_path)]) == 1


def test_strip_removes_metadata_and_keeps_pixels_byte_for_byte(tmp_path):
    original = png(colour=2, extra=XMP + EXIF + SOFTWARE + TIME + APPLE + SRGB + PHYS)
    path = tmp_path / "shot.png"
    path.write_bytes(original)

    assert image_metadata.main(["--strip", str(tmp_path)]) == 0

    stripped = path.read_bytes()
    kinds = [kind for kind, _ in image_metadata.chunks(stripped)]
    assert kinds == [b"IHDR", b"sRGB", b"pHYs", b"IDAT", b"IEND"]
    assert idat_and_ihdr(stripped) == idat_and_ihdr(original)
    assert image_metadata.colour_type(stripped) == 2
    assert image_metadata.problems(path) == []


def test_strip_leaves_a_clean_file_untouched(tmp_path):
    clean = png(extra=PHYS)
    path = tmp_path / "shot.png"
    path.write_bytes(clean)
    image_metadata.main(["--strip", str(tmp_path)])
    assert path.read_bytes() == clean


def test_docs_images_are_clean():
    found = image_metadata.images(ROOT / "docs" / "images")
    assert found, "docs/images should hold the dashboard screenshots"
    for path in found:
        assert image_metadata.problems(path) == [], path.name
