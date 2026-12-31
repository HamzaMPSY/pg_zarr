"""Publish only the five files needed to run the offline parcel explorer."""

from pathlib import Path

from mkdocs.structure.files import File


def on_files(files, config):
    grid = Path(__file__).resolve().parents[1] / "site"
    for name in ("index.html", "explore.js", "style.css", "layers.svg", "contours.svg"):
        files.append(
            File.generated(config, f"explore/{name}", abs_src_path=str(grid / name))
        )


def on_page_markdown(markdown, *, page, **kwargs):
    # GitHub needs the public URL. MkDocs can link to its own bundled copy.
    if page.file.src_uri == "index.md":
        return markdown.replace(
            "](https://hamzampsy.github.io/pg_zarr/explore/)",
            "](explore/index.html)",
            1,
        )
    return markdown
