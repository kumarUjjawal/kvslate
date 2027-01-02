#!/usr/bin/env python3
"""Check local links, assets, and fragments in the Pages source."""

from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


class Page(HTMLParser):
    def __init__(self, path):
        super().__init__(convert_charrefs=True)
        self.ids = set()
        self.references = []
        self.feed(path.read_text(encoding="utf-8"))
        self.close()

    def handle_starttag(self, tag, attributes):
        attrs = dict(attributes)
        if "id" in attrs:
            self.ids.add(attrs["id"])
        for name in ("href", "src"):
            if name in attrs:
                self.references.append((self.getpos()[0], tag, name, attrs[name]))


def main():
    root = Path(__file__).resolve().parents[1] / "site"
    pages = {path: Page(path) for path in sorted(root.rglob("*.html"))}
    if root / "index.html" not in pages:
        raise SystemExit("site/index.html is missing.")

    errors = []
    checked = 0
    for path, page in pages.items():
        for line, tag, attribute, value in page.references:
            url = urlsplit(value)
            if tag == "a" and attribute == "href" and url.scheme in ("http", "https"):
                continue

            location = f"{path.relative_to(root)}:{line}: {value!r}"
            local_path = unquote(url.path)
            if url.scheme or url.netloc or local_path.startswith("/"):
                errors.append(f"{location} must use a relative URL.")
                continue

            target = (path.parent / local_path).resolve() if local_path else path
            if target.is_dir():
                target = target / "index.html"
            if not target.is_relative_to(root) or not target.is_file():
                errors.append(f"{location} has no target in site/.")
                continue

            fragment = unquote(url.fragment)
            if fragment and (target not in pages or fragment not in pages[target].ids):
                errors.append(f"{location} has no matching id.")
                continue

            checked += 1

    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked {checked} local references across {len(pages)} pages.")


if __name__ == "__main__":
    main()
