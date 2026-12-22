"""Finish a Jekyll build with section search, agent docs and internal link checks."""

import json
import re
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urldefrag, urljoin
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
BASE = "https://leonardovida.github.io/duckdb-sqlalchemy/"


class Page(HTMLParser):
    """Use the rendered headings so search and links use Jekyll's actual IDs."""

    def __init__(self, path: Path) -> None:
        super().__init__()
        self.url = "" if path.name == "index.html" else path.name
        self.ids: set[str] = set()
        self.links: list[str] = []
        self.sections: list[dict[str, str]] = []
        self.article = self.heading = False
        self.description = self.canonical = ""
        self.feed(path.read_text(encoding="utf-8"))
        self.close()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr = {k: v for k, v in attrs if v}
        if "id" in attr:
            self.ids.add(attr["id"])
        for key in ("href", "src"):
            if key in attr:
                self.links.append(attr[key])
        if tag == "link" and attr.get("rel") == "canonical":
            self.canonical = attr["href"]
        if tag == "meta" and attr.get("name") == "description":
            self.description = attr["content"]
        if tag == "article":
            self.article = True
        if self.article and tag in {"h1", "h2", "h3"}:
            self.heading = True
            self.sections.append(
                {"url": (self.url or "./") + "#" + attr["id"], "title": "", "text": ""}
            )

    def handle_endtag(self, tag: str) -> None:
        if tag == "article":
            self.article = False
        if tag in {"h1", "h2", "h3"}:
            self.heading = False

    def handle_data(self, data: str) -> None:
        if self.article and self.sections:
            if self.heading:
                self.sections[-1]["title"] += data
            else:
                self.sections[-1]["text"] += data.lower()


def build(site: Path) -> None:
    pages = {path.name: Page(path) for path in sorted(site.glob("*.html"))}
    sitemap = ElementTree.parse(site / "sitemap.xml")
    urls = {node.text for node in sitemap.findall(".//{*}loc")}
    index = []
    errors = []
    descriptions = set()
    for name, page in pages.items():
        if page.canonical != BASE + page.url or page.canonical not in urls:
            errors.append(f"{name}: check canonical URL and sitemap")
        if not page.description or page.description in descriptions:
            errors.append(f"{name}: missing or duplicate description")
        descriptions.add(page.description)
        for section in page.sections:
            section["page"] = page.sections[0]["title"]
            section["text"] = " ".join(section["text"].split())
            index.append(section)
    (site / "search.json").write_text(
        json.dumps(index, ensure_ascii=False), encoding="utf-8"
    )

    # Keep one source for the agent index. Link the historical archive separately
    # so a request for current guidance doesn't also retrieve obsolete defaults.
    guide_index = (ROOT / "llms.txt").read_text(encoding="utf-8")
    (site / "llms.txt").write_text(guide_index, encoding="utf-8")
    full = [guide_index]
    for name in pages:
        if name == "index.html":
            continue
        source = (ROOT / "docs" / name).with_suffix(".md")
        body = source.read_text(encoding="utf-8").split("\n---\n", 1)[1]
        body = re.sub(
            r"\]\(([^)]+)\)", lambda m: "](" + urljoin(BASE + name, m[1]) + ")", body
        )
        body = body.strip()
        (site / name).with_suffix(".md").write_text(body + "\n", encoding="utf-8")
        if name != "breaking-changes.html":
            full.append(body)
    (site / "llms-full.txt").write_text("\n\n".join(full) + "\n", encoding="utf-8")

    def check(origin: str, link: str) -> None:
        url, anchor = urldefrag(urljoin(BASE + origin, link))
        if not url.startswith(BASE):
            return
        target = url.removeprefix(BASE) or "index.html"
        if not (site / target).is_file() or (
            anchor and target in pages and unquote(anchor) not in pages[target].ids
        ):
            errors.append(f"{origin}: broken link {link}")

    for name, page in pages.items():
        for link in page.links:
            check(name, link)
    for name in ("llms.txt", "README.md"):
        for link in re.findall(
            r"\]\((https?://[^)]+)\)", (ROOT / name).read_text(encoding="utf-8")
        ):
            check(name, link)
    if errors:
        raise SystemExit("\n".join(sorted(set(errors))))
    print(f"Checked {len(pages)} pages and indexed {len(index)} sections.")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
