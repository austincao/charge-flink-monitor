#!/usr/bin/env python3

import argparse
import html
import json
import re
import subprocess
from pathlib import Path


IGNORE_PATHS = {"/", "/portal", "/portal/", "/guide/portal/"}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Render portal index.html from nginx routes.")
    parser.add_argument("--host", required=True, help="Remote ECS host.")
    parser.add_argument("--user", default="root", help="SSH user.")
    parser.add_argument(
        "--nginx-conf",
        default="/etc/nginx/conf.d/html-tutor.conf",
        help="Remote nginx config path.",
    )
    parser.add_argument(
        "--metadata",
        default=str(Path(__file__).with_name("sites.json")),
        help="Path to portal site metadata JSON.",
    )
    parser.add_argument(
        "--template",
        default=str(Path(__file__).with_name("template.html")),
        help="Path to portal HTML template.",
    )
    parser.add_argument(
        "--output",
        default=str(Path(__file__).with_name("index.html")),
        help="Output HTML path.",
    )
    return parser.parse_args()


def run_ssh(host: str, user: str, remote_cmd: str) -> str:
    result = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", f"{user}@{host}", remote_cmd],
        check=True,
        text=True,
        capture_output=True,
    )
    return result.stdout


def parse_locations(conf_text: str) -> list[dict[str, str]]:
    routes = []
    current = None
    for raw_line in conf_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue

        match = re.match(r"location\s+(=)\s+(\S+)\s*\{", line)
        if match:
            current = {"modifier": match.group(1), "path": match.group(2)}
            continue

        match = re.match(r"location\s+(\S+)\s*\{", line)
        if match:
            current = {"modifier": "", "path": match.group(1)}
            continue

        if current is None:
            continue

        if line.startswith("alias "):
            current["alias"] = line[len("alias ") :].rstrip(";")
            continue

        if line == "}":
            path = current.get("path", "")
            alias = current.get("alias")
            if current.get("modifier") != "=" and alias and path not in IGNORE_PATHS:
                routes.append({"path": path, "alias": alias})
            current = None

    return routes


def slug_to_title(path: str) -> str:
    slug = path.strip("/").split("/")[-1]
    words = [part for part in slug.split("-") if part]
    return " ".join(word.upper() if len(word) <= 4 else word.capitalize() for word in words) or path


def infer_section(path: str) -> str:
    if path.startswith("/guide/"):
        return "guide"
    if path.startswith("/math/"):
        return "math"
    return "misc"


def infer_site(path: str, alias: str) -> dict[str, str | int]:
    return {
        "section": infer_section(path),
        "order": 1000,
        "emoji": "🧭",
        "title": slug_to_title(path),
        "desc": f"自动发现：{alias}",
        "tag": "自动发现",
        "keywords": f"{path} {alias}",
        "card_glow": "rgba(96, 165, 250, 0.18)",
        "tag_bg": "rgba(96, 165, 250, 0.16)",
        "tag_fg": "#bfdbfe",
    }


def load_metadata(path: str) -> dict:
    return json.loads(Path(path).read_text())


def render_card(path: str, site: dict) -> str:
    styles = (
        f"--card-glow: {site['card_glow']}; "
        f"--tag-bg: {site['tag_bg']}; "
        f"--tag-fg: {site['tag_fg']}"
    )
    return f"""          <a
            class="card"
            href="{html.escape(path, quote=True)}"
            style="{html.escape(styles, quote=True)}"
            data-keywords="{html.escape(site['keywords'], quote=True)}"
          >
            <div class="card-top">
              <span class="card-emoji">{html.escape(site['emoji'])}</span>
              <span class="card-path">{html.escape(path)}</span>
            </div>
            <div class="card-title">{html.escape(site['title'])}</div>
            <p class="card-desc">{html.escape(site['desc'])}</p>
            <span class="card-tag">{html.escape(site['tag'])}</span>
          </a>"""


def render_sections(routes: list[dict[str, str]], metadata: dict) -> tuple[str, int]:
    section_defs = metadata["sections"]
    site_overrides = metadata["sites"]
    grouped: dict[str, list[tuple[str, dict]]] = {section["id"]: [] for section in section_defs}

    for route in routes:
        path = route["path"]
        site = dict(infer_site(path, route["alias"]))
        site.update(site_overrides.get(path, {}))
        grouped.setdefault(site["section"], []).append((path, site))

    section_html_parts = []
    site_count = 0
    for section in section_defs:
        items = grouped.get(section["id"], [])
        if not items:
            continue

        items.sort(key=lambda item: (int(item[1].get("order", 1000)), item[0]))
        cards_html = "\n".join(render_card(path, site) for path, site in items)
        site_count += len(items)
        section_html_parts.append(
            f"""
      <section class="grid-section" data-section="{html.escape(section['id'], quote=True)}">
        <div class="sec-head">
          <div class="sec-icon">{html.escape(section['icon'])}</div>
          <div>
            <h2>{html.escape(section['title'])}</h2>
            <p>{html.escape(section['subtitle'])}</p>
          </div>
        </div>
        <div class="cards">
{cards_html}
        </div>
      </section>""".rstrip()
        )

    return "\n\n".join(section_html_parts), site_count


def main() -> None:
    args = parse_args()
    conf_text = run_ssh(args.host, args.user, f"cat {args.nginx_conf}")
    metadata = load_metadata(args.metadata)
    template = Path(args.template).read_text()
    routes = parse_locations(conf_text)
    sections_html, site_count = render_sections(routes, metadata)
    output_html = template.replace("{{sections_html}}", sections_html).replace(
        "{{site_count}}", str(site_count)
    )
    Path(args.output).write_text(output_html)


if __name__ == "__main__":
    main()
