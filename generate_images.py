#!/usr/bin/env python3

from __future__ import annotations

import html
import os
from pathlib import Path
from typing import Dict

from github_stats import Stats


OUTPUT_DIR = Path("generated")
TEMPLATES_DIR = Path("templates")


def generate_overview(s: Stats, output_dir: Path = OUTPUT_DIR) -> None:
    """
    Generate an SVG badge with summary statistics.
    """
    output = (TEMPLATES_DIR / "overview.svg").read_text(encoding="utf-8")

    changed = s.lines_changed[0] + s.lines_changed[1]
    replacements = {
        "{{ name }}": html.escape(s.name),
        "{{ stars }}": f"{s.stargazers:,}",
        "{{ forks }}": f"{s.forks:,}",
        "{{ contributions }}": f"{s.total_contributions:,}",
        "{{ lines_changed }}": f"{changed:,}",
        "{{ views }}": f"{s.views:,}",
        "{{ repos }}": f"{len(s.repos):,}",
    }
    for placeholder, value in replacements.items():
        output = output.replace(placeholder, value)

    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "overview.svg").write_text(output, encoding="utf-8", newline="\n")


def generate_languages(s: Stats, output_dir: Path = OUTPUT_DIR) -> None:
    """
    Generate an SVG badge with summary languages used.
    """
    output = (TEMPLATES_DIR / "languages.svg").read_text(encoding="utf-8")

    progress_parts = []
    lang_list_parts = []
    sorted_languages = sorted(
        s.languages.items(),
        key=lambda item: (-item[1].get("size", 0), item[0]),
    )
    for lang, data in sorted_languages:
        color = data.get("color") or "#000000"
        prop = data.get("prop", 0.0)
        escaped_lang = html.escape(lang)
        escaped_color = html.escape(str(color))

        progress_parts.append(
            f'<span style="background-color: {escaped_color};'
            f'width: {prop:0.3f}%;" '
            f'class="progress-item"></span>'
        )
        lang_list_parts.append(
            f"""
<li>
<svg xmlns="http://www.w3.org/2000/svg" class="octicon" style="fill:{escaped_color};"
viewBox="0 0 16 16" version="1.1" width="16" height="16"><path
fill-rule="evenodd" d="M8 4a4 4 0 100 8 4 4 0 000-8z"></path></svg>
<span class="lang">{escaped_lang}</span>
<span class="percent">{prop:0.2f}%</span>
</li>

"""
        )

    output = output.replace("{{ progress }}", "".join(progress_parts))
    output = output.replace("{{ lang_list }}", "".join(lang_list_parts))

    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "languages.svg").write_text(output, encoding="utf-8", newline="\n")


def write_github_outputs(outputs: Dict[str, str]) -> None:
    github_output = os.getenv("GITHUB_OUTPUT")
    if not github_output:
        return
    with open(github_output, "a", encoding="utf-8", newline="\n") as fh:
        for key, value in outputs.items():
            fh.write(f"{key}={value}\n")


def main() -> None:
    """
    Generate all SVG badges.
    """
    access_token = os.getenv("ACCESS_TOKEN")
    if not access_token:
        raise RuntimeError("A personal access token (ACCESS_TOKEN) is required to proceed!")

    user = os.getenv("GITHUB_ACTOR")
    if not user:
        raise RuntimeError("Environment variable GITHUB_ACTOR must be set.")

    exclude_repos = os.getenv("EXCLUDED")
    excluded_repos = (
        {x.strip() for x in exclude_repos.split(",") if x.strip()}
        if exclude_repos
        else None
    )
    exclude_langs = os.getenv("EXCLUDED_LANGS")
    excluded_langs = (
        {x.strip() for x in exclude_langs.split(",") if x.strip()}
        if exclude_langs
        else None
    )
    raw_ignore_forked_repos = os.getenv("EXCLUDE_FORKED_REPOS")
    ignore_forked_repos = bool(
        raw_ignore_forked_repos
        and raw_ignore_forked_repos.strip().lower() != "false"
    )
    cache_path = os.getenv("STATS_CACHE_PATH")

    stats = Stats(
        user,
        access_token,
        exclude_repos=excluded_repos,
        exclude_langs=excluded_langs,
        ignore_forked_repos=ignore_forked_repos,
        cache_path=cache_path,
    ).load()

    generate_languages(stats)
    generate_overview(stats)

    m = stats.metrics
    write_github_outputs(
        {
            "cache_updated": "true" if m.get("cache_updated") else "false",
            "cache_hash": str(m.get("cache_hash", "")),
        }
    )
    print(
        f"Generated SVGs in {m.get('elapsed_seconds', 0):.2f}s "
        f"(repos: {m.get('repos_total', 0)}, "
        f"contributors cached: {m.get('contributors_cached', 0)}, "
        f"fetched: {m.get('contributors_fetched', 0)}, "
        f"empty: {m.get('contributors_empty', 0)}, "
        f"incomplete: {m.get('contributors_incomplete', 0)}, "
        f"cache_updated: {m.get('cache_updated', False)})"
    )


if __name__ == "__main__":
    main()
