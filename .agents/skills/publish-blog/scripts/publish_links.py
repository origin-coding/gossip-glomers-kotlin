#!/usr/bin/env python3
"""生成 CSDN / 掘金的平台内链替换表。

用法（在项目根目录）：
    python3 .agents/skills/publish-blog/scripts/publish_links.py blog/06-gcounter.md
    python3 .agents/skills/publish-blog/scripts/publish_links.py 06-gcounter --platform juejin
    python3 .agents/skills/publish-blog/scripts/publish_links.py blog/06-gcounter.md --out /tmp/links.md

输出目录（默认 ~/Desktop/<slug>/links.md）：

只扫描 blog/*.md 中指向本仓库博客的 GitHub 链接；不改源文，也不访问网络。
"""
from __future__ import annotations

import argparse
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

def find_repo_root():
    for parent in Path(__file__).resolve().parents:
        if (parent / "blog" / "platforms.toml").is_file():
            return parent
    sys.exit("找不到项目根目录：需要位于包含 blog/platforms.toml 的仓库内")


ROOT = find_repo_root()

BLOG_DIR = ROOT / "blog"
PLATFORMS_PATH = BLOG_DIR / "platforms.toml"
PUBLICATIONS_PATH = BLOG_DIR / "publications.toml"
GITHUB_BLOG_PREFIX = (
    "https://github.com/origin-coding/gossip-glomers-kotlin/blob/main/blog/"
)
INTERNAL_LINK_RE = re.compile(
    re.escape(GITHUB_BLOG_PREFIX) + r"([0-9]{2}-[A-Za-z0-9_-]+)\.md"
)


@dataclass(frozen=True)
class LinkOccurrence:
    line: int
    label: str
    url: str
    target: str


def load_toml(path: Path) -> dict:
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        sys.exit(f"找不到文件：{path.relative_to(ROOT)}")
    except tomllib.TOMLDecodeError as exc:
        sys.exit(f"无法解析 {path.relative_to(ROOT)}：{exc}")


def post_paths() -> list[Path]:
    return sorted(BLOG_DIR.glob("[0-9][0-9]-*.md"))


def post_title(path: Path) -> str:
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("# "):
            return line[2:].strip()
    return "（未找到一级标题）"


def normalize_slug(raw: str, slugs: list[str]) -> str:
    candidate = Path(raw).stem if raw.endswith(".md") else Path(raw).name
    candidate = candidate.removesuffix(".md")
    if candidate not in slugs:
        known = "、".join(slugs)
        sys.exit(f"找不到文章 {raw!r}；可选：{known}")
    return candidate


def find_internal_links(text: str) -> list[LinkOccurrence]:
    occurrences: list[LinkOccurrence] = []
    in_fence = False
    for line_no, line in enumerate(text.splitlines(), 1):
        stripped = line.lstrip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        for match in INTERNAL_LINK_RE.finditer(line):
            label_match = re.search(
                r"\[([^\]]+)\]\(" + re.escape(match.group(0)) + r"\)", line
            )
            occurrences.append(
                LinkOccurrence(
                    line=line_no,
                    label=label_match.group(1) if label_match else "—",
                    url=match.group(0),
                    target=match.group(1),
                )
            )
    return occurrences


def code_cell(value: str) -> str:
    return "`" + value.replace("|", "\\|").replace("\n", " ") + "`"


def target_cell(value: str) -> str:
    return code_cell(value) if value else "待登记"


def publish_url(posts: dict, slug: str, platform: str) -> str:
    entry = posts.get(slug)
    if not isinstance(entry, dict):
        return ""
    value = entry.get(platform, "")
    return value.strip() if isinstance(value, str) else ""


def neighbor_line(slug: str | None, slugs: list[str], posts: dict, platforms: dict) -> str:
    if slug is None:
        return "暂无"
    lines = [f"`{slug}` — {post_title(BLOG_DIR / f'{slug}.md')}"]
    urls = []
    for key, config in platforms.items():
        url = publish_url(posts, slug, key)
        urls.append(f"{config['name']}：{url}" if url else f"{config['name']}：待登记")
    return lines[0] + "（" + "；".join(urls) + "）"


def render_outgoing_table(rows: list[tuple[LinkOccurrence, str]], platform_name: str) -> list[str]:
    lines = [
        f"| 行 | 链接文字 | 原目标（GitHub） | 替换为（{platform_name}） |",
        "| ---: | --- | --- | --- |",
    ]
    for link, replacement in rows:
        lines.append(
            f"| {link.line} | {code_cell(link.label)} | {code_cell(link.url)} | {target_cell(replacement)} |"
        )
    return lines


def render_incoming_table(rows: list[tuple[str, LinkOccurrence, str]], platform_name: str) -> list[str]:
    lines = [
        f"| 文章 | 行 | 链接文字 | 原目标（GitHub） | 替换为（{platform_name}） |",
        "| --- | ---: | --- | --- | --- |",
    ]
    for slug, link, replacement in rows:
        lines.append(
            f"| `{slug}` | {link.line} | {code_cell(link.label)} | {code_cell(link.url)} | {target_cell(replacement)} |"
        )
    return lines


def build_report(slug: str, selected: list[str], platforms: dict, posts: dict, slugs: list[str]) -> str:
    index = slugs.index(slug)
    previous = slugs[index - 1] if index > 0 else None
    following = slugs[index + 1] if index + 1 < len(slugs) else None
    text_by_slug = {
        name: (BLOG_DIR / f"{name}.md").read_text(encoding="utf-8") for name in slugs
    }
    links_by_slug = {name: find_internal_links(text) for name, text in text_by_slug.items()}

    lines = [
        f"# 平台内链替换表：{slug}",
        "",
        "由 `.agents/skills/publish-blog/scripts/publish_links.py` 根据 `blog/publications.toml` 生成。只替换指向本仓库 "
        "`blog/*.md` 的系列链接；仓库主页、代码、commit 等 GitHub 链接保持不动，也不要把"
        "平台专属 URL 写回 Markdown 源文件。",
        "",
        "## 相邻文章",
        "",
        f"- 本篇：`{slug}` — {post_title(BLOG_DIR / f'{slug}.md')}",
        f"- 上一篇：{neighbor_line(previous, slugs, posts, platforms)}",
        f"- 下一篇：{neighbor_line(following, slugs, posts, platforms)}",
        "",
    ]

    for key in selected:
        name = platforms[key]["name"]
        lines += [f"## {name}", ""]
        outgoing = [
            (link, publish_url(posts, link.target, key))
            for link in links_by_slug[slug]
            if link.target != slug
        ]
        lines += ["### 本文中的系列链接（发布前在草稿里替换）", ""]
        if outgoing:
            lines += render_outgoing_table(outgoing, name)
        else:
            lines.append("本文没有指向其他 `blog/*.md` 的 GitHub 系列链接。")

        mapped = sum(1 for _, replacement in outgoing if replacement)
        missing = len(outgoing) - mapped
        if missing:
            lines += ["", f"> {missing} 条目标尚未登记 {name} URL；对应文章发布并写入 `blog/publications.toml` 后重跑本脚本。"]

        lines += ["", "### 指向本文的引用（发布后回填旧文章）", ""]
        incoming: list[tuple[str, LinkOccurrence, str]] = []
        for other in slugs:
            if other == slug:
                continue
            replacement = publish_url(posts, slug, key)
            for link in links_by_slug[other]:
                if link.target == slug:
                    incoming.append((other, link, replacement))
        if incoming:
            lines += render_incoming_table(incoming, name)
        else:
            lines.append("没有其他源文章链接到本文。")

        unmapped_incoming = sum(1 for _, _, replacement in incoming if not replacement)
        if unmapped_incoming:
            lines += ["", f"> 本文在{name}尚未登记；发布并更新 `blog/publications.toml` 后重跑本脚本，才能给出替换 URL。"]

        lines.append("")

    lines += [
        "## 替换原则",
        "",
        "1. 只改 Markdown 链接括号里的 URL，保留链接文字和整句；不要改动代码仓库链接和图片地址。",
        "2. 先在**新文章草稿**里替换“本文中的系列链接”，发布后回填“指向本文的引用”，尤其是上一篇的“下一篇”。",
        "3. 两个平台各用各的 URL，不要跨平台混用。",
        "4. 下一篇尚未发布时保留普通文字，不写死链；发布并登记后重新运行本脚本。",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="生成 CSDN / 掘金的平台内链替换表")
    parser.add_argument("post", help="博客路径或 slug，例如 blog/06-gcounter.md 或 06-gcounter")
    parser.add_argument(
        "--platform",
        choices=("both", "juejin", "csdn"),
        default="both",
        help="只生成一个平台或两个平台（默认 both）",
    )
    parser.add_argument("--out", help="输出路径，默认 ~/Desktop/<slug>/links.md")
    args = parser.parse_args()

    slugs = [path.stem for path in post_paths()]
    slug = normalize_slug(args.post, slugs)
    platforms = load_toml(PLATFORMS_PATH)
    publications = load_toml(PUBLICATIONS_PATH)
    posts = publications.get("posts", {})
    selected = list(platforms) if args.platform == "both" else [args.platform]
    selected = [key for key in selected if key in platforms]

    report = build_report(slug, selected, platforms, posts, slugs)
    out = Path(args.out).expanduser().resolve() if args.out else Path.home() / "Desktop" / slug / "links.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report, encoding="utf-8")
    print(f"内链替换表：{out}")
    print(f"文章：{slug}；平台：{' / '.join(platforms[key]['name'] for key in selected)}")


if __name__ == "__main__":
    main()
