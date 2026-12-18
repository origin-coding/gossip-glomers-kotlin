---
name: publish-blog
description: "将本仓库的博客打包并发布到 CSDN 和掘金：生成 body.md、images/、meta.md、images.md，核对平台元信息，并在发布后按平台回填上一篇、下一篇等系列内链。用户说发布博客、生成发布包、准备上传 CSDN 或掘金，或给出已发布的 CSDN/掘金链接要求替换系列链接时使用。"
whenToUse: "用户要求发布本仓库的博客文章、生成 CSDN/掘金发布包、检查平台元信息，或提供已发布链接要求替换上一篇/下一篇时使用。"
---

# 发布博客到 CSDN 与掘金

本 Skill 串联项目已有的发布工具与人工发布步骤。正文源文件的唯一位置是 `blog/NN-slug.md`；**它是两个平台共享的母版，里面保留 GitHub 链接**。平台专属的正文、摘要调整和站内互链不写回母版。

默认由你准备文件、核对内容并给用户逐步指令，用户在已登录的浏览器里上传和点击发布。只有用户当次明确授权你代操作界面时才代操作；点击最终“发布/更新”前必须再次确认。不要索取密码、验证码、Cookie 或 Token，不要自行 `git commit`/`git push`。

## 进入哪条流程

- **准备发布新文章或重新打包**：读 [references/platforms.md](references/platforms.md)，执行“一、生成发布包”。
- **用户给了已发布文章链接**：先更新登记，再读 [references/post-publish.md](references/post-publish.md)，执行“三、发布后回填链接”。
- **发布中报错或渲染异常**：先查项目根目录的 `docs/publishing-errors.md`，按里面的处理步骤，不要把临时绕过写进源文。

## 事实源

- `blog/platforms.toml`：栏目名、两平台标签、标题和摘要上限的唯一配置源；本 Skill 里写的数字若与它冲突，以 TOML 为准。
- `blog/publications.toml`：已发布文章在两个平台的公开链接，以及两个账号主页；只记录公开 URL。
- `docs/publishing-errors.md`：项目实际踩过的坑与平台渲染差异。
- `~/Desktop/<slug>/`：发布工作目录。slug 形如 `06-gcounter`，即 `<序号>-<标题 slug>`；发布完成后可整个删除，不进入 Git。
- `scripts/publish_pack.py`、`scripts/publish_links.py`：本 Skill 自带的 Python 实现，路径相对本 Skill 目录。仓库 `scripts/publish-pack`、`scripts/publish-links` 只是兼容启动壳。

## 一、生成发布包

在项目根目录执行（在 Docker 容器内直接执行；在宿主机则给命令加 `docker compose exec dev` 前缀）：

```sh
python3 .agents/skills/publish-blog/scripts/publish_pack.py blog/<slug>.md
python3 .agents/skills/publish-blog/scripts/publish_links.py blog/<slug>.md
```

默认发布目录是 `~/Desktop/<slug>/`，例如 `~/Desktop/06-gcounter/`。Docker dev 容器把宿主桌面挂载到 `/home/ubuntu/Desktop`（compose 里的 `${DESKTOP_DIR:-~/Desktop}` 可覆盖）；在容器内执行时会直接写到你的桌面。需要改名时给两条命令都传同一个 `--out`，或用第二条命令单独覆盖 `links.md` 的路径。

第二条命令生成 `links.md`：按平台列出正文里“GitHub 博客链接 → 该平台文章链接”的替换表，也列出旧文章中指向本文的链接，供发布后回填。它只读文件，不联网、不改源文。只处理单个平台时加 `--platform juejin` 或 `--platform csdn`。

打开桌面上的 `~/Desktop/<slug>/` 并按顺序核对：

| 文件 | 要核对什么 |
| --- | --- |
| `body.md` | 无 H1；图片是 `__IMG_NN__`；无未处理的相对链接；代码围栏语言、表格分隔行正常 |
| `images/` | 图片来自原文章资源，文件名有顺序编号；内容完整 |
| `meta.md` | 标题和两平台摘要逐平台读一遍；摘要必须独立可读，不能以“上一篇……”开头，也不能被截断 |
| `images.md` | 上传顺序、占位符和图片文件名一一对应 |
| `README.md` | 脚本生成的检查单；发布时按它逐项勾完 |
| `links.md` | 哪些站内链接现在可以替换、哪些要等发布后回填 |

如果自动摘要或标题不合适，修改 `meta.md` 中对应平台的内容（必要时也修 `publish_pack.py` 的输入配置）；**不要为了修摘要重跑打包后丢掉手工改动**，重跑前先确认是否要重新应用。标题超限要给出缩短版本；两平台标题允许不同，但必须来自用户确认或清楚的平台常规用语，不能擅自改主题。

源文里若仍有未推送的仓库链接（文章、commit、代码永久链接），提醒用户先推送再发布；不要替用户推送。

## 二、指导用户上传与发布

先读 [references/platforms.md](references/platforms.md)。向用户给出**当下这一篇**的平台字段清单，不要只丢一个文档路径：

1. 确认打开的是用户自己的账号（参考 `references/platforms.md` 的账号锚点，或 `blog/publications.toml` 的 `[accounts]`）。
2. 标题用 `meta.md`；正文粘贴或导入 `body.md`（已去 H1）。优先用 Markdown 模式或 Markdown 导入，预览代码块、表格、公式和引用。
3. 按 `images.md` 逐个上传 `images/` 里的图片，并用该平台返回的图床地址替换 `__IMG_NN__`。每个平台的图床地址只用于该平台，绝不引用 GitHub Raw，也不要把一个平台的图床地址复制到另一个平台。
4. 逐平台填写摘要、标签、栏目：直接采用 `meta.md` / `blog/platforms.toml` 的当前值，检查标签数不超过配置，发布前在编辑器侧栏确认栏目已选中。
5. 把 `links.md` 里**本文中的系列链接**在草稿阶段替换好；目标文章尚未发布时保留普通文字或先不放链接，等它发布后再补。仓库和代码链接保持 GitHub 原样。
6. 在预览里检查标题只出现一次、图片无裂图、段落/表格/代码块正常、站内链接指向同平台文章。最后确认并发布。

用户发布完成后，请其发回每个平台的**最终文章 URL**。不要根据主页、文章编号或时间猜 URL。

## 三、收到链接后登记并回填

1. 校验链接的 host 与账号，并按 [references/post-publish.md](references/post-publish.md) 规范化。只接受标准文章页；短链或移动页先请用户打开桌面端最终页，或确认解析后的地址。掘金和 CSDN 的链接不能混填。
2. 编辑 `blog/publications.toml`，在 `[posts.<slug>]` 下写入对应平台的 URL；不要动其他平台、其他文章或账号条目。
3. 重新运行：

   ```sh
   python3 .agents/skills/publish-blog/scripts/publish_links.py blog/<slug>.md
   ```

   重新打开 `~/Desktop/<slug>/links.md`，它以更新后的登记表为准，给出精确的旧 URL → 新 URL。
4. 按 [references/post-publish.md](references/post-publish.md) 给用户**分平台的替换指令**：
   - 新文章正文里已登记的系列链接，换成本平台 URL；
   - 旧文章中指向新文章的链接，尤其上一篇的“下一篇”，换成新文章在本平台的 URL；
   - 没有写出来的上一篇/下一篇，按源文实际表述补成自然的一句；下一篇未发布就保留文字，不发死链；
   - 仓库、代码、commit 链接和图片地址不动，也不把平台链接写回 `blog/*.md`。
5. 指引用户在平台编辑器里修改并保存/更新，再重新打开文章点一遍链接。验证项：链接文字与文章标题匹配、目标属于同一平台、无 404。修改已发布文章通常不需要重新上传图片。

最后说明本轮改了哪些文件、哪些链接仍待用户发布/编辑；未经用户明确指令，不提交、不推送、不发布。
