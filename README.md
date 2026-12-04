# AI 行业全量情报雷达 Pro（无关键词盲区 · 两阶段 AI 语义归类）

## 核心升级点
1. **彻底取消关键词粗筛**：36kr、虎嗅、APPSO/爱范儿、量子位、机器之心、极客公园、TechCrunch AI、The Verge AI、VentureBeat AI、Wired AI、Ars Technica、MIT Tech Review 等媒体全量拉取，直接进入大模型语义筛选。即使新产品改名或使用新代号（如 Meta 的 Muse、xAI 的 SpaceXSI/Starmind），AI 也能准确识别归类。
2. **补齐一手源与媒体专题 Tag**：
   - 接入 TechCrunch 的 Meta / xAI / Grok / OpenAI / Anthropic / Google / DeepSeek 编辑人工专题 Tag RSS；
   - 接入 OpenAI / Google AI / DeepMind 官博 RSS；
   - 直连 **Hugging Face 官方 API**，实时抓取 11 家目标公司官方组织的最新开源模型上传（零媒体延迟）；
   - 接入 Hacker News 高赞 AI 讨论 + Google News 中英文宽召回（含知乎、新智元、智东西、虎嗅、36kr、APPSO）。
3. **两阶段 AI 语义漏斗（又全又省钱）**：
   - **Stage 1（语义初筛）**：每批 50 条仅传标题+来源给大模型做语义判断，踢掉无关杂音，单次跑完仅需几分钱。
   - **Stage 2（中文精编）**：仅对命中的高价值条目生成中文标题、75~135 字高密度摘要、13 家公司与 4 大维度标签。
4. **支持自定义回溯天数 + 页面自由选日期区间**：在 GitHub Actions 手动运行可填任意回溯天数（如 30 天），网页端支持自由选择起止日期。

## 3 步上线
1. 新建 Public GitHub 仓库，将解压后的**全部文件及 `.github` 文件夹**上传（Mac 用户按 `Command + Shift + .` 显示 `.github`）。
2. 进入仓库 `Settings` → `Secrets and variables` → `Actions`，新增 3 个 Secret：
   - `LLM_API_KEY`：你的 DeepSeek API Key（或任意 OpenAI 兼容接口 Key）
   - `LLM_BASE_URL`：`https://api.deepseek.com`
   - `LLM_MODEL`：`deepseek-chat`
3. 开启 `Settings` → `Pages`（选 `main` / `/ (root)` 保存），然后到顶部 `Actions` → `Update AI News (Semantic Pro)` → 点 `Run workflow`（首次可填 `30` 回溯近 30 天），约 2~3 分钟后刷新网页即可使用。
