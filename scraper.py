import hashlib
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import feedparser
import requests
from dateutil import parser as date_parser
from openai import OpenAI

# ==================== 全局配置 ====================
DATA_FILE = "data/news.json"
MAX_KEEP_DAYS = 90              # 网页历史库保留最近90天
STAGE1_BATCH_SIZE = 50          # 语义粗筛每批条数（只传标题+来源，极省Token）
STAGE2_BATCH_SIZE = 10          # 深度中文编译与摘要每批条数
MAX_STAGE1_CANDIDATES = 900     # 单次运行最多送入Stage1语义筛选的新增条目数
MAX_STAGE2_ITEMS = 160          # 单次运行最多送入Stage2深度编译的条目数
HTTP_TIMEOUT = 15

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
}

COMPANIES = [
    "谷歌", "OpenAI", "Meta", "Grok", "Anthropic",
    "字节", "阿里", "腾讯", "DeepSeek", "小米",
    "MiniMax", "月之暗面", "阶跃星辰"
]

CATEGORIES = ["模型变更", "产品动态", "公司组织变动", "商业新闻"]

# ==================== 1. 全量直采信源（不设关键词过滤，直接进AI语义漏斗） ====================
# 国内高密度科技媒体 + 海外顶级AI媒体全量频道 + 媒体公司专题Tag + 官方博客
FULL_RSS_FEEDS = [
    # 国内核心洞察媒体（全量拉取，不靠关键词筛）
    {"name": "36kr", "url": "https://36kr.com/feed", "source": "36kr", "is_insight": True},
    {"name": "虎嗅", "url": "https://www.huxiu.com/rss/0.xml", "source": "虎嗅", "is_insight": True},
    {"name": "APPSO/爱范儿", "url": "https://www.ifanr.com/feed", "source": "APPSO", "is_insight": True},
    {"name": "量子位", "url": "https://www.qbitai.com/feed", "source": "量子位", "is_insight": True},
    {"name": "机器之心", "url": "https://www.jiqizhixin.com/rss", "source": "机器之心", "is_insight": True},
    {"name": "极客公园", "url": "https://www.geekpark.net/rss", "source": "极客公园", "is_insight": True},

    # 海外顶级科技与AI频道（全量拉取，不靠关键词筛）
    {"name": "TechCrunch AI", "url": "https://techcrunch.com/category/artificial-intelligence/feed/", "source": "海外信源", "is_insight": False},
    {"name": "The Verge AI", "url": "https://www.theverge.com/rss/ai-artificial-intelligence/index.xml", "source": "海外信源", "is_insight": False},
    {"name": "VentureBeat AI", "url": "https://venturebeat.com/category/ai/feed/", "source": "海外信源", "is_insight": False},
    {"name": "Wired AI", "url": "https://www.wired.com/feed/tag/ai/latest/rss", "source": "海外信源", "is_insight": False},
    {"name": "Ars Technica AI", "url": "https://feeds.arstechnica.com/arstechnica/technology-lab", "source": "海外信源", "is_insight": False},
    {"name": "MIT Tech Review", "url": "https://www.technologyreview.com/feed/", "source": "海外信源", "is_insight": False},

    # 媒体「公司专题 Tag」直连 RSS（编辑人工打标，专门补强 Meta/Grok/Anthropic/OpenAI/Google）
    {"name": "TechCrunch · Meta专题", "url": "https://techcrunch.com/tag/meta/feed/", "source": "海外信源", "hint_company": "Meta"},
    {"name": "TechCrunch · xAI专题", "url": "https://techcrunch.com/tag/xai/feed/", "source": "海外信源", "hint_company": "Grok"},
    {"name": "TechCrunch · Grok专题", "url": "https://techcrunch.com/tag/grok/feed/", "source": "海外信源", "hint_company": "Grok"},
    {"name": "TechCrunch · OpenAI专题", "url": "https://techcrunch.com/tag/openai/feed/", "source": "海外信源", "hint_company": "OpenAI"},
    {"name": "TechCrunch · Anthropic专题", "url": "https://techcrunch.com/tag/anthropic/feed/", "source": "海外信源", "hint_company": "Anthropic"},
    {"name": "TechCrunch · Google专题", "url": "https://techcrunch.com/tag/google/feed/", "source": "海外信源", "hint_company": "谷歌"},
    {"name": "TechCrunch · DeepSeek专题", "url": "https://techcrunch.com/tag/deepseek/feed/", "source": "海外信源", "hint_company": "DeepSeek"},

    # 官方一手博客 RSS
    {"name": "OpenAI 官博", "url": "https://openai.com/news/rss.xml", "source": "海外信源", "hint_company": "OpenAI", "bypass_stage1": True},
    {"name": "Google AI 官博", "url": "https://blog.google/technology/ai/rss/", "source": "海外信源", "hint_company": "谷歌", "bypass_stage1": True},
    {"name": "DeepMind 官博", "url": "https://deepmind.google/blog/rss.xml", "source": "海外信源", "hint_company": "谷歌", "bypass_stage1": True},
]

# ==================== 2. Hugging Face 官方组织模型直采（一手开源动态，零媒体延迟） ====================
HF_ORGS = [
    {"org": "meta-llama", "company": "Meta"},
    {"org": "xai-org", "company": "Grok"},
    {"org": "google", "company": "谷歌"},
    {"org": "deepseek-ai", "company": "DeepSeek"},
    {"org": "Qwen", "company": "阿里"},
    {"org": "ByteDance-Seed", "company": "字节"},
    {"org": "tencent", "company": "腾讯"},
    {"org": "XiaomiMiMo", "company": "小米"},
    {"org": "MiniMaxAI", "company": "MiniMax"},
    {"org": "moonshotai", "company": "月之暗面"},
    {"org": "stepfun-ai", "company": "阶跃星辰"},
]


# ==================== 3. 宽召回 Google News 通道（覆盖公众号洞察 + 各公司中英文宽检索） ====================
def build_google_news_feeds(days: int) -> list:
    w = f"when:{days}d"
    queries = [
        # 6大目标洞察媒体宽召回（只限定AI/大模型大领域，不卡具体产品代号）
        (f'("新智元" OR "智东西") (AI OR 大模型 OR 模型 OR 智能体 OR Agent) {w}', "zh-CN", "CN", "洞察媒体", True, ""),
        (f'("虎嗅" OR "36氪" OR "36kr" OR "APPSO") (AI OR 大模型 OR 智能体 OR 端侧) {w}', "zh-CN", "CN", "洞察媒体", True, ""),
        (f'(site:zhihu.com OR "知乎") (大模型 OR DeepSeek OR OpenAI OR Claude OR Gemini OR 豆包 OR 通义千问 OR Kimi OR MiniMax OR 小米AI OR Meta OR Grok) {w}', "zh-CN", "CN", "知乎", True, ""),

        # 13家公司中文宽召回（尽量只用主品牌名，不加苛刻二级限定，交给AI语义过滤）
        (f'(谷歌 AI OR Gemini OR DeepMind) {w}', "zh-CN", "CN", "", False, "谷歌"),
        (f'(OpenAI OR ChatGPT OR Sora) {w}', "zh-CN", "CN", "", False, "OpenAI"),
        (f'(Meta AI OR Meta 大模型 OR 扎克伯格 AI OR Meta 眼镜 OR Llama) {w}', "zh-CN", "CN", "", False, "Meta"),
        (f'(xAI OR Grok OR SpaceXSI OR 马斯克 AI) {w}', "zh-CN", "CN", "", False, "Grok"),
        (f'(Anthropic OR Claude) {w}', "zh-CN", "CN", "", False, "Anthropic"),
        (f'(字节跳动 AI OR 豆包 OR 即梦 OR 扣子 OR 火山引擎 大模型) {w}', "zh-CN", "CN", "", False, "字节"),
        (f'(阿里 AI OR 通义千问 OR Qwen OR 夸克 AI) {w}', "zh-CN", "CN", "", False, "阿里"),
        (f'(腾讯 AI OR 混元大模型 OR 腾讯元宝 OR ima) {w}', "zh-CN", "CN", "", False, "腾讯"),
        (f'(DeepSeek OR 深度求索) {w}', "zh-CN", "CN", "", False, "DeepSeek"),
        (f'(小米 AI OR 小米大模型 OR 澎湃OS AI OR 超级小爱 OR MiMo) {w}', "zh-CN", "CN", "", False, "小米"),
        (f'(MiniMax OR 海螺AI OR 稀宇科技 OR 星野) {w}', "zh-CN", "CN", "", False, "MiniMax"),
        (f'(月之暗面 OR Kimi OR Moonshot) {w}', "zh-CN", "CN", "", False, "月之暗面"),
        (f'(阶跃星辰 OR 跃问 OR StepFun) {w}', "zh-CN", "CN", "", False, "阶跃星辰"),

        # 海外5巨头独立英文宽召回（避免互相挤配额 + 捕捉全新代号）
        (f'(Google AI OR Gemini OR DeepMind) {w}', "en-US", "US", "海外信源", False, "谷歌"),
        (f'(OpenAI OR ChatGPT) {w}', "en-US", "US", "海外信源", False, "OpenAI"),
        (f'(Meta AI OR "Meta" artificial intelligence OR Llama OR "Meta" smart glasses OR Zuckerberg AI) {w}', "en-US", "US", "海外信源", False, "Meta"),
        (f'(xAI OR Grok OR SpaceXSI OR "Elon Musk" AI) {w}', "en-US", "US", "海外信源", False, "Grok"),
        (f'(Anthropic OR "Claude" AI) {w}', "en-US", "US", "海外信源", False, "Anthropic"),
        (f'(site:ai.meta.com OR site:anthropic.com/news OR site:x.ai/news OR site:x.ai/blog) {w}', "en-US", "US", "海外信源", False, ""),
    ]

    feeds = []
    for q, hl, gl, source, is_insight, hint_comp in queries:
        ceid = f"{gl}:{hl.split('-')[0]}"
        url = f"https://news.google.com/rss/search?q={quote(q)}&hl={hl}&gl={gl}&ceid={ceid}"
        feeds.append({
            "name": f"GN:{hint_comp or source}",
            "url": url,
            "source": source,
            "is_insight": is_insight,
            "hint_company": hint_comp,
            "bypass_stage1": False
        })
    return feeds


# ==================== 工具函数 ====================
def make_id(url: str, title: str) -> str:
    key = (url.strip() or title.strip()).encode("utf-8")
    return hashlib.md5(key).hexdigest()[:16]


def norm_title(title: str) -> str:
    return re.sub(r"[\W_]+", "", (title or "").lower())[:24]


def clean_html(text: str) -> str:
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:800]


def parse_date(entry) -> datetime:
    for attr in ("published", "updated", "created"):
        val = entry.get(attr)
        if val:
            try:
                dt = date_parser.parse(val)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.astimezone(timezone.utc)
            except Exception:
                pass
    return datetime.now(timezone.utc)


def load_existing() -> list:
    if not os.path.exists(DATA_FILE):
        return []
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            return json.load(f).get("items", [])
    except Exception:
        return []


# ==================== 数据采集器 ====================
def fetch_single_rss(feed_cfg: dict, cutoff_dt: datetime) -> list:
    items = []
    url = feed_cfg["url"]
    try:
        resp = requests.get(url, timeout=HTTP_TIMEOUT, headers=HEADERS)
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
        for entry in parsed.entries[:40]:
            pub_dt = parse_date(entry)
            if pub_dt < cutoff_dt:
                continue

            title = (entry.get("title") or "").strip()
            link = (entry.get("link") or "").strip()
            if not title or not link:
                continue

            # 提取正文/摘要
            raw_desc = entry.get("summary") or entry.get("description") or ""
            if not raw_desc and entry.get("content"):
                raw_desc = entry["content"][0].get("value", "")
            summary = clean_html(raw_desc)

            publisher = feed_cfg.get("source") or ""
            if hasattr(entry, "source") and entry.source.get("title"):
                gn_pub = entry.source.get("title").strip()
                if not publisher or publisher == "洞察媒体":
                    publisher = gn_pub
            if " - " in title and len(title.rsplit(" - ", 1)[1]) <= 22:
                parts = title.rsplit(" - ", 1)
                title = parts[0].strip()
                if not publisher or publisher == "洞察媒体":
                    publisher = parts[1].strip()

            items.append({
                "id": make_id(link, title),
                "raw_title": title,
                "raw_summary": summary,
                "url": link,
                "publisher": publisher or "科技媒体",
                "published_at": pub_dt.isoformat(),
                "hint_company": feed_cfg.get("hint_company", ""),
                "is_insight": feed_cfg.get("is_insight", False),
                "bypass_stage1": feed_cfg.get("bypass_stage1", False)
            })
    except Exception as e:
        print(f"[WARN] RSS failed ({feed_cfg['name']}): {e}")
    return items


def fetch_huggingface_releases(cutoff_dt: datetime) -> list:
    """直连 Hugging Face API，第一时间捕捉各家官方最新上传/更新的开源模型（不依赖媒体报道）"""
    items = []
    for cfg in HF_ORGS:
        org = cfg["org"]
        comp = cfg["company"]
        api_url = f"https://huggingface.co/api/models?author={org}&sort=lastModified&direction=-1&limit=6"
        try:
            resp = requests.get(api_url, timeout=12, headers=HEADERS)
            if resp.status_code != 200:
                continue
            models = resp.json()
            for m in models:
                mod_time_str = m.get("lastModified") or m.get("createdAt")
                if not mod_time_str:
                    continue
                try:
                    dt = date_parser.parse(mod_time_str)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    dt = dt.astimezone(timezone.utc)
                except Exception:
                    continue
                if dt < cutoff_dt:
                    continue

                # 过滤极低热度的内部测试仓库，保留有实质关注的模型
                downloads = m.get("downloads", 0) or 0
                likes = m.get("likes", 0) or 0
                if downloads < 50 and likes < 3:
                    continue

                model_id = m.get("id") or m.get("modelId") or ""
                if not model_id:
                    continue
                tags = ", ".join((m.get("tags") or [])[:8])
                pipeline = m.get("pipeline_tag") or "foundation-model"
                link = f"https://huggingface.co/{model_id}"
                raw_title = f"[{comp} 开源模型动态] Hugging Face 发布/更新模型：{model_id}"
                raw_summary = (
                    f"{comp} 官方组织 ({org}) 在 Hugging Face 发布或更新开源模型 {model_id}。"
                    f"任务类型：{pipeline}；近期下载量：{downloads}，点赞数：{likes}；标签：{tags}。"
                )
                items.append({
                    "id": make_id(link, model_id + mod_time_str[:10]),
                    "raw_title": raw_title,
                    "raw_summary": raw_summary,
                    "url": link,
                    "publisher": "开源一手",
                    "published_at": dt.isoformat(),
                    "hint_company": comp,
                    "is_insight": False,
                    "bypass_stage1": True
                })
        except Exception as e:
            print(f"[WARN] HF fetch failed ({org}): {e}")
    return items


def fetch_hackernews_ai(cutoff_dt: datetime) -> list:
    """抓取 Hacker News 近期高赞 AI 讨论（常比科技媒体早半天爆出新代号/新论文/组织变动）"""
    items = []
    ts_cutoff = int(cutoff_dt.timestamp())
    queries = [
        "OpenAI OR Anthropic OR DeepMind OR Gemini",
        "Meta Llama OR Meta AI OR xAI OR Grok",
        "DeepSeek OR Qwen OR Kimi OR MiniMax OR ByteDance AI"
    ]
    for q in queries:
        url = (
            f"https://hn.algolia.com/api/v1/search_by_date?"
            f"query={quote(q)}&tags=story&numericFilters=created_at_i>{ts_cutoff},points>40&hitsPerPage=25"
        )
        try:
            resp = requests.get(url, timeout=12, headers=HEADERS)
            if resp.status_code != 200:
                continue
            for hit in resp.json().get("hits", []):
                title = (hit.get("title") or "").strip()
                link = (hit.get("url") or f"https://news.ycombinator.com/item?id={hit.get('objectID')}").strip()
                created = hit.get("created_at")
                if not title or not created:
                    continue
                dt = date_parser.parse(created).astimezone(timezone.utc)
                points = hit.get("points", 0)
                comments = hit.get("num_comments", 0)
                items.append({
                    "id": make_id(link, title),
                    "raw_title": title,
                    "raw_summary": f"Hacker News 热门讨论（{points} 赞 / {comments} 条评论）：{title}",
                    "url": link,
                    "publisher": "海外信源",
                    "published_at": dt.isoformat(),
                    "hint_company": "",
                    "is_insight": False,
                    "bypass_stage1": False
                })
        except Exception as e:
            print(f"[WARN] HN fetch failed: {e}")
    return items


# ==================== 两阶段 AI 语义漏斗（彻底摆脱关键词限制） ====================
def strip_code_fence(text: str) -> str:
    text = (text or "").strip()
    text = re.sub(r"^```json\s*|\s*```$", "", text, flags=re.MULTILINE)
    return text.strip()


def stage1_semantic_filter(client: OpenAI, model: str, candidates: list) -> list:
    """
    阶段一：纯语义粗筛（每批50条仅传标题+来源，极低成本）。
    不依赖字面关键词！大模型凭行业知识识别出涉及13家公司的新产品代号、关联收购、核心人物或深度洞察。
    """
    kept = []
    system_prompt = f"""你是 AI 行业情报初筛官。请从输入的新闻标题列表中，仅靠【语义理解】挑出与以下 13 家核心公司的 AI 业务、模型、产品、硬件、组织人事、投资并购或商业动态直接相关的条目：
目标13家公司：{COMPANIES}

关键语义识别要求（不要机械匹配字面）：
- 识别各家旗下新旧产品线、子公司、合并实体、代号、核心高管与科学家（例如：Google/DeepMind/Gemini/Veo/Android XR；OpenAI/ChatGPT/Sora/Codex/Altman；Meta/Llama/FAIR/Ray-Ban智能眼镜/Superintelligence/Muse/扎克伯格；xAI/Grok/SpaceXSI/Colossus/Starmind/马斯克AI；Anthropic/Claude/MCP；字节/豆包/即梦/扣子/Seed/火山引擎AI；阿里/通义/千问/Qwen/夸克AI；腾讯/混元/元宝/ima；DeepSeek/梁文锋；小米AI/澎湃OS AI/超级小爱/MiMo；MiniMax/海螺AI/星野/Talkie；月之暗面/Kimi/Moonshot；阶跃星辰/跃问/StepFun）。
- 只要实质涉及以上 13 家公司的 AI 动态或深度分析，即使标题没直接写公司全名，也必须保留！
- 坚决剔除：与这 13 家无关的公司新闻、纯汽车/电商/游戏/外卖/房地产动态、大盘水文、普通AI工具软广、纯科普教程。

严格返回 JSON 对象：{{"keep_indices": [0, 3, 7, ...]}}"""

    for i in range(0, len(candidates), STAGE1_BATCH_SIZE):
        batch = candidates[i:i + STAGE1_BATCH_SIZE]
        payload = [
            {"idx": idx, "t": it["raw_title"], "src": it["publisher"]}
            for idx, it in enumerate(batch)
        ]
        try:
            resp = client.chat.completions.create(
                model=model,
                temperature=0.1,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": json.dumps(payload, ensure_ascii=False)}
                ]
            )
            parsed = json.loads(strip_code_fence(resp.choices[0].message.content))
            indices = parsed.get("keep_indices", [])
            for idx in indices:
                if isinstance(idx, int) and 0 <= idx < len(batch):
                    kept.append(batch[idx])
            print(f"[STAGE 1] Batch {i // STAGE1_BATCH_SIZE + 1}: {len(batch)} -> kept {len(indices)}")
        except Exception as e:
            print(f"[WARN] Stage 1 batch failed: {e}")
        time.sleep(0.3)
    return kept


def stage2_enrich_batch(client: OpenAI, model: str, batch: list) -> list:
    """
    阶段二：全中文编译 + 高密度摘要 + 精确归类到 13 家公司 & 4 大维度 & 新闻/洞察类型。
    """
    payload = [
        {
            "idx": i,
            "title": item["raw_title"],
            "snippet": item["raw_summary"][:450],
            "publisher": item["publisher"],
            "hint_company": item.get("hint_company", "")
        }
        for i, item in enumerate(batch)
    ]

    system_prompt = f"""你是服务于手机行业 GTM 团队的资深 AI 行业情报分析师。
请对输入的候选情报进行最终核验、全中文编译、摘要提炼和多维归类，严格返回 JSON：{{"results": [...]}}。

要求：
1. relevant（布尔值）：再次确认是否与这 13 家公司的 AI 动态实质相关：{COMPANIES}。无关水文/软广设为 false。
2. title_zh：无论原文什么语言，必须输出精炼、高信息密度的简体中文标题（去掉末尾媒体名）。
3. summary_zh：用 75~135 字简体中文写出核心摘要。必须提炼具体事实（模型名、参数/评测表现、具体产品功能、端侧/手机影响、高管姓名、融资金额或媒体的核心洞察结论），严禁空话套话和复读标题。
4. companies：数组，严格从 {COMPANIES} 中选取（可多选，至少1个）。
5. categories：数组，严格从 {CATEGORIES} 中选取（可多选，1~2个）：
   - 模型变更：新模型发布、升级、开源权重、API定价/限流、基准评测对比
   - 产品动态：App/手机OS/硬件/智能眼镜集成AI、Agent、多模态玩法、用户体验实测
   - 公司组织变动：高管/核心研究员离职加盟、架构重组、团队合并、战略转向
   - 商业新闻：融资估值、收购并购、营收商业化、版权协议/诉讼、算力基建合作、监管政策
6. content_type：二选一："深度洞察" 或 "重要新闻"。
   - 来自知乎、虎嗅、36kr、智东西、APPSO、新智元、量子位、机器之心、极客公园等媒体的深度拆解、评测复盘、商业分析、行业观察归为 "深度洞察"；
   - 官方发布、开源权重更新、产品上线快讯、融资并购、人事变动报道归为 "重要新闻"。
7. source_tag：优先标准化为 ["知乎", "虎嗅", "36kr", "智东西", "APPSO", "新智元", "开源一手", "海外信源"] 之一；若属于国内其他知名科技媒体（如 "量子位"、"机器之心"、"晚点LatePost"、"极客公园"），保留简短中文媒体名。

输出示例：
{{
  "results": [
    {{
      "idx": 0,
      "relevant": true,
      "title_zh": "...",
      "summary_zh": "...",
      "companies": ["Meta"],
      "categories": ["产品动态", "商业新闻"],
      "content_type": "重要新闻",
      "source_tag": "海外信源"
    }}
  ]
}}"""

    try:
        resp = client.chat.completions.create(
            model=model,
            temperature=0.2,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": json.dumps(payload, ensure_ascii=False)}
            ]
        )
        parsed = json.loads(strip_code_fence(resp.choices[0].message.content))
        results = parsed.get("results", [])

        enriched = []
        for r in results:
            if not r.get("relevant"):
                continue
            idx = r.get("idx")
            if not isinstance(idx, int) or idx < 0 or idx >= len(batch):
                continue
            valid_companies = [c for c in r.get("companies", []) if c in COMPANIES]
            valid_cats = [c for c in r.get("categories", []) if c in CATEGORIES]
            if not valid_companies or not valid_cats:
                continue

            orig = batch[idx]
            enriched.append({
                "id": orig["id"],
                "title": r.get("title_zh") or orig["raw_title"],
                "summary": r.get("summary_zh") or orig["raw_summary"],
                "url": orig["url"],
                "companies": valid_companies,
                "categories": valid_cats,
                "content_type": "深度洞察" if r.get("content_type") == "深度洞察" else "重要新闻",
                "source": r.get("source_tag") or orig["publisher"],
                "published_at": orig["published_at"]
            })
        return enriched
    except Exception as e:
        print(f"[ERROR] Stage 2 batch failed: {e}")
        return []


# ==================== 主流程 ====================
def main():
    existing_items = load_existing()
    existing_ids = {item["id"] for item in existing_items}
    existing_norm_titles = {norm_title(item["title"]) for item in existing_items}

    # 支持通过 GitHub Actions 手动输入回溯天数（LOOKBACK_DAYS）
    env_days = os.environ.get("LOOKBACK_DAYS", "").strip()
    if env_days.isdigit() and int(env_days) > 0:
        lookback_days = min(int(env_days), MAX_KEEP_DAYS)
    else:
        lookback_days = 30 if len(existing_items) < 40 else 7

    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=lookback_days)
    print(f"[INFO] Existing: {len(existing_items)} | Lookback: {lookback_days} days (since {cutoff_dt.date()})")

    # 1. 并行全量拉取所有信源（直连RSS + 专题Tag + 官博 + Google News宽召回 + HuggingFace + HN）
    all_rss_feeds = FULL_RSS_FEEDS + build_google_news_feeds(lookback_days)
    raw_pool = []

    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = [pool.submit(fetch_single_rss, cfg, cutoff_dt) for cfg in all_rss_feeds]
        futures.append(pool.submit(fetch_huggingface_releases, cutoff_dt))
        futures.append(pool.submit(fetch_hackernews_ai, cutoff_dt))
        for fut in as_completed(futures):
            try:
                raw_pool.extend(fut.result())
            except Exception as e:
                print(f"[WARN] Worker error: {e}")

    print(f"[INFO] Raw items fetched across all channels: {len(raw_pool)}")

    # 2. 按 URL/ID 和原始标题做基础去重（完全不按关键词过滤！）
    seen_ids = set(existing_ids)
    seen_raw_titles = set(existing_norm_titles)
    direct_to_stage2 = []
    need_stage1 = []

    raw_pool.sort(key=lambda x: x["published_at"], reverse=True)
    for item in raw_pool:
        nt = norm_title(item["raw_title"])
        if item["id"] in seen_ids or (nt and nt in seen_raw_titles):
            continue
        seen_ids.add(item["id"])
        if nt:
            seen_raw_titles.add(nt)

        if item.get("bypass_stage1"):
            direct_to_stage2.append(item)
        else:
            need_stage1.append(item)

    need_stage1 = need_stage1[:MAX_STAGE1_CANDIDATES]
    print(f"[INFO] Deduplicated new items -> bypass Stage1: {len(direct_to_stage2)}, enter Stage1 semantic filter: {len(need_stage1)}")

    # 3. 连接大模型执行两阶段语义漏斗
    api_key = os.environ.get("LLM_API_KEY", "").strip()
    base_url = os.environ.get("LLM_BASE_URL", "https://api.deepseek.com").strip()
    model = os.environ.get("LLM_MODEL", "deepseek-chat").strip()
    if not api_key:
        raise RuntimeError("Missing LLM_API_KEY! Please configure LLM_API_KEY in GitHub Secrets.")

    client = OpenAI(api_key=api_key, base_url=base_url)

    stage1_passed = stage1_semantic_filter(client, model, need_stage1) if need_stage1 else []
    stage2_queue = direct_to_stage2 + stage1_passed
    stage2_queue.sort(key=lambda x: x["published_at"], reverse=True)
    stage2_queue = stage2_queue[:MAX_STAGE2_ITEMS]
    print(f"[INFO] Entering Stage 2 deep Chinese summarization: {len(stage2_queue)} items")

    new_enriched = []
    for i in range(0, len(stage2_queue), STAGE2_BATCH_SIZE):
        batch = stage2_queue[i:i + STAGE2_BATCH_SIZE]
        print(f"[STAGE 2] Processing batch {i // STAGE2_BATCH_SIZE + 1}/{(len(stage2_queue) - 1) // STAGE2_BATCH_SIZE + 1}...")
        new_enriched.extend(stage2_enrich_batch(client, model, batch))
        time.sleep(0.4)

    # 4. 合并历史数据、按中文标题二次语义去重、保留90天
    keep_cutoff = datetime.now(timezone.utc) - timedelta(days=MAX_KEEP_DAYS)
    merged = new_enriched + existing_items
    merged.sort(key=lambda x: x["published_at"], reverse=True)

    final_items = []
    final_titles = set()
    for item in merged:
        try:
            dt = date_parser.parse(item["published_at"])
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            if dt < keep_cutoff:
                continue
        except Exception:
            continue

        nt = norm_title(item["title"])
        if nt in final_titles:
            continue
        final_titles.add(nt)
        final_items.append(item)

    os.makedirs(os.path.dirname(DATA_FILE), exist_ok=True)
    output = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "total": len(final_items),
        "channels_count": len(all_rss_feeds) + len(HF_ORGS) + 3,
        "items": final_items
    }
    with open(DATA_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print(f"[DONE] Added {len(new_enriched)} new items. Total saved in {DATA_FILE}: {len(final_items)}")


if __name__ == "__main__":
    main()
