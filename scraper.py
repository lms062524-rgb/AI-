import hashlib
import json
import os
import re
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import feedparser
import requests
from dateutil import parser as date_parser
from openai import OpenAI

# ==================== 全局配置（高密度扩容版） ====================
DATA_FILE = "data/news.json"
MAX_KEEP_DAYS = 90              # 历史库保留90天
STAGE1_BATCH_SIZE = 50          # 语义初筛每批条数
STAGE2_BATCH_SIZE = 12          # 深度编译每批条数
MAX_STAGE1_CANDIDATES = 1800    # 单次最多进入Stage1的新增候选数（按信源轮询均衡抽取）
MAX_STAGE2_ITEMS = 420          # 单次最多生成中文深度摘要的条目数（按公司保底配额）
MAX_ENTRIES_PER_FEED = 100      # 单条RSS最多读取条目数（旧版仅40）
LLM_WORKERS = 4                 # 并发调用大模型线程数（提速4倍，防止Actions超时）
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

# ==================== 1. 全量直连 RSS（海外高密度AI媒体 + 公司专题Tag + 官博） ====================
FULL_RSS_FEEDS = [
    # 海外超高密度 AI 垂直媒体（全量拉取，不靠关键词）
    {"name": "The Decoder", "url": "https://the-decoder.com/feed/", "source": "海外信源", "is_insight": False},
    {"name": "TechCrunch AI", "url": "https://techcrunch.com/category/artificial-intelligence/feed/", "source": "海外信源", "is_insight": False},
    {"name": "The Verge AI", "url": "https://www.theverge.com/rss/ai-artificial-intelligence/index.xml", "source": "海外信源", "is_insight": False},
    {"name": "VentureBeat AI", "url": "https://venturebeat.com/category/ai/feed/", "source": "海外信源", "is_insight": False},
    {"name": "Ars Technica", "url": "https://feeds.arstechnica.com/arstechnica/technology-lab", "source": "海外信源", "is_insight": False},
    {"name": "Wired AI", "url": "https://www.wired.com/feed/tag/ai/latest/rss", "source": "海外信源", "is_insight": False},
    {"name": "9to5Google", "url": "https://9to5google.com/feed/", "source": "海外信源", "hint_company": "谷歌"},

    # 媒体「公司专题 Tag」直连（编辑人工打标，大幅补强 Meta / Grok / Anthropic / OpenAI / Google）
    {"name": "TC · Meta专题", "url": "https://techcrunch.com/tag/meta/feed/", "source": "海外信源", "hint_company": "Meta"},
    {"name": "TC · xAI专题", "url": "https://techcrunch.com/tag/xai/feed/", "source": "海外信源", "hint_company": "Grok"},
    {"name": "TC · Grok专题", "url": "https://techcrunch.com/tag/grok/feed/", "source": "海外信源", "hint_company": "Grok"},
    {"name": "TC · OpenAI专题", "url": "https://techcrunch.com/tag/openai/feed/", "source": "海外信源", "hint_company": "OpenAI"},
    {"name": "TC · Anthropic专题", "url": "https://techcrunch.com/tag/anthropic/feed/", "source": "海外信源", "hint_company": "Anthropic"},
    {"name": "TC · Google专题", "url": "https://techcrunch.com/tag/google/feed/", "source": "海外信源", "hint_company": "谷歌"},
    {"name": "TC · DeepSeek专题", "url": "https://techcrunch.com/tag/deepseek/feed/", "source": "海外信源", "hint_company": "DeepSeek"},
    {"name": "Verge · Meta专题", "url": "https://www.theverge.com/rss/meta/index.xml", "source": "海外信源", "hint_company": "Meta"},

    # 国内直连 RSS（能通则全量拉取，被海外IP拦截时由下方 Google News site: 通道无缝兜底）
    {"name": "36kr直连", "url": "https://36kr.com/feed", "source": "36kr", "is_insight": True},
    {"name": "虎嗅直连", "url": "https://www.huxiu.com/rss/0.xml", "source": "虎嗅", "is_insight": True},
    {"name": "APPSO直连", "url": "https://www.ifanr.com/feed", "source": "APPSO", "is_insight": True},
    {"name": "量子位直连", "url": "https://www.qbitai.com/feed", "source": "量子位", "is_insight": True},
    {"name": "机器之心直连", "url": "https://www.jiqizhixin.com/rss", "source": "机器之心", "is_insight": True},

    # 官方一手博客
    {"name": "OpenAI 官博", "url": "https://openai.com/news/rss.xml", "source": "海外信源", "hint_company": "OpenAI", "bypass_stage1": True},
    {"name": "Google AI 官博", "url": "https://blog.google/technology/ai/rss/", "source": "海外信源", "hint_company": "谷歌", "bypass_stage1": True},
    {"name": "DeepMind 官博", "url": "https://deepmind.google/blog/rss.xml", "source": "海外信源", "hint_company": "谷歌", "bypass_stage1": True},
]

# ==================== 2. Hugging Face 官方组织开源直采 ====================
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


# ==================== 3. Google News 宽召回 + 顶级外媒/国内媒体 site: 通道 ====================
def build_google_news_feeds(days: int) -> list:
    w = f"when:{days}d"
    queries = [
        # --- A. 顶级外媒独家爆料通道（专门解决 Bloomberg/The Information/Reuters 独家如 Meta Muse 漏抓） ---
        (f'site:bloomberg.com (Meta OR OpenAI OR Anthropic OR Google OR xAI OR Grok OR DeepSeek OR ByteDance OR Alibaba OR Xiaomi) (AI OR agent OR hardware OR model OR chip) {w}', "en-US", "US", "海外信源", False, ""),
        (f'(site:theinformation.com OR site:reuters.com OR site:ft.com) (Meta OR OpenAI OR Anthropic OR Google OR xAI OR Grok OR DeepSeek OR ByteDance OR Alibaba) AI {w}', "en-US", "US", "海外信源", False, ""),
        (f'(site:ai.meta.com OR site:anthropic.com/news OR site:x.ai/news OR site:x.ai/blog) {w}', "en-US", "US", "海外信源", False, ""),

        # --- B. 国内 6 大目标洞察媒体 + 顶级AI媒体（通过 Google News 抓取，彻底绕开海外IP 403拦截） ---
        (f'("新智元" OR "智东西") (AI OR 大模型 OR 智能体 OR 手机 OR 眼镜 OR 模型 OR 开源) {w}', "zh-CN", "CN", "洞察媒体", True, ""),
        (f'(site:36kr.com OR "36氪") (AI OR 大模型 OR OpenAI OR Meta OR Grok OR DeepSeek OR 豆包 OR 通义 OR 混元 OR 小米 OR MiniMax OR Kimi OR 阶跃星辰) {w}', "zh-CN", "CN", "36kr", True, ""),
        (f'(site:huxiu.com OR "虎嗅") (AI OR 大模型 OR OpenAI OR Meta OR Grok OR DeepSeek OR 字节 OR 阿里 OR 腾讯 OR 小米 OR Kimi) {w}', "zh-CN", "CN", "虎嗅", True, ""),
        (f'(site:ifanr.com OR "APPSO") (AI OR 大模型 OR 智能体 OR OpenAI OR Meta OR Grok OR Gemini OR Claude OR DeepSeek OR 小米) {w}', "zh-CN", "CN", "APPSO", True, ""),
        (f'(site:zhihu.com OR "知乎") (DeepSeek OR OpenAI OR Claude OR Gemini OR Meta OR Grok OR 豆包 OR 通义千问 OR Kimi OR MiniMax OR 阶跃星辰 OR 小米大模型) {w}', "zh-CN", "CN", "知乎", True, ""),
        (f'(site:jiqizhixin.com OR site:qbitai.com OR "晚点LatePost") (AI OR 大模型 OR 智能体 OR Meta OR Grok OR OpenAI OR DeepSeek OR 字节 OR 阿里 OR 腾讯 OR 小米) {w}', "zh-CN", "CN", "洞察媒体", True, ""),

        # --- C. 13 家公司中文宽召回（每家独立通道 + 保底配额） ---
        (f'(谷歌 AI OR Gemini OR DeepMind OR Android XR) {w}', "zh-CN", "CN", "", False, "谷歌"),
        (f'(OpenAI OR ChatGPT OR Sora OR Codex) {w}', "zh-CN", "CN", "", False, "OpenAI"),
        (f'(Meta (AI OR 大模型 OR 智能体 OR 硬件 OR 手机 OR 眼镜 OR Llama OR Muse OR 扎克伯格 OR 开源 OR 收购)) {w}', "zh-CN", "CN", "", False, "Meta"),
        (f'(xAI OR Grok OR SpaceXSI OR SpaceXAI OR "Grok Build" OR "Grok Bot" OR Starmind OR 马斯克 AI) {w}', "zh-CN", "CN", "", False, "Grok"),
        (f'(Anthropic OR Claude) {w}', "zh-CN", "CN", "", False, "Anthropic"),
        (f'(字节跳动 AI OR 豆包 OR 即梦 OR 扣子 OR 火山引擎 大模型 OR Seed大模型) {w}', "zh-CN", "CN", "", False, "字节"),
        (f'(阿里 AI OR 通义千问 OR Qwen OR 夸克 AI OR 万相) {w}', "zh-CN", "CN", "", False, "阿里"),
        (f'(腾讯 AI OR 混元大模型 OR 腾讯元宝 OR ima) {w}', "zh-CN", "CN", "", False, "腾讯"),
        (f'(DeepSeek OR 深度求索) {w}', "zh-CN", "CN", "", False, "DeepSeek"),
        (f'(小米 AI OR 小米大模型 OR 澎湃OS AI OR 超级小爱 OR MiMo OR 雷军 AI) {w}', "zh-CN", "CN", "", False, "小米"),
        (f'(MiniMax OR 海螺AI OR 稀宇科技 OR 星野 OR Talkie) {w}', "zh-CN", "CN", "", False, "MiniMax"),
        (f'(月之暗面 OR Kimi OR Moonshot) {w}', "zh-CN", "CN", "", False, "月之暗面"),
        (f'(阶跃星辰 OR 跃问 OR StepFun) {w}', "zh-CN", "CN", "", False, "阶跃星辰"),

        # --- D. 海外 5 巨头 + DeepSeek 独立英文宽召回（大幅补齐海外一手与新产品代号） ---
        (f'(Google (AI OR Gemini OR DeepMind OR Veo OR "Android XR")) {w}', "en-US", "US", "海外信源", False, "谷歌"),
        (f'(OpenAI OR ChatGPT OR Sora) {w}', "en-US", "US", "海外信源", False, "OpenAI"),
        (f'(Meta (AI OR Muse OR agent OR Llama OR "smart glasses" OR hardware OR smartphone OR Superintelligence OR Zuckerberg)) {w}', "en-US", "US", "海外信源", False, "Meta"),
        (f'(xAI OR Grok OR SpaceXSI OR SpaceXAI OR "Grok Build" OR "Grok Bot" OR Starmind OR "Elon Musk" AI) {w}', "en-US", "US", "海外信源", False, "Grok"),
        (f'(Anthropic OR Claude AI) {w}', "en-US", "US", "海外信源", False, "Anthropic"),
        (f'(DeepSeek AI) {w}', "en-US", "US", "海外信源", False, "DeepSeek"),
    ]

    feeds = []
    for q, hl, gl, source, is_insight, hint_comp in queries:
        ceid = f"{gl}:{hl.split('-')[0]}"
        url = f"https://news.google.com/rss/search?q={quote(q)}&hl={hl}&gl={gl}&ceid={ceid}"
        feeds.append({
            "name": f"GN:{hint_comp or source or '综合'}({hl[:2]})",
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
    return text[:900]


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


def round_robin_select(items: list, key_fn, limit: int) -> list:
    """
    核心改进：按公司/通道轮询均衡抽取，彻底消除「高频公司把低频公司挤出配额」的问题。
    每个分组内部按发布时间倒序排列，然后每组轮流取第1条、第2条……直到凑满 limit。
    """
    buckets = defaultdict(list)
    for it in items:
        buckets[key_fn(it)].append(it)

    for k in buckets:
        buckets[k].sort(key=lambda x: x["published_at"], reverse=True)

    # 优先让有明确目标公司的桶排在前面轮询
    keys = sorted(buckets.keys(), key=lambda k: (0 if k in COMPANIES else 1, k))
    selected = []
    idx = 0
    while len(selected) < limit:
        added_this_round = False
        for k in keys:
            b = buckets[k]
            if idx < len(b):
                selected.append(b[idx])
                added_this_round = True
                if len(selected) >= limit:
                    break
        if not added_this_round:
            break
        idx += 1
    return selected


# ==================== 数据采集器 ====================
def fetch_single_rss(feed_cfg: dict, cutoff_dt: datetime) -> tuple:
    items = []
    url = feed_cfg["url"]
    name = feed_cfg["name"]
    try:
        resp = requests.get(url, timeout=HTTP_TIMEOUT, headers=HEADERS)
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
        for entry in parsed.entries[:MAX_ENTRIES_PER_FEED]:
            pub_dt = parse_date(entry)
            if pub_dt < cutoff_dt:
                continue

            title = (entry.get("title") or "").strip()
            link = (entry.get("link") or "").strip()
            if not title or not link:
                continue

            raw_desc = entry.get("summary") or entry.get("description") or ""
            if not raw_desc and entry.get("content"):
                raw_desc = entry["content"][0].get("value", "")
            summary = clean_html(raw_desc)

            publisher = feed_cfg.get("source") or ""
            if hasattr(entry, "source") and entry.source.get("title"):
                gn_pub = entry.source.get("title").strip()
                if not publisher or publisher == "洞察媒体":
                    publisher = gn_pub
            if " - " in title and len(title.rsplit(" - ", 1)[1]) <= 24:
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
                "feed_name": name,
                "is_insight": feed_cfg.get("is_insight", False),
                "bypass_stage1": feed_cfg.get("bypass_stage1", False)
            })
        return name, items, None
    except Exception as e:
        return name, [], str(e)


def fetch_huggingface_releases(cutoff_dt: datetime) -> tuple:
    items = []
    for cfg in HF_ORGS:
        org = cfg["org"]
        comp = cfg["company"]
        api_url = f"https://huggingface.co/api/models?author={org}&sort=lastModified&direction=-1&limit=8"
        try:
            resp = requests.get(api_url, timeout=12, headers=HEADERS)
            if resp.status_code != 200:
                continue
            for m in resp.json():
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
                items.append({
                    "id": make_id(link, model_id + mod_time_str[:10]),
                    "raw_title": f"[{comp} 开源模型] Hugging Face 发布/更新：{model_id}",
                    "raw_summary": (
                        f"{comp} 官方组织 ({org}) 在 Hugging Face 发布或更新开源模型 {model_id}。"
                        f"任务类型：{pipeline}；近期下载量：{downloads}，点赞数：{likes}；标签：{tags}。"
                    ),
                    "url": link,
                    "publisher": "开源一手",
                    "published_at": dt.isoformat(),
                    "hint_company": comp,
                    "feed_name": f"HF:{comp}",
                    "is_insight": False,
                    "bypass_stage1": True
                })
        except Exception:
            pass
    return "HuggingFace 11家组织", items, None


def fetch_hackernews_ai(cutoff_dt: datetime) -> tuple:
    items = []
    ts_cutoff = int(cutoff_dt.timestamp())
    queries = [
        ("OpenAI OR Anthropic OR DeepMind OR Gemini", ""),
        ("Meta Llama OR Meta AI OR Meta Muse OR xAI OR Grok", ""),
        ("DeepSeek OR Qwen OR Kimi OR MiniMax OR ByteDance AI", "")
    ]
    for q, comp in queries:
        url = (
            f"https://hn.algolia.com/api/v1/search_by_date?"
            f"query={quote(q)}&tags=story&numericFilters=created_at_i>{ts_cutoff},points>35&hitsPerPage=30"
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
                items.append({
                    "id": make_id(link, title),
                    "raw_title": title,
                    "raw_summary": f"Hacker News 热门讨论（{hit.get('points', 0)} 赞 / {hit.get('num_comments', 0)} 评论）：{title}",
                    "url": link,
                    "publisher": "海外信源",
                    "published_at": dt.isoformat(),
                    "hint_company": comp,
                    "feed_name": "HackerNews",
                    "is_insight": False,
                    "bypass_stage1": False
                })
        except Exception:
            pass
    return "HackerNews AI", items, None


# ==================== 两阶段并发 AI 语义漏斗（带自动重试） ====================
def strip_code_fence(text: str) -> str:
    text = (text or "").strip()
    text = re.sub(r"^```json\s*|\s*```$", "", text, flags=re.MULTILINE)
    return text.strip()


def call_llm_json(client: OpenAI, model: str, system_prompt: str, user_payload, temperature: float = 0.15, retries: int = 2):
    for attempt in range(retries + 1):
        try:
            resp = client.chat.completions.create(
                model=model,
                temperature=temperature,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)}
                ],
                timeout=60
            )
            return json.loads(strip_code_fence(resp.choices[0].message.content))
        except Exception as e:
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
            else:
                print(f"[ERROR] LLM call failed after {retries + 1} tries: {e}")
                return None


def stage1_semantic_filter(client: OpenAI, model: str, candidates: list) -> list:
    """
    阶段一：并发语义初筛（每批50条，4线程并发 + 失败自动重试）。
    同时返回该条目归属的主公司标签，方便进入 Stage 2 前按 13 家公司做配额均衡！
    """
    system_prompt = f"""你是 AI 行业情报初筛官。请从输入的标题列表中，靠【语义理解】挑出与以下 13 家公司的 AI 模型、产品、端侧硬件（手机/眼镜）、Agent、组织人事、投资并购或商业动态直接相关的条目：
目标 13 家公司：{COMPANIES}

要求：
1. 识别新旧产品代号、硬件项目、合并实体和高管，即使标题没写全称也要保留（如：Meta 的 Muse/Llama/智能眼镜/Superintelligence/Avocado/扎克伯格；Grok 的 xAI/SpaceXSI/SpaceXAI/Grok Build/Grok Bot/Starmind/马斯克AI；谷歌的 Gemini/DeepMind/Veo/Android XR；OpenAI 的 ChatGPT/Sora/Codex；Anthropic 的 Claude/MCP；字节的豆包/即梦/扣子/Seed；阿里的通义/千问/Qwen/夸克AI；腾讯的混元/元宝/ima；DeepSeek/梁文锋；小米的澎湃OS AI/超级小爱/MiMo；MiniMax/海螺AI/星野；月之暗面/Kimi；阶跃星辰/跃问/StepFun）。
2. 严厉剔除：与这 13 家无关的公司、纯电商/外卖/汽车/游戏/财报股价水文、普通软广。
3. 对保留的每一条，给出最核心的 1 家归属公司 `c`（必须在 13 家列表中）。

严格返回 JSON：{{"keep": [{{"idx": 0, "c": "Meta"}}, {{"idx": 5, "c": "Grok"}}]}}"""

    batches = [candidates[i:i + STAGE1_BATCH_SIZE] for i in range(0, len(candidates), STAGE1_BATCH_SIZE)]
    kept = []

    def run_batch(batch_no: int, batch: list):
        payload = [
            {"idx": idx, "t": it["raw_title"], "src": it["publisher"], "hint": it.get("hint_company", "")}
            for idx, it in enumerate(batch)
        ]
        parsed = call_llm_json(client, model, system_prompt, payload, temperature=0.1)
        res = []
        if parsed:
            # 兼容 keep 或 keep_indices
            for entry in parsed.get("keep", []):
                idx = entry.get("idx") if isinstance(entry, dict) else entry
                comp = entry.get("c", "") if isinstance(entry, dict) else ""
                if isinstance(idx, int) and 0 <= idx < len(batch):
                    item = batch[idx]
                    if comp in COMPANIES:
                        item["stage1_company"] = comp
                    res.append(item)
        print(f"[STAGE 1] Batch {batch_no}/{len(batches)}: {len(batch)} -> kept {len(res)}")
        return res

    with ThreadPoolExecutor(max_workers=LLM_WORKERS) as pool:
        futs = [pool.submit(run_batch, i + 1, b) for i, b in enumerate(batches)]
        for fut in as_completed(futs):
            kept.extend(fut.result())

    return kept


def stage2_enrich_all(client: OpenAI, model: str, queue: list) -> list:
    """
    阶段二：4 线程并发全中文精编、摘要提炼与 4 大维度归类（失败自动重试）。
    """
    system_prompt = f"""你是服务于手机行业 GTM 团队的资深 AI 行业情报分析师。
请对输入的候选情报进行最终核验、全中文编译、摘要提炼和多维归类，严格返回 JSON：{{"results": [...]}}。

要求：
1. relevant（布尔值）：确认是否与这 13 家公司的 AI 动态实质相关：{COMPANIES}。无关水文/软广设为 false。
2. title_zh：无论原文什么语言，必须输出精炼、信息密度高的简体中文标题（去掉末尾媒体名）。
3. summary_zh：用 75~135 字简体中文写出核心摘要。必须提炼具体事实（模型名/代号如 Muse、参数或跑分、具体产品或硬件形态、端侧/手机影响、高管姓名、融资金额或媒体的核心判断结论），严禁空话套话或复读标题。
4. companies：数组，严格从 {COMPANIES} 中选取（可多选，至少1个）。
5. categories：数组，严格从 {CATEGORIES} 中选取（可多选，1~2个）：
   - 模型变更：新模型发布、升级、开源权重、API定价/限流、基准评测对比
   - 产品动态：App/手机OS/硬件/智能眼镜集成AI、Agent、多模态玩法、用户体验实测
   - 公司组织变动：高管/核心研究员离职加盟、架构重组、团队合并、战略转向
   - 商业新闻：融资估值、收购并购、营收商业化、版权协议/诉讼、算力基建合作、监管政策
6. content_type：二选一："深度洞察" 或 "重要新闻"。
   - 知乎、虎嗅、36kr、智东西、APPSO、新智元、量子位、机器之心、极客公园、晚点LatePost 的深度拆解、评测复盘、商业分析、行业观察归为 "深度洞察"；
   - 官方发布、开源权重更新、产品/硬件曝光快讯、融资并购、人事变动报道归为 "重要新闻"。
7. source_tag：优先标准化为 ["知乎", "虎嗅", "36kr", "智东西", "APPSO", "新智元", "开源一手", "海外信源"] 之一；国内其他知名科技媒体（如 "量子位"、"机器之心"、"晚点LatePost"）保留简短中文媒体名。

输出示例：
{{"results":[{{"idx":0,"relevant":true,"title_zh":"...","summary_zh":"...","companies":["Meta"],"categories":["产品动态"],"content_type":"重要新闻","source_tag":"海外信源"}}]}}"""

    batches = [queue[i:i + STAGE2_BATCH_SIZE] for i in range(0, len(queue), STAGE2_BATCH_SIZE)]
    enriched_all = []

    def run_batch(batch_no: int, batch: list):
        payload = [
            {
                "idx": i,
                "title": item["raw_title"],
                "snippet": item["raw_summary"][:500],
                "publisher": item["publisher"],
                "hint_company": item.get("stage1_company") or item.get("hint_company", "")
            }
            for i, item in enumerate(batch)
        ]
        parsed = call_llm_json(client, model, system_prompt, payload, temperature=0.2)
        out = []
        if parsed:
            for r in parsed.get("results", []):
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
                out.append({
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
        print(f"[STAGE 2] Batch {batch_no}/{len(batches)}: {len(batch)} -> enriched {len(out)}")
        return out

    with ThreadPoolExecutor(max_workers=LLM_WORKERS) as pool:
        futs = [pool.submit(run_batch, i + 1, b) for i, b in enumerate(batches)]
        for fut in as_completed(futs):
            enriched_all.extend(fut.result())

    return enriched_all


# ==================== 主流程 ====================
def main():
    existing_items = load_existing()
    existing_ids = {item["id"] for item in existing_items}
    existing_norm_titles = {norm_title(item["title"]) for item in existing_items}

    env_days = os.environ.get("LOOKBACK_DAYS", "").strip()
    if env_days.isdigit() and int(env_days) > 0:
        lookback_days = min(int(env_days), MAX_KEEP_DAYS)
    else:
        lookback_days = 30 if len(existing_items) < 80 else 7

    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=lookback_days)
    print(f"[INFO] Existing: {len(existing_items)} | Lookback: {lookback_days} days (since {cutoff_dt.date()})")

    # 1. 并行拉取全部信源，并记录每条通道抓取战报
    all_rss_feeds = FULL_RSS_FEEDS + build_google_news_feeds(lookback_days)
    raw_pool = []
    failed_feeds = []

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [pool.submit(fetch_single_rss, cfg, cutoff_dt) for cfg in all_rss_feeds]
        futures.append(pool.submit(fetch_huggingface_releases, cutoff_dt))
        futures.append(pool.submit(fetch_hackernews_ai, cutoff_dt))
        for fut in as_completed(futures):
            name, items, err = fut.result()
            if err:
                failed_feeds.append(f"{name} ({err[:50]})")
            else:
                raw_pool.extend(items)
                if len(items) > 0:
                    print(f"[FETCH] {name}: {len(items)} items")

    print(f"[INFO] Total raw items fetched: {len(raw_pool)} | Failed channels: {len(failed_feeds)}")
    if failed_feeds:
        print("[WARN] Failed channels list:", "; ".join(failed_feeds[:10]))

    # 2. 去重（不设关键词过滤）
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

    # 3. 均衡抽取进入 Stage 1（按信源/公司轮询，防止某个高频媒体占光名额）
    need_stage1 = round_robin_select(
        need_stage1,
        key_fn=lambda x: x.get("hint_company") or x.get("feed_name") or "general",
        limit=MAX_STAGE1_CANDIDATES
    )
    print(f"[INFO] After dedup & round-robin -> bypass Stage1: {len(direct_to_stage2)}, enter Stage1: {len(need_stage1)}")

    # 4. 连接大模型执行两阶段语义漏斗
    api_key = os.environ.get("LLM_API_KEY", "").strip()
    base_url = os.environ.get("LLM_BASE_URL", "https://api.deepseek.com").strip()
    model = os.environ.get("LLM_MODEL", "deepseek-chat").strip()
    if not api_key:
        raise RuntimeError("Missing LLM_API_KEY!")

    client = OpenAI(api_key=api_key, base_url=base_url)

    stage1_passed = stage1_semantic_filter(client, model, need_stage1) if need_stage1 else []

    # 5. 核心修复：进入 Stage 2 前按【13 家公司】轮询保底配额，再也不会出现高频公司挤死 Meta/Grok 的情况！
    stage2_pool = direct_to_stage2 + stage1_passed
    stage2_queue = round_robin_select(
        stage2_pool,
        key_fn=lambda x: x.get("stage1_company") or x.get("hint_company") or "general",
        limit=MAX_STAGE2_ITEMS
    )
    print(f"[INFO] Balanced Stage 2 queue: {len(stage2_queue)} items (from {len(stage2_pool)} Stage1 passed)")

    new_enriched = stage2_enrich_all(client, model, stage2_queue) if stage2_queue else []

    # 6. 合并历史数据、按中文标题去重、保留90天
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

    # 统计每家公司入库条数，打印在 Actions 日志中方便验收
    comp_counts = {c: 0 for c in COMPANIES}
    for it in final_items:
        for c in it.get("companies", []):
            if c in comp_counts:
                comp_counts[c] += 1
    print("[REPORT] Total items per company:", json.dumps(comp_counts, ensure_ascii=False))

    os.makedirs(os.path.dirname(DATA_FILE), exist_ok=True)
    output = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "total": len(final_items),
        "channels_count": len(all_rss_feeds) + len(HF_ORGS) + 3,
        "items": final_items
    }
    with open(DATA_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print(f"[DONE] Added {len(new_enriched)} new items. Total saved: {len(final_items)}")


if __name__ == "__main__":
    main()
