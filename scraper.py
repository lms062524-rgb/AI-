import hashlib
import json
import os
import re
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from urllib.parse import quote, urljoin

import feedparser
import requests
from dateutil import parser as date_parser
from openai import OpenAI

# ==================== 全局配置（官网直采 + 媒体全站扫频，彻底告别关键词） ====================
DATA_FILE = "data/news.json"
MAX_KEEP_DAYS = 90              # 历史库保留90天
STAGE1_BATCH_SIZE = 50          # 语义初筛每批条数
STAGE2_BATCH_SIZE = 12          # 深度中文精编每批条数
MAX_STAGE1_CANDIDATES = 2000    # 单次最多进入Stage1语义初筛的媒体条目数
MAX_STAGE2_ITEMS = 480          # 单次最多生成中文深度摘要的条目数（官网一手100%保送，其余按13家公司均衡分配）
MAX_ENTRIES_PER_FEED = 100      # 单条RSS最多读取条数
LLM_WORKERS = 4                 # 并发调用大模型线程数
HTTP_TIMEOUT = 15

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}

COMPANIES = [
    "谷歌", "OpenAI", "Meta", "Grok", "Anthropic",
    "字节", "阿里", "腾讯", "DeepSeek", "小米",
    "MiniMax", "月之暗面", "阶跃星辰"
]

CATEGORIES = ["模型变更", "产品动态", "公司组织变动", "商业新闻"]

# ==================== 第一层：13 家公司官网直采（0 关键词，一手源头） ====================
# 1A. 支持原生 RSS 的官方新闻室 / 官博
OFFICIAL_RSS_FEEDS = [
    {"name": "OpenAI 官网", "url": "https://openai.com/news/rss.xml", "company": "OpenAI"},
    {"name": "Google AI 官网", "url": "https://blog.google/technology/ai/rss/", "company": "谷歌"},
    {"name": "DeepMind 官网", "url": "https://deepmind.google/blog/rss.xml", "company": "谷歌"},
    {"name": "Meta 官方新闻室", "url": "https://about.fb.com/feed/", "company": "Meta"},
    {"name": "Qwen 官方博客RSS", "url": "https://qwenlm.github.io/blog/index.xml", "company": "阿里"},
]

# 1B. 无原生 RSS 的官网新闻室 / 技术博客（直接抓网页 + Jina Reader JS 渲染 + AI 读页抽取，彻底解决 Meta AI/Anthropic/xAI/Seed/Qwen/DeepSeek/MiniMax 等官网盲区）
OFFICIAL_WEB_PAGES = [
    {"name": "Meta AI 官博", "url": "https://ai.meta.com/blog/", "company": "Meta"},
    {"name": "Anthropic 官网新闻室", "url": "https://www.anthropic.com/news", "company": "Anthropic"},
    {"name": "xAI / Grok 官网新闻", "url": "https://x.ai/news", "company": "Grok"},
    {"name": "字节 Seed 官博", "url": "https://seed.bytedance.com/en/blog_list", "company": "字节"},
    {"name": "阿里 Qwen 官网博客", "url": "https://qwen.ai/blog/", "company": "阿里"},
    {"name": "DeepSeek 官方更新日志", "url": "https://api-docs.deepseek.com/news", "company": "DeepSeek"},
    {"name": "MiniMax 官网新闻", "url": "https://www.minimaxi.com/news", "company": "MiniMax"},
    {"name": "MiniMax 英文官博", "url": "https://www.minimax.io/blog", "company": "MiniMax"},
    {"name": "月之暗面 Moonshot 官博", "url": "https://www.moonshot.cn/blog", "company": "月之暗面"},
    {"name": "阶跃星辰 StepFun 官博", "url": "https://www.stepfun.com/blog", "company": "阶跃星辰"},
    {"name": "小米 MiMo 官网", "url": "https://mimo.mi.com/", "company": "小米"},
    {"name": "腾讯混元官网", "url": "https://hunyuan.tencent.com/", "company": "腾讯"},
]

# 1C. 官网域名全站索引兜底（纯 site: 域名查询，不含任何产品关键词，防个别官网反爬）
OFFICIAL_DOMAIN_FALLBACKS = [
    ("ai.meta.com/blog", "Meta", "en-US", "US"),
    ("about.fb.com/news", "Meta", "en-US", "US"),
    ("anthropic.com/news", "Anthropic", "en-US", "US"),
    ("x.ai/news", "Grok", "en-US", "US"),
    ("x.ai/blog", "Grok", "en-US", "US"),
    ("openai.com/index", "OpenAI", "en-US", "US"),
    ("deepmind.google", "谷歌", "en-US", "US"),
    ("seed.bytedance.com", "字节", "en-US", "US"),
    ("qwen.ai/blog", "阿里", "en-US", "US"),
    ("api-docs.deepseek.com", "DeepSeek", "en-US", "US"),
    ("minimaxi.com/news", "MiniMax", "zh-CN", "CN"),
    ("minimax.io/blog", "MiniMax", "en-US", "US"),
    ("moonshot.cn", "月之暗面", "zh-CN", "CN"),
    ("stepfun.com", "阶跃星辰", "zh-CN", "CN"),
    ("mimo.mi.com", "小米", "en-US", "US"),
]

# ==================== 第二层：官方开源社区直采（Hugging Face + GitHub，0 关键词） ====================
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

GITHUB_ORGS = [
    {"org": "meta-llama", "company": "Meta"},
    {"org": "facebookresearch", "company": "Meta"},
    {"org": "xai-org", "company": "Grok"},
    {"org": "openai", "company": "OpenAI"},
    {"org": "anthropics", "company": "Anthropic"},
    {"org": "google-deepmind", "company": "谷歌"},
    {"org": "deepseek-ai", "company": "DeepSeek"},
    {"org": "QwenLM", "company": "阿里"},
    {"org": "ByteDance-Seed", "company": "字节"},
    {"org": "Tencent-Hunyuan", "company": "腾讯"},
    {"org": "XiaomiMiMo", "company": "小米"},
    {"org": "MiniMax-AI", "company": "MiniMax"},
    {"org": "MoonshotAI", "company": "月之暗面"},
    {"org": "stepfun-ai", "company": "阶跃星辰"},
]

# ==================== 第三层：权威媒体「整站/整频道」全量扫频（不设关键词，靠AI语义读） ====================
MEDIA_CHANNEL_RSS = [
    # 海外顶级 AI/科技频道全量 RSS（不靠关键词）
    {"name": "The Decoder 全站", "url": "https://the-decoder.com/feed/", "source": "海外信源", "is_insight": False},
    {"name": "TechCrunch AI频道", "url": "https://techcrunch.com/category/artificial-intelligence/feed/", "source": "海外信源", "is_insight": False},
    {"name": "The Verge AI频道", "url": "https://www.theverge.com/rss/ai-artificial-intelligence/index.xml", "source": "海外信源", "is_insight": False},
    {"name": "VentureBeat AI频道", "url": "https://venturebeat.com/category/ai/feed/", "source": "海外信源", "is_insight": False},
    {"name": "Wired AI频道", "url": "https://www.wired.com/feed/tag/ai/latest/rss", "source": "海外信源", "is_insight": False},
    {"name": "Ars Technica 科技频道", "url": "https://feeds.arstechnica.com/arstechnica/technology-lab", "source": "海外信源", "is_insight": False},
    {"name": "MIT Tech Review 全站", "url": "https://www.technologyreview.com/feed/", "source": "海外信源", "is_insight": False},
    {"name": "9to5Google 全站", "url": "https://9to5google.com/feed/", "source": "海外信源", "hint_company": "谷歌"},

    # 编辑人工打标的公司专题 Tag RSS（不是关键词搜索，是媒体编辑人工归档）
    {"name": "TC · Meta专题", "url": "https://techcrunch.com/tag/meta/feed/", "source": "海外信源", "hint_company": "Meta"},
    {"name": "Verge · Meta专题", "url": "https://www.theverge.com/rss/meta/index.xml", "source": "海外信源", "hint_company": "Meta"},
    {"name": "TC · xAI专题", "url": "https://techcrunch.com/tag/xai/feed/", "source": "海外信源", "hint_company": "Grok"},
    {"name": "TC · Grok专题", "url": "https://techcrunch.com/tag/grok/feed/", "source": "海外信源", "hint_company": "Grok"},
    {"name": "TC · OpenAI专题", "url": "https://techcrunch.com/tag/openai/feed/", "source": "海外信源", "hint_company": "OpenAI"},
    {"name": "TC · Anthropic专题", "url": "https://techcrunch.com/tag/anthropic/feed/", "source": "海外信源", "hint_company": "Anthropic"},
    {"name": "TC · Google专题", "url": "https://techcrunch.com/tag/google/feed/", "source": "海外信源", "hint_company": "谷歌"},
    {"name": "TC · DeepSeek专题", "url": "https://techcrunch.com/tag/deepseek/feed/", "source": "海外信源", "hint_company": "DeepSeek"},

    # 国内核心洞察媒体直连 RSS（全站拉取，被海外IP拒访问时由下方频道索引自动补齐）
    {"name": "36kr 全站", "url": "https://36kr.com/feed", "source": "36kr", "is_insight": True},
    {"name": "虎嗅 全站", "url": "https://www.huxiu.com/rss/0.xml", "source": "虎嗅", "is_insight": True},
    {"name": "APPSO/爱范儿 全站", "url": "https://www.ifanr.com/feed", "source": "APPSO", "is_insight": True},
    {"name": "量子位 全站", "url": "https://www.qbitai.com/feed", "source": "量子位", "is_insight": True},
    {"name": "机器之心 全站", "url": "https://www.jiqizhixin.com/rss", "source": "机器之心", "is_insight": True},
    {"name": "极客公园 全站", "url": "https://www.geekpark.net/rss", "source": "极客公园", "is_insight": True},
]


def build_channel_index_feeds(days: int) -> list:
    """
    以「媒体整站 / 官网域名」为单位抓取，彻底摒弃靠枚举产品代号关键词搜新闻的笨办法！
    只保留：
    1) 13家官网纯域名索引（0关键词）
    2) 国内6大洞察媒体 + 彭博/路透/The Information 整站/AI频道全量扫描（0公司/产品关键词，交给AI语义读）
    3) 13家公司纯主品牌名极简兜底（只防漏网）
    """
    w = f"when:{days}d"
    feeds = []

    def add_gn(name, query, hl, gl, source, is_insight=False, hint_company="", bypass_stage1=False, priority=2):
        ceid = f"{gl}:{hl.split('-')[0]}"
        url = f"https://news.google.com/rss/search?q={quote(query)}&hl={hl}&gl={gl}&ceid={ceid}"
        feeds.append({
            "name": name,
            "url": url,
            "source": source,
            "is_insight": is_insight,
            "hint_company": hint_company,
            "bypass_stage1": bypass_stage1,
            "priority": priority,
        })

    # 1. 官网域名纯索引兜底（0 关键词，直接命中官网最新文章并标为「官网一手」）
    for domain, comp, hl, gl in OFFICIAL_DOMAIN_FALLBACKS:
        add_gn(
            f"官网索引:{comp}({domain})",
            f"site:{domain} {w}",
            hl, gl,
            source="官网一手",
            is_insight=False,
            hint_company=comp,
            bypass_stage1=True,
            priority=0,
        )

    # 2. 国内核心洞察媒体整站/整频道扫频（不设公司和产品关键词，抓下来全交 AI 语义筛！）
    add_gn("整站扫频:智东西", f"site:zhidx.com {w}", "zh-CN", "CN", "智东西", is_insight=True)
    add_gn("整站扫频:机器之心", f"site:jiqizhixin.com {w}", "zh-CN", "CN", "机器之心", is_insight=True)
    add_gn("整站扫频:量子位", f"site:qbitai.com {w}", "zh-CN", "CN", "量子位", is_insight=True)
    add_gn("整站扫频:新智元", f'"新智元" {w}', "zh-CN", "CN", "新智元", is_insight=True)
    add_gn("整站扫频:36kr AI", f"site:36kr.com (AI OR 大模型 OR 人工智能) {w}", "zh-CN", "CN", "36kr", is_insight=True)
    add_gn("整站扫频:虎嗅 AI", f"site:huxiu.com (AI OR 大模型 OR 人工智能) {w}", "zh-CN", "CN", "虎嗅", is_insight=True)
    add_gn("整站扫频:APPSO", f'(site:ifanr.com OR "APPSO") (AI OR 模型 OR 智能体 OR 手机) {w}', "zh-CN", "CN", "APPSO", is_insight=True)
    add_gn("整站扫频:晚点LatePost", f'"晚点LatePost" (AI OR 大模型) {w}', "zh-CN", "CN", "晚点LatePost", is_insight=True)
    add_gn("整站扫频:知乎 AI", f"site:zhihu.com (大模型 OR AI OR 人工智能) {w}", "zh-CN", "CN", "知乎", is_insight=True)

    # 3. 海外顶级财经/独家爆料媒体 AI 频道扫频（不卡具体产品代号，自动抓到 Bloomberg 独家等）
    add_gn("频道扫频:Bloomberg AI", f"site:bloomberg.com (AI OR artificial intelligence) {w}", "en-US", "US", "海外信源")
    add_gn("频道扫频:The Information", f"site:theinformation.com (AI OR model OR agent) {w}", "en-US", "US", "海外信源")
    add_gn("频道扫频:Reuters Tech AI", f"site:reuters.com/technology (AI OR artificial intelligence) {w}", "en-US", "US", "海外信源")
    add_gn("频道扫频:Financial Times AI", f"site:ft.com (AI OR artificial intelligence) {w}", "en-US", "US", "海外信源")

    # 4. 极简主品牌兜底（只用公司主名 + AI，不枚举具体产品代号，纯防漏网）
    minimal_brand_nets = [
        ("Meta", "Meta AI", "en-US", "US"),
        ("Meta", "Meta AI", "zh-CN", "CN"),
        ("Grok", "xAI OR Grok", "en-US", "US"),
        ("Grok", "xAI OR Grok", "zh-CN", "CN"),
        ("Anthropic", "Anthropic OR Claude", "en-US", "US"),
        ("OpenAI", "OpenAI", "en-US", "US"),
        ("谷歌", "Google DeepMind OR Gemini", "en-US", "US"),
        ("字节", "字节跳动 AI OR 豆包", "zh-CN", "CN"),
        ("阿里", "阿里 AI OR 通义千问", "zh-CN", "CN"),
        ("腾讯", "腾讯 AI OR 混元", "zh-CN", "CN"),
        ("DeepSeek", "DeepSeek", "zh-CN", "CN"),
        ("小米", "小米 AI OR 小米大模型", "zh-CN", "CN"),
        ("MiniMax", "MiniMax", "zh-CN", "CN"),
        ("月之暗面", "月之暗面 OR Kimi", "zh-CN", "CN"),
        ("阶跃星辰", "阶跃星辰", "zh-CN", "CN"),
    ]
    for comp, q, hl, gl in minimal_brand_nets:
        add_gn(
            f"品牌兜底:{comp}({hl[:2]})",
            f"({q}) {w}",
            hl, gl,
            source="海外信源" if hl.startswith("en") else "",
            hint_company=comp,
        )

    return feeds


# ==================== HTML 轻量解析器（零额外依赖） ====================
class SimplePageExtractor(HTMLParser):
    def __init__(self, base_url: str):
        super().__init__()
        self.base_url = base_url
        self.skip_depth = 0
        self.in_a = False
        self.current_href = ""
        self.current_a_text = []
        self.chunks = []
        self.link_count = 0

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        if t in ("script", "style", "noscript", "svg", "iframe"):
            self.skip_depth += 1
            return
        if self.skip_depth > 0:
            return
        if t == "a":
            attrs_dict = dict(attrs)
            href = (attrs_dict.get("href") or "").strip()
            if href and not href.startswith(("#", "javascript:", "mailto:")):
                self.in_a = True
                self.current_href = urljoin(self.base_url, href)
                self.current_a_text = []
        elif t in ("h1", "h2", "h3", "h4", "p", "li", "article", "div", "br", "time"):
            self.chunks.append("\n")

    def handle_endtag(self, tag):
        t = tag.lower()
        if t in ("script", "style", "noscript", "svg", "iframe"):
            self.skip_depth = max(0, self.skip_depth - 1)
            return
        if self.skip_depth > 0:
            return
        if t == "a" and self.in_a:
            label = re.sub(r"\s+", " ", " ".join(self.current_a_text)).strip()
            if label and len(label) >= 6:
                self.chunks.append(f"[{label}]({self.current_href})")
                self.link_count += 1
            self.in_a = False
            self.current_href = ""
            self.current_a_text = []

    def handle_data(self, data):
        if self.skip_depth > 0:
            return
        txt = data.strip()
        if not txt:
            return
        if self.in_a:
            self.current_a_text.append(txt)
        else:
            self.chunks.append(txt)

    def get_markdown(self) -> str:
        raw = " ".join(self.chunks)
        raw = re.sub(r"[ \t]+", " ", raw)
        raw = re.sub(r"\n\s*\n+", "\n", raw)
        return raw.strip()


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


def strip_code_fence(text: str) -> str:
    text = (text or "").strip()
    text = re.sub(r"^```json\s*|\s*```$", "", text, flags=re.MULTILINE)
    return text.strip()


def call_llm_json(client: OpenAI, model: str, system_prompt: str, user_payload, temperature: float = 0.15, retries: int = 2):
    user_content = user_payload if isinstance(user_payload, str) else json.dumps(user_payload, ensure_ascii=False)
    for attempt in range(retries + 1):
        try:
            resp = client.chat.completions.create(
                model=model,
                temperature=temperature,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_content}
                ],
                timeout=65
            )
            return json.loads(strip_code_fence(resp.choices[0].message.content))
        except Exception as e:
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
            else:
                print(f"[ERROR] LLM call failed after {retries + 1} tries: {e}")
                return None


def round_robin_select(items: list, key_fn, limit: int) -> list:
    buckets = defaultdict(list)
    for it in items:
        buckets[key_fn(it)].append(it)
    for k in buckets:
        buckets[k].sort(key=lambda x: x["published_at"], reverse=True)
    keys = sorted(buckets.keys(), key=lambda k: (0 if k in COMPANIES else 1, k))
    selected = []
    idx = 0
    while len(selected) < limit:
        added = False
        for k in keys:
            b = buckets[k]
            if idx < len(b):
                selected.append(b[idx])
                added = True
                if len(selected) >= limit:
                    break
        if not added:
            break
        idx += 1
    return selected


# ==================== 采集器 1：官网网页直爬 + Jina Reader + AI 读页 ====================
def fetch_webpage_markdown(url: str) -> tuple:
    """
    先尝试直接抓官网 HTML 解析文章列表；若是 React/Next.js 动态渲染空壳或被拦截，
    自动切换到 Jina Reader (r.jina.ai) 用无头浏览器渲染后再读取完整页面 Markdown。
    """
    direct_md = ""
    try:
        resp = requests.get(url, timeout=HTTP_TIMEOUT, headers=HEADERS)
        if resp.status_code == 200 and len(resp.text) > 1500:
            low = resp.text[:2000].lower()
            if "just a moment" not in low and "enable javascript" not in low:
                extractor = SimplePageExtractor(url)
                extractor.feed(resp.text)
                md = extractor.get_markdown()
                if extractor.link_count >= 8 and len(md) >= 1000:
                    direct_md = md
    except Exception:
        pass

    # 如果直连抓到的内容充实且包含多个日期样式，直接返回省时间；否则走 Jina Reader JS 渲染
    if direct_md and re.search(r"(202[56]|Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec|\d{4}[-/年]\d{1,2})", direct_md):
        return direct_md[:15000], "direct"

    try:
        jina_url = f"https://r.jina.ai/{url}"
        resp = requests.get(
            jina_url,
            timeout=25,
            headers={"User-Agent": HEADERS["User-Agent"], "Accept": "text/plain", "X-No-Cache": "true"}
        )
        if resp.status_code == 200 and len(resp.text) > 400:
            return resp.text[:15000], "jina"
    except Exception:
        pass

    return direct_md[:15000], "direct-fallback"


def crawl_official_web_pages(client: OpenAI, model: str, cutoff_dt: datetime) -> list:
    """直接访问各公司官方博客/新闻室网页，用大模型读网页直接提取近期官方公告（0 关键词）"""
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    cutoff_str = cutoff_dt.strftime("%Y-%m-%d")
    collected = []

    sys_prompt = f"""你是官网情报提取器。今天是 {today_str}。
请阅读下面抓取自某 AI 公司官网（新闻室/博客/更新日志）的页面内容，提取所有发布时间在 {cutoff_str} 至 {today_str} 之间的官方文章、模型发布、产品/硬件更新、研究博客或公司公告。

严格要求：
1. 只提取真实出现在页面中的文章，严禁编造标题或链接。
2. 忽略导航栏、页脚、招聘链接、隐私政策、登录按钮等非新闻内容。
3. 如果某条重要官宣在页面首屏但未标明具体日期，可将 date 设为 "{today_str}"，但必须确保它是真实发布的最新重磅内容；若页面明确标了早于 {cutoff_str} 的旧日期，必须跳过。
4. url 必须是完整的 http/https 绝对链接；若页面中是相对路径，请基于官网域名补全。

严格返回 JSON：
{{"posts": [{{"title": "原文标题", "url": "https://...", "date": "YYYY-MM-DD", "snippet": "页面中能看到的摘要/简介（没有则留空）"}}]}}"""

    for cfg in OFFICIAL_WEB_PAGES:
        name = cfg["name"]
        url = cfg["url"]
        comp = cfg["company"]
        try:
            md_text, mode = fetch_webpage_markdown(url)
            if not md_text or len(md_text) < 250:
                print(f"[OFFICIAL-SKIP] {name}: empty response")
                continue

            user_msg = f"公司：{comp}\n官网地址：{url}\n页面内容如下：\n\n{md_text}"
            parsed = call_llm_json(client, model, sys_prompt, user_msg, temperature=0.1)
            posts = (parsed or {}).get("posts", [])
            added = 0
            for p in posts:
                title = (p.get("title") or "").strip()
                link = (p.get("url") or "").strip()
                if not title or len(title) < 4:
                    continue
                if not link.startswith("http"):
                    link = urljoin(url, link) if link else url
                date_str = (p.get("date") or today_str).strip()
                try:
                    dt = date_parser.parse(date_str)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    dt = dt.astimezone(timezone.utc)
                except Exception:
                    dt = datetime.now(timezone.utc)
                if dt < cutoff_dt - timedelta(days=2):
                    continue

                collected.append({
                    "id": make_id(link, title),
                    "raw_title": title,
                    "raw_summary": (p.get("snippet") or f"{comp} 官网 ({name}) 发布官方动态：{title}")[:800],
                    "url": link,
                    "publisher": "官网一手",
                    "published_at": dt.isoformat(),
                    "hint_company": comp,
                    "feed_name": name,
                    "is_insight": False,
                    "bypass_stage1": True,
                    "priority": 0,
                })
                added += 1
            print(f"[OFFICIAL] {name} ({mode}): extracted {added} posts")
            if mode == "jina":
                time.sleep(1.5)  # 礼貌限速，避免触发 Jina Reader 免费限流
        except Exception as e:
            print(f"[WARN] Official crawl failed ({name}): {e}")

    return collected


# ==================== 采集器 2：RSS / 开源仓库 / HackerNews ====================
def fetch_single_rss(feed_cfg: dict, cutoff_dt: datetime) -> tuple:
    items = []
    url = feed_cfg["url"]
    name = feed_cfg["name"]
    is_official = feed_cfg.get("priority", 2) == 0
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

            publisher = "官网一手" if is_official else (feed_cfg.get("source") or "")
            if not is_official and hasattr(entry, "source") and entry.source.get("title"):
                gn_pub = entry.source.get("title").strip()
                if not publisher:
                    publisher = gn_pub
            if " - " in title and len(title.rsplit(" - ", 1)[1]) <= 24:
                parts = title.rsplit(" - ", 1)
                title = parts[0].strip()
                if not publisher:
                    publisher = parts[1].strip()

            items.append({
                "id": make_id(link, title),
                "raw_title": title,
                "raw_summary": summary,
                "url": link,
                "publisher": publisher or "科技媒体",
                "published_at": pub_dt.isoformat(),
                "hint_company": feed_cfg.get("hint_company") or feed_cfg.get("company", ""),
                "feed_name": name,
                "is_insight": feed_cfg.get("is_insight", False),
                "bypass_stage1": feed_cfg.get("bypass_stage1", False) or is_official,
                "priority": feed_cfg.get("priority", 2),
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
                if downloads < 80 and likes < 5:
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
                    "bypass_stage1": True,
                    "priority": 1,
                })
        except Exception:
            pass
    return "HuggingFace 官方组织", items, None


def fetch_github_releases(cutoff_dt: datetime) -> tuple:
    """直采 14 个官方 GitHub 组织的新建/高星活跃仓库（零媒体延迟捕捉开源框架、端侧SDK与新模型代码）"""
    items = []
    gh_headers = dict(HEADERS)
    gh_token = os.environ.get("GITHUB_TOKEN", "").strip()
    if gh_token:
        gh_headers["Authorization"] = f"Bearer {gh_token}"

    for cfg in GITHUB_ORGS:
        org = cfg["org"]
        comp = cfg["company"]
        api_url = f"https://api.github.com/orgs/{org}/repos?sort=pushed&per_page=5"
        try:
            resp = requests.get(api_url, timeout=12, headers=gh_headers)
            if resp.status_code != 200:
                continue
            for repo in resp.json():
                if repo.get("fork") or repo.get("archived"):
                    continue
                created_str = repo.get("created_at") or ""
                pushed_str = repo.get("pushed_at") or ""
                stars = repo.get("stargazers_count", 0) or 0
                try:
                    c_dt = date_parser.parse(created_str).astimezone(timezone.utc)
                    p_dt = date_parser.parse(pushed_str).astimezone(timezone.utc)
                except Exception:
                    continue

                # 只抓取：近期新开源的仓库（星标>=30），或近期更新且高关注度的核心仓库（星标>=500）
                is_brand_new = c_dt >= cutoff_dt and stars >= 30
                is_hot_update = p_dt >= cutoff_dt and stars >= 500
                if not (is_brand_new or is_hot_update):
                    continue

                full_name = repo.get("full_name") or ""
                desc = (repo.get("description") or "").strip()
                link = repo.get("html_url") or ""
                if not full_name or not link:
                    continue

                tag = "新开源项目" if is_brand_new else "核心开源仓库更新"
                dt_use = c_dt if is_brand_new else p_dt
                items.append({
                    "id": make_id(link, full_name + dt_use.strftime("%Y-%m")),
                    "raw_title": f"[{comp} GitHub {tag}] {full_name}",
                    "raw_summary": f"{comp} 官方 GitHub ({full_name}，⭐{stars}) {tag}：{desc or '详见官方仓库更新'}。",
                    "url": link,
                    "publisher": "开源一手",
                    "published_at": dt_use.isoformat(),
                    "hint_company": comp,
                    "feed_name": f"GH:{comp}",
                    "is_insight": False,
                    "bypass_stage1": True,
                    "priority": 1,
                })
        except Exception:
            pass
    return "GitHub 官方组织", items, None


def fetch_hackernews_front(cutoff_dt: datetime) -> tuple:
    """抓取 Hacker News 近期高赞科技热帖（无产品关键词，交给 AI 语义识别）"""
    items = []
    ts_cutoff = int(cutoff_dt.timestamp())
    url = (
        f"https://hn.algolia.com/api/v1/search_by_date?"
        f"tags=story&numericFilters=created_at_i>{ts_cutoff},points>100&hitsPerPage=60"
    )
    try:
        resp = requests.get(url, timeout=12, headers=HEADERS)
        if resp.status_code == 200:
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
                    "hint_company": "",
                    "feed_name": "HackerNews全站高赞",
                    "is_insight": False,
                    "bypass_stage1": False,
                    "priority": 2,
                })
    except Exception:
        pass
    return "HackerNews 全站高赞", items, None


# ==================== 两阶段并发 AI 语义漏斗 ====================
def stage1_semantic_filter(client: OpenAI, model: str, candidates: list) -> list:
    system_prompt = f"""你是 AI 行业情报初筛官。输入的是各大科技媒体全站最新文章的标题列表（未经关键词筛选）。
请完全依靠你的【行业语义理解】，挑出与以下 13 家公司的 AI 模型、产品、端侧硬件（手机/眼镜/穿戴）、Agent、组织人事、投资并购或商业动态直接相关的条目：
目标 13 家公司：{COMPANIES}

要求：
1. 哪怕标题只写了新产品代号、新模型名、关联子公司、合并实体或核心人物，没有出现公司全名，也必须保留！
2. 严厉剔除：与这 13 家无关的普通公司动态、纯汽车/电商/外卖/影视/传统财报水文、普通软件推广。
3. 对保留的每一条，标注最核心的 1 家归属公司 `c`（必须在 13 家列表中）。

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
    system_prompt = f"""你是服务于手机行业 GTM 团队的资深 AI 行业情报分析师。
请对输入的候选情报进行最终核验、全中文编译、高密度摘要提炼和多维归类，严格返回 JSON：{{"results": [...]}}。

要求：
1. relevant（布尔值）：确认是否与这 13 家公司的 AI 动态实质相关：{COMPANIES}。注意：来自「官网一手」的公告（只要与 AI/模型/硬件/战略相关）应优先保留；无关水文/软广设为 false。
2. title_zh：无论原文什么语言，必须输出精炼、信息密度高的简体中文标题（去掉末尾媒体名）。
3. summary_zh：用 75~140 字简体中文写出核心摘要。必须提炼具体事实（模型名/代号、参数或跑分、具体产品或硬件形态、端侧/手机影响、高管姓名、融资金额或媒体的核心判断结论），严禁空话套话或复读标题。
4. companies：数组，严格从 {COMPANIES} 中选取（可多选，至少1个）。
5. categories：数组，严格从 {CATEGORIES} 中选取（可多选，1~2个）：
   - 模型变更：新模型发布、升级、开源权重、API定价/限流、基准评测对比
   - 产品动态：App/手机OS/硬件/智能眼镜集成AI、Agent、多模态玩法、用户体验实测
   - 公司组织变动：高管/核心研究员离职加盟、架构重组、团队合并、战略转向
   - 商业新闻：融资估值、收购并购、营收商业化、版权协议/诉讼、算力基建合作、监管政策
6. content_type：二选一："深度洞察" 或 "重要新闻"。
   - 知乎、虎嗅、36kr、智东西、APPSO、新智元、量子位、机器之心、极客公园、晚点LatePost 的深度拆解、评测复盘、商业分析、行业观察归为 "深度洞察"；
   - 官网一手发布、开源权重/仓库更新、产品/硬件曝光快讯、融资并购、人事变动报道归为 "重要新闻"。
7. source_tag：如果输入 publisher 是 "官网一手" 或 "开源一手"，必须原样保留！否则优先标准化为 ["知乎", "虎嗅", "36kr", "智东西", "APPSO", "新智元", "海外信源"] 之一；国内其他知名科技媒体（如 "量子位"、"机器之心"、"晚点LatePost"、"极客公园"）保留简短中文媒体名。

输出示例：
{{"results":[{{"idx":0,"relevant":true,"title_zh":"...","summary_zh":"...","companies":["Meta"],"categories":["模型变更","产品动态"],"content_type":"重要新闻","source_tag":"官网一手"}}]}}"""

    batches = [queue[i:i + STAGE2_BATCH_SIZE] for i in range(0, len(queue), STAGE2_BATCH_SIZE)]
    enriched_all = []

    def run_batch(batch_no: int, batch: list):
        payload = [
            {
                "idx": i,
                "title": item["raw_title"],
                "snippet": item["raw_summary"][:550],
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
                # 强制保住「官网一手」「开源一手」标签不被模型改写
                if orig["publisher"] in ("官网一手", "开源一手"):
                    src_final = orig["publisher"]
                else:
                    src_final = r.get("source_tag") or orig["publisher"]

                out.append({
                    "id": orig["id"],
                    "title": r.get("title_zh") or orig["raw_title"],
                    "summary": r.get("summary_zh") or orig["raw_summary"],
                    "url": orig["url"],
                    "companies": valid_companies,
                    "categories": valid_cats,
                    "content_type": "深度洞察" if r.get("content_type") == "深度洞察" else "重要新闻",
                    "source": src_final,
                    "published_at": orig["published_at"]
                })
        print(f"[STAGE 2] Batch {batch_no}/{len(batches)}: {len(batch)} -> enriched {len(out)}")
        return out

    with ThreadPoolExecutor(max_workers=LLM_WORKERS) as pool:
        futs = [pool.submit(run_batch, i + 1, b) for i, b in enumerate(batches)]
        for fut in as_completed(futs):
            enriched_all.extend(fut.result())

    return enriched_all



# ==================== 阶段三：同话题 / 同讨论点语义聚类与多源综合总结 ====================
def build_topic_clusters(client: OpenAI, model: str, items: list) -> list:
    """
    将近期情报按「同一事件 / 同一产品 / 同一讨论点」自动归类合并：
    - 相同事件的官网公告 + 快讯 + 知乎/虎嗅/36kr/新智元等洞察合并成 1 个专题卡片
    - 生成跨信源的综合总结 + 2~4 条核心讨论点（事实、观点、分歧或手机/行业影响）
    """
    if not items:
        return []

    # 仅对最近 60 天内最多 360 条核心情报执行 AI 话题聚类（成本极低，约 5~6 次并行请求）
    cluster_cutoff = datetime.now(timezone.utc) - timedelta(days=60)
    target_items = []
    for it in items:
        try:
            dt = date_parser.parse(it["published_at"])
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            if dt >= cluster_cutoff:
                target_items.append(it)
        except Exception:
            continue
    target_items = target_items[:360]
    if not target_items:
        return []

    # 按主公司分桶，再打包成每批 <= 55 条的聚类任务，确保同一家公司的同一事件一定落在同一批里
    by_comp = defaultdict(list)
    for it in target_items:
        comps = it.get("companies") or []
        key = comps[0] if len(comps) == 1 else "跨公司对比"
        by_comp[key].append(it)

    batches = []
    current_batch = []
    for key, group in by_comp.items():
        # 单家公司超过 60 条时按时间切段，避免超长
        for start in range(0, len(group), 55):
            chunk = group[start:start + 55]
            if current_batch and len(current_batch) + len(chunk) > 60:
                batches.append(current_batch)
                current_batch = []
            current_batch.extend(chunk)
    if current_batch:
        batches.append(current_batch)

    system_prompt = f"""你是服务于手机行业 GTM 团队的首席 AI 行业研究总监。
请对输入的一组中文 AI 情报进行【同事件 / 同讨论点语义聚类与综合总结】，严格返回 JSON：{{"clusters": [...]}}。

核心规则：
1. **合并同类项**：把讨论同一个发布事件、同一个模型/硬件代号、同一场人事/融资变动、或同一个行业争议话题的多条新闻和媒体洞察合并进同一个 cluster。
2. **保留独立重要事件**：如果某条情报是独立的重要动态、没有其他关联报道，也请单独成组（但尽量把强相关条目合并，避免碎片化）。
3. **topic_title**：精炼有信息量的中文话题主标题（14~28字），直接点出核心事件或讨论焦点。
4. **synthesis**：用 90~160 字写出融合多源视角的综合摘要（如果有官网一手+媒体解读，先说清事实再点出媒体共同判断或分歧）。
5. **key_points**：数组，提炼 2~3 条最干货的核心讨论点/要点（每条 20~45 字，具体到模型名、数据、产品变化、高管或对手机/端侧/竞争格局的启示）。
6. **item_ids**：数组，严格填入归属于该话题的原始条目 `id`（每个输入条目最多归入 1 个话题，尽量全覆盖）。
7. **topic_tag**：2~6字的话题标签，如 "新模型发布"、"端侧与硬件"、"高管变动"、"融资与并购"、"商业化博弈"、"开源生态"、"产品体验"。

输出示例：
{{
  "clusters": [
    {{
      "topic_title": "Meta 曝光 AI Agent 项目 Muse，并探索类手机智能硬件",
      "topic_tag": "端侧与硬件",
      "synthesis": "...",
      "key_points": ["...", "..."],
      "item_ids": ["abc123", "def456"]
    }}
  ]
}}"""

    item_by_id = {it["id"]: it for it in target_items}
    raw_clusters = []

    def run_cluster_batch(batch_no: int, batch: list):
        payload = [
            {
                "id": it["id"],
                "t": it["title"],
                "s": (it.get("summary") or "")[:140],
                "c": it.get("companies", []),
                "cat": it.get("categories", []),
                "src": it.get("source", ""),
                "type": it.get("content_type", ""),
                "dt": (it.get("published_at") or "")[:10]
            }
            for it in batch
        ]
        parsed = call_llm_json(client, model, system_prompt, payload, temperature=0.2)
        res = []
        if parsed:
            for c in parsed.get("clusters", []):
                valid_ids = [iid for iid in (c.get("item_ids") or []) if iid in item_by_id]
                if not valid_ids:
                    continue
                res.append({
                    "topic_title": (c.get("topic_title") or "").strip(),
                    "topic_tag": (c.get("topic_tag") or "核心动态").strip()[:10],
                    "synthesis": (c.get("synthesis") or "").strip(),
                    "key_points": [str(kp).strip() for kp in (c.get("key_points") or []) if str(kp).strip()][:4],
                    "item_ids": valid_ids
                })
        print(f"[STAGE 3] Cluster batch {batch_no}/{len(batches)}: {len(batch)} items -> {len(res)} topics")
        return res

    with ThreadPoolExecutor(max_workers=LLM_WORKERS) as pool:
        futs = [pool.submit(run_cluster_batch, i + 1, b) for i, b in enumerate(batches)]
        for fut in as_completed(futs):
            raw_clusters.extend(fut.result())

    # 整理最终聚类元数据（去重 item_id、聚合公司/维度/信源数/最新时间、计算热度）
    assigned_ids = set()
    final_clusters = []
    for cl in raw_clusters:
        unique_ids = []
        for iid in cl["item_ids"]:
            if iid not in assigned_ids and iid in item_by_id:
                assigned_ids.add(iid)
                unique_ids.append(iid)
        if not unique_ids:
            continue

        members = [item_by_id[iid] for iid in unique_ids]
        members.sort(key=lambda x: x["published_at"], reverse=True)
        latest_at = members[0]["published_at"]

        comps = []
        cats = []
        sources = []
        has_official = False
        has_insight = False
        for m in members:
            for c in m.get("companies", []):
                if c not in comps:
                    comps.append(c)
            for cat in m.get("categories", []):
                if cat not in cats:
                    cats.append(cat)
            src = m.get("source", "")
            if src and src not in sources:
                sources.append(src)
            if src == "官网一手":
                has_official = True
            if m.get("content_type") == "深度洞察":
                has_insight = True

        cid = "cl_" + hashlib.md5(("|".join(sorted(unique_ids))).encode("utf-8")).hexdigest()[:12]
        final_clusters.append({
            "id": cid,
            "topic_title": cl["topic_title"] or members[0]["title"],
            "topic_tag": cl["topic_tag"],
            "synthesis": cl["synthesis"] or members[0]["summary"],
            "key_points": cl["key_points"],
            "item_ids": [m["id"] for m in members],
            "companies": comps,
            "categories": cats,
            "sources": sources,
            "has_official": has_official,
            "has_insight": has_insight,
            "item_count": len(members),
            "latest_at": latest_at
        })

    # 按最新时间 + 覆盖条数排序（最新且多源讨论的排前面）
    final_clusters.sort(key=lambda x: (x["latest_at"][:10], x["item_count"], x["latest_at"]), reverse=True)
    return final_clusters


# ==================== 主流程 ====================
def main():
    api_key = os.environ.get("LLM_API_KEY", "").strip()
    base_url = os.environ.get("LLM_BASE_URL", "https://api.deepseek.com").strip()
    model = os.environ.get("LLM_MODEL", "deepseek-chat").strip()
    if not api_key:
        raise RuntimeError("Missing LLM_API_KEY!")

    client = OpenAI(api_key=api_key, base_url=base_url)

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

    # 准备所有 RSS 通道（官方RSS + 媒体全站RSS + 官网域名索引 + 媒体整站扫频）
    official_rss_tasks = [{**cfg, "source": "官网一手", "priority": 0, "bypass_stage1": True} for cfg in OFFICIAL_RSS_FEEDS]
    media_rss_tasks = [{**cfg, "priority": 2} for cfg in MEDIA_CHANNEL_RSS]
    gn_index_tasks = build_channel_index_feeds(lookback_days)
    all_rss = official_rss_tasks + media_rss_tasks + gn_index_tasks

    raw_pool = []
    failed_feeds = []

    # 1. 并行执行：RSS/索引拉取 + HuggingFace + GitHub + HackerNews + 官网网页直爬(AI读页)
    with ThreadPoolExecutor(max_workers=12) as pool:
        rss_futs = [pool.submit(fetch_single_rss, cfg, cutoff_dt) for cfg in all_rss]
        hf_fut = pool.submit(fetch_huggingface_releases, cutoff_dt)
        gh_fut = pool.submit(fetch_github_releases, cutoff_dt)
        hn_fut = pool.submit(fetch_hackernews_front, cutoff_dt)
        official_web_fut = pool.submit(crawl_official_web_pages, client, model, cutoff_dt)

        for fut in as_completed(rss_futs + [hf_fut, gh_fut, hn_fut]):
            name, items, err = fut.result()
            if err:
                failed_feeds.append(f"{name} ({err[:45]})")
            else:
                raw_pool.extend(items)
                if len(items) > 0:
                    print(f"[FETCH] {name}: {len(items)} items")

        official_web_items = official_web_fut.result()
        raw_pool.extend(official_web_items)

    print(f"[INFO] Total raw fetched: {len(raw_pool)} (Official web pages: {len(official_web_items)}) | Failed feeds: {len(failed_feeds)}")

    # 2. 按优先级排序后去重（官网一手优先保留，不被媒体二手转载顶掉）
    raw_pool.sort(key=lambda x: (x.get("priority", 2), -date_parser.parse(x["published_at"]).timestamp()))

    seen_ids = set(existing_ids)
    seen_raw_titles = set(existing_norm_titles)
    p0_official = []
    p1_opensource = []
    need_stage1 = []

    for item in raw_pool:
        nt = norm_title(item["raw_title"])
        if item["id"] in seen_ids or (nt and nt in seen_raw_titles):
            continue
        seen_ids.add(item["id"])
        if nt:
            seen_raw_titles.add(nt)

        prio = item.get("priority", 2)
        if prio == 0:
            p0_official.append(item)
        elif prio == 1:
            p1_opensource.append(item)
        else:
            need_stage1.append(item)

    # 3. 媒体全站扫频候选按信源均衡抽样进入 Stage 1 语义筛
    need_stage1 = round_robin_select(
        need_stage1,
        key_fn=lambda x: x.get("hint_company") or x.get("feed_name") or "general",
        limit=MAX_STAGE1_CANDIDATES
    )
    print(f"[INFO] Queue -> P0 Official: {len(p0_official)} | P1 OpenSource: {len(p1_opensource)} | Stage1 Media: {len(need_stage1)}")

    stage1_passed = stage1_semantic_filter(client, model, need_stage1) if need_stage1 else []

    # 4. 组装 Stage 2 队列：官网一手 100% 保送，开源一手保底，剩余配额按 13 家公司轮询均衡分配
    stage2_queue = list(p0_official)
    remaining_slots = max(0, MAX_STAGE2_ITEMS - len(stage2_queue))
    if remaining_slots > 0:
        os_picked = round_robin_select(
            p1_opensource,
            key_fn=lambda x: x.get("hint_company") or "general",
            limit=min(len(p1_opensource), max(40, remaining_slots // 4))
        )
        stage2_queue.extend(os_picked)

    remaining_slots = max(0, MAX_STAGE2_ITEMS - len(stage2_queue))
    if remaining_slots > 0 and stage1_passed:
        media_picked = round_robin_select(
            stage1_passed,
            key_fn=lambda x: x.get("stage1_company") or x.get("hint_company") or "general",
            limit=remaining_slots
        )
        stage2_queue.extend(media_picked)

    print(f"[INFO] Entering Stage 2 deep Chinese compilation: {len(stage2_queue)} items")
    new_enriched = stage2_enrich_all(client, model, stage2_queue) if stage2_queue else []

    # 5. 合并历史数据、官网一手去重优先、保留 90 天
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

    comp_counts = {c: 0 for c in COMPANIES}
    official_count = 0
    for it in final_items:
        if it.get("source") == "官网一手":
            official_count += 1
        for c in it.get("companies", []):
            if c in comp_counts:
                comp_counts[c] += 1
    print(f"[REPORT] Official items: {official_count} | Per company: {json.dumps(comp_counts, ensure_ascii=False)}")

    # 6. 阶段三：对全量近期情报执行同话题/同讨论点语义聚类与综合总结
    print(f"[INFO] Running Stage 3 topic clustering & synthesis across {len(final_items)} items...")
    topic_clusters = build_topic_clusters(client, model, final_items)
    print(f"[REPORT] Generated {len(topic_clusters)} synthesized topic clusters")

    os.makedirs(os.path.dirname(DATA_FILE), exist_ok=True)
    output = {
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "total": len(final_items),
        "cluster_total": len(topic_clusters),
        "channels_count": len(all_rss) + len(OFFICIAL_WEB_PAGES) + len(HF_ORGS) + len(GITHUB_ORGS) + 1,
        "clusters": topic_clusters,
        "items": final_items
    }
    with open(DATA_FILE, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print(f"[DONE] Added {len(new_enriched)} new items. Total saved: {len(final_items)}")


if __name__ == "__main__":
    main()
