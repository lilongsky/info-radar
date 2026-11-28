import base64, json, re, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.config import Settings

settings = Settings.load()
API_BASE = settings.get("MAGPIE_BASE_URL").rstrip("/")
API_KEY = settings.get("MAGPIE_API_KEY").strip()
ANALYZE_MODEL = settings.get("LLM_MODEL_ANALYZE", "deepseek-v4.1-flash")
VISION_MODEL = settings.get("LLM_MODEL_VISION", ANALYZE_MODEL)

if not API_BASE:
    raise SystemExit("ERROR: MAGPIE_BASE_URL 未配置（请检查 .env 或环境变量）")

# 经 zlib 与 CRC 严格校验的 32x32 纯红色 PNG 样图
SAMPLE_RED_PNG_B64 = (
    "iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAIAAAD8GO2jAAAAKklEQVR4nGO4IydHU8QwasGo"
    "BaMWjFowasGoBaMWjFowasGoBaMWDBULAJI2YD1ZaHIvAAAAAElFTkSuQmCC"
)
headers = {"Authorization": f"Bearer {API_KEY}"} if API_KEY else {}

with settings.http(API_BASE, timeout=60) as client:
    # 测试 1：思考链（Thinking ON）、结束状态、非空内容与预期 JSON 结构严格断言
    r1 = client.post(
        f"{API_BASE}/chat/completions",
        headers=headers,
        json={
            "model": ANALYZE_MODEL,
            "messages": [
                {"role": "system", "content": "你是信息雷达分析助手，请只输出合法 JSON，不要附加其他解释。"},
                {"role": "user", "content": '请判断：苹果发布新款 Mac mini 是否属于硬件新闻？只输出 JSON: {"is_hardware": true}'},
            ],
            "thinking": {"type": "enabled"},
            "max_tokens": 4096,
        },
    )
    r1.raise_for_status()
    c1 = r1.json()["choices"][0]
    m1 = c1["message"]
    reasoning1 = (m1.get("reasoning_content") or "").strip()
    content1 = (m1.get("content") or "").strip()
    print("[测试1 Thinking ON] finish_reason:", c1.get("finish_reason"),
          "| has_reasoning:", bool(reasoning1),
          "| content:", content1)
    assert c1.get("finish_reason") == "stop", f"非正常结束 finish_reason={c1.get('finish_reason')}"
    assert reasoning1, "Thinking ON 未返回 reasoning_content"
    assert content1, "Thinking ON 返回空 content"
    json_match = re.search(r"\{.*\}", content1, re.S)
    assert json_match, f"Thinking ON 输出未包含 JSON: {content1}"
    parsed1 = json.loads(json_match.group(0))
    assert parsed1.get("is_hardware") is True, f"Thinking ON JSON 预期 is_hardware=true，实际: {parsed1}"

    # 测试 2（必跑）：内置有效纯红 PNG 样图识别与结果断言（即使传入自定义截图也不跳过）
    r2 = client.post(
        f"{API_BASE}/chat/completions",
        headers=headers,
        json={
            "model": VISION_MODEL,
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "请一句话描述你在这张图里看到了什么颜色？"},
                    {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{SAMPLE_RED_PNG_B64}"}},
                ],
            }],
            "thinking": {"type": "disabled"},
            "max_tokens": 512,
        },
    )
    r2.raise_for_status()
    vision_ans = (r2.json()["choices"][0]["message"].get("content") or "").strip()
    print("[测试2 内置红色样图] content:", vision_ans)
    assert vision_ans, "图片理解返回空 content"
    assert ("红" in vision_ans or "red" in vision_ans.lower()), (
        f"内置纯红测试图未被正确识别为红色，请检查 Magpie 视觉路由: {vision_ans}"
    )

    # 测试 3（可选扩展）：额外验证自定义真实截图
    if len(sys.argv) > 1:
        custom_b64 = base64.b64encode(Path(sys.argv[1]).read_bytes()).decode()
        r3 = client.post(
            f"{API_BASE}/chat/completions",
            headers=headers,
            json={
                "model": VISION_MODEL,
                "messages": [{
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "请简要提取这张截图里的核心文字或画面内容。"},
                        {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{custom_b64}"}},
                    ],
                }],
                "thinking": {"type": "disabled"},
                "max_tokens": 512,
            },
        )
        r3.raise_for_status()
        custom_ans = (r3.json()["choices"][0]["message"].get("content") or "").strip()
        print("[测试3 自定义截图] content:", custom_ans)
        assert custom_ans, "自定义截图返回空 content"
