from __future__ import annotations

import argparse
import os
import plistlib
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from uuid import uuid4

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
NAME = "投喂到信息雷达"
ENDPOINT = "/api/ingest/shortcut"
URL_COERCION = {"Type": "WFCoercionVariableAggrandizement", "WFCoercionItemClass": "WFURLContentItem"}


def variable(name: str) -> dict:
    return {"Type": "Variable", "VariableName": name}


def attachment(reference: dict) -> dict:
    return {"WFSerializationType": "WFTextTokenAttachment", "Value": reference}


def token_text(value: str | dict) -> dict:
    parts = {"string": value} if isinstance(value, str) else {
        "string": "\ufffc", "attachmentsByRange": {"{0, 1}": value},
    }
    return {"WFSerializationType": "WFTextTokenString", "Value": parts}


def fields(**values: str | dict) -> dict:
    return {"WFSerializationType": "WFDictionaryFieldValue", "Value": {"WFDictionaryFieldValueItems": [
        {"WFItemType": 0, "WFKey": token_text(key), "WFValue": token_text(value)} for key, value in values.items()
    ]}}


def workflow(url: str, token: str) -> dict:
    actions = []

    def add(action: str, output: str = "", **parameters) -> dict:
        if output:
            parameters["UUID"] = str(uuid4()).upper()
        actions.append({"WFWorkflowActionIdentifier": f"is.workflow.actions.{action}",
                        "WFWorkflowActionParameters": parameters})
        return {"Type": "ActionOutput", "OutputName": output, "OutputUUID": parameters["UUID"]} if output else {}

    def append(name: str, reference: dict) -> None:
        add("appendvariable", WFVariableName=name, WFInput=attachment(reference))

    empty = add("list", "List", WFItems=[])
    for name in ("ImagesList", "URLsList", "TextsList", "TitlesList"):
        add("setvariable", WFVariableName=name, WFInput=attachment(empty))

    share, image, links = (str(uuid4()).upper() for _ in range(3))
    item = variable("Repeat Item")
    add("repeat.each", GroupingIdentifier=share, WFControlFlowMode=0, WFInput=attachment({"Type": "ExtensionInput"}))
    item_type = add("getitemtype", "Type", WFInput=attachment(item))
    is_image = add("text.match", "Matches", WFInput=attachment(item_type),
                   WFMatchTextPattern=r"(?i)^(Image|Photo(?: Media)?|图像|圖片|图片|影像|照片)$")
    add("conditional", GroupingIdentifier=image, WFControlFlowMode=0, WFCondition=100,
        WFInput={"Type": "Variable", "Variable": attachment(is_image)})
    jpeg = add("image.convert", "Converted Image", WFInput=attachment(item), WFImageFormat="JPEG",
               WFImageCompressionQuality=0.85, WFImagePreserveMetadata=False)
    encoded = add("base64encode", "Base64 Encoded", WFInput=attachment(jpeg), WFEncodeMode="Encode",
                  WFBase64LineBreakMode="None")
    append("ImagesList", encoded)
    add("conditional", GroupingIdentifier=image, WFControlFlowMode=1)

    url_item = {**item, "Aggrandizements": [URL_COERCION]}
    append("URLsList", add("gettext", "Text", WFTextActionText=token_text(url_item)))
    shared_text = add("gettext", "Text", WFTextActionText=token_text(item))
    append("TextsList", shared_text)
    detected = add("detect.link", "URLs", WFInput=attachment(shared_text))
    add("conditional", GroupingIdentifier=links, WFControlFlowMode=0, WFCondition=100,
        WFInput={"Type": "Variable", "Variable": attachment(detected)})
    append("URLsList", detected)
    add("conditional", GroupingIdentifier=links, WFControlFlowMode=2)
    append("TitlesList", add("getitemname", "Name", WFInput=attachment(item)))
    add("conditional", GroupingIdentifier=image, WFControlFlowMode=2)
    add("repeat.each", GroupingIdentifier=share, WFControlFlowMode=2)

    blank = add("gettext", "Text", WFTextActionText=token_text(""))

    def combine(name: str, target: str, separator: str = "") -> dict:
        group = str(uuid4()).upper()
        options = {"WFTextSeparator": "Custom", "WFTextCustomSeparator": separator} if separator else {
            "WFTextSeparator": "New Lines",
        }
        add("setvariable", WFVariableName=target, WFInput=attachment(blank))
        add("conditional", GroupingIdentifier=group, WFControlFlowMode=0, WFCondition=100,
            WFInput={"Type": "Variable", "Variable": attachment(variable(name))})
        combined = add("text.combine", "Combined Text", text=attachment(variable(name)), **options)
        add("setvariable", WFVariableName=target, WFInput=attachment(combined))
        add("conditional", GroupingIdentifier=group, WFControlFlowMode=2)
        return variable(target)

    payload = {
        "urls": combine("URLsList", "URLsText"),
        "text": combine("TextsList", "TextsText"),
        "title": combine("TitlesList", "TitlesText"),
        "images_b64": combine("ImagesList", "ImagesText", "<<<IMG>>>"),
    }
    payload["user_note"] = add("ask", "Provided Input", WFInputType="Text", WFAskActionDefaultAnswer="",
                               WFAskActionPrompt="可选批注（留空直接投喂）")
    response = add("downloadurl", "Contents of URL", WFURL=token_text(url), WFHTTPMethod="POST", WFHTTPBodyType="JSON",
                   WFHTTPHeaders=fields(Authorization=f"Bearer {token}"), WFJSONValues=fields(**payload))
    summary = add("getvalueforkey", "Dictionary Value", WFInput=attachment(response), WFDictionaryKey="summary")
    add("notification", WFNotificationActionTitle=NAME, WFNotificationActionBody=token_text(summary))
    return {
        "WFWorkflowName": NAME, "WFWorkflowActions": actions, "WFWorkflowTypes": ["ActionExtension"],
        "WFWorkflowHasShortcutInputVariables": True, "WFWorkflowMinimumClientVersion": 900,
        "WFWorkflowMinimumClientVersionString": "900", "WFWorkflowClientVersion": "4033.0.4.3",
        "WFWorkflowIcon": {"WFWorkflowIconStartColor": 463140863, "WFWorkflowIconGlyphNumber": 59511},
        "WFWorkflowInputContentItemClasses": ["WFImageContentItem", "WFURLContentItem", "WFSafariWebPageContentItem",
                                              "WFArticleContentItem", "WFStringContentItem", "WFRichTextContentItem"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="生成可从 iOS 分享菜单投喂信息雷达的快捷指令")
    parser.add_argument("--from-env", action="store_true", help="读取项目 .env 中的公开地址与投喂令牌")
    parser.add_argument("--url", help="信息雷达的 PUBLIC_BASE_URL")
    parser.add_argument("--token", help="投喂令牌")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sign", action="store_true", help="使用 macOS Shortcuts 签名")
    args = parser.parse_args()
    values = {**dotenv_values(ROOT / ".env"), **os.environ} if args.from_env else {}
    url = (args.url or values.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
    token = (args.token or values.get("INGEST_BEARER_TOKEN") or "").strip()
    target = urlsplit(url)
    if target.scheme not in {"http", "https"} or not target.hostname or target.query or target.fragment or not token:
        parser.error("请通过 --from-env 或 --url / --token 提供有效的服务地址与令牌")

    output = args.output.expanduser().resolve()
    if output.suffix != ".shortcut":
        parser.error("输出文件须使用 .shortcut 扩展名")
    if args.sign and output.is_relative_to(ROOT):
        parser.error("请将签名文件输出到仓库外")
    output.parent.mkdir(parents=True, exist_ok=True)
    endpoint = url if url.endswith(ENDPOINT) else url + ENDPOINT
    with TemporaryDirectory(prefix=".inforadar-shortcut-", dir=output.parent) as directory:
        unsigned = Path(directory) / "unsigned.shortcut"
        unsigned.write_bytes(plistlib.dumps(workflow(endpoint, token), fmt=plistlib.FMT_BINARY, sort_keys=False))
        artifact = unsigned
        if args.sign:
            artifact = Path(directory) / "signed.shortcut"
            result = subprocess.run(["/usr/bin/shortcuts", "sign", "--mode", "anyone", "--input", str(unsigned),
                                     "--output", str(artifact)], capture_output=True)
            if result.returncode or not artifact.is_file() or not artifact.stat().st_size:
                parser.exit(1, f"快捷指令签名失败（Shortcuts 退出码 {result.returncode}）\n")
        artifact.chmod(0o600)
        artifact.replace(output)
    print(f"已写入 {output}")


if __name__ == "__main__":
    main()
