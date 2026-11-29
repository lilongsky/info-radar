"""只读验证本机 Apple Mail（Envelope Index + .emlx）访问权限与解析状态。"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.collectors.apple_mail import (
    _classify_folders,
    _decode_folder,
    _open_envelope_index,
    find_mail_store,
    locate_emlx,
    parse_emlx_bytes,
)


def verify(mail_root: Path | None = None, *, include_junk: bool = True) -> dict:
    try:
        store = find_mail_store(mail_root)
    except PermissionError as error:
        raise PermissionError(
            "缺少完全磁盘访问权限：请在「系统设置 → 隐私与安全性 → 完全磁盘访问权限」中允许当前终端 / Python / launchd 读取邮件目录。"
        ) from error
    if store is None:
        raise FileNotFoundError("未找到 Apple Mail 存储目录（~/Library/Mail/V*/MailData/Envelope Index）")

    version, version_dir, index_path = store
    with _open_envelope_index(index_path) as conn:
        conn.row_factory = sqlite3.Row
        mailboxes = {
            int(row["ROWID"]): (str(row["url"] or ""), _decode_folder(str(row["url"] or "")))
            for row in conn.execute("SELECT ROWID, url FROM mailboxes")
        }
        has_labels = bool(
            conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='labels'").fetchone()
        )
        total_active = int(conn.execute("SELECT count(*) FROM messages WHERE deleted=0").fetchone()[0])
        recent = conn.execute(
            "SELECT ROWID, mailbox FROM messages WHERE deleted=0 ORDER BY ROWID DESC LIMIT 60"
        ).fetchall()
        labels_by_msg: dict[int, list[str]] = {}
        if has_labels and recent:
            ids = [int(row["ROWID"]) for row in recent]
            marks = ",".join("?" for _ in ids)
            for lbl in conn.execute(
                f"SELECT message_id, mailbox_id FROM labels WHERE message_id IN ({marks})",
                tuple(ids),
            ):
                mb = mailboxes.get(int(lbl["mailbox_id"]))
                if mb and mb[1]:
                    labels_by_msg.setdefault(int(lbl["message_id"]), []).append(mb[1])

        samples = []
        for row in recent:
            rowid = int(row["ROWID"])
            url, folder = mailboxes.get(int(row["mailbox"] or 0), ("", ""))
            eligible, in_junk, display_folder = _classify_folders(
                folder, labels_by_msg.get(rowid, []), include_junk=include_junk,
            )
            if not eligible:
                continue
            emlx = locate_emlx(version_dir, url, rowid)
            body_chars = 0
            header_count = 0
            if emlx is not None:
                subject, sender, body, extra = parse_emlx_bytes(emlx.read_bytes())
                body_chars = len(body)
                header_count = sum(1 for key in ("has_list_unsubscribe", "is_reply_or_thread", "precedence", "auto_submitted") if key in extra)
            samples.append({
                "rowid": rowid,
                "folder": display_folder,
                "in_junk": in_junk,
                "emlx_cached": emlx is not None,
                "body_chars": body_chars,
                "header_signals": header_count,
            })
            if len(samples) >= 3:
                break

    return {
        "version": version,
        "mailboxes": len(mailboxes),
        "total_active": total_active,
        "samples": samples,
    }


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--mail-root", type=Path, default=None, help="自定义 Apple Mail 目录（默认 ~/Library/Mail）")
    args = cli.parse_args()
    try:
        info = verify(args.mail_root)
    except Exception as error:
        sys.exit(f"Apple Mail 只读检查失败：{error}")
    print(f"Apple Mail ({info['version']}) 只读检查通过：共 {info['mailboxes']} 个邮箱文件夹，活跃邮件 {info['total_active']} 封。")
    for sample in info["samples"]:
        tag = "垃圾箱" if sample["in_junk"] else "收件箱"
        cached = f".emlx 已缓存（正文 {sample['body_chars']} 字符，头信号 {sample['header_signals']} 项）" if sample["emlx_cached"] else "仅索引摘要"
        print(f"  - ROWID {sample['rowid']} [{tag} · {sample['folder']}] {cached}")


if __name__ == "__main__":
    main()
