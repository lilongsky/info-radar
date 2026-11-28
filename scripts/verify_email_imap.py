"""按采集配置验证只读 IMAP，也支持原有的 IMAP_USER / IMAP_PASS 调用。"""
import argparse
import sys
from pathlib import Path

from imap_tools import MailBox

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.collectors.email_imap import account_credentials
from app.config import Settings


def verify(settings, account=None, connect=MailBox):
    if not account and (settings.get("IMAP_USER") or settings.get("IMAP_PASS")):
        specs = [{"id": "IMAP", "host": settings.get("IMAP_HOST", "imap.qq.com"),
                  "username": settings.get("IMAP_USER"), "password_env": "IMAP_PASS",
                  "folders": [settings.get("IMAP_FOLDER", "INBOX")]}]
    else:
        specs = settings.yaml("email_accounts.yaml").get("accounts", [])
        if account:
            specs = [spec for spec in specs if spec["id"] == account]
            if not specs:
                raise ValueError("config/email_accounts.yaml 中没有这个账号 ID")
    checked = 0
    for spec in specs:
        credentials = account_credentials(settings, spec)
        if not credentials:
            print(f"{spec['id']} 缺少真实邮箱或 {spec['password_env']}，已跳过")
            continue
        with connect(spec["host"], port=spec.get("port", 993), timeout=20).login(
            *credentials, initial_folder=None
        ) as mailbox:
            for folder in spec.get("folders", ["INBOX"]):
                mailbox.folder.set(folder, readonly=True)
                count = sum(1 for _ in mailbox.fetch(limit=5, reverse=True, mark_seen=False, headers_only=True))
                print(f"{spec['id']} 只读检查通过，抽查 {count} 封邮件头")
                checked += 1
    return checked


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--account", help="config/email_accounts.yaml 中的账号 ID")
    args = cli.parse_args()
    try:
        checked = verify(Settings.load(), args.account)
    except Exception as error:
        sys.exit(f"IMAP 验证失败（{type(error).__name__}），请核对账号 ID、登录及文件夹设置")
    if not checked:
        sys.exit("尚无可验证的邮箱，请在本机账号配置和 .env 填写登录信息")
