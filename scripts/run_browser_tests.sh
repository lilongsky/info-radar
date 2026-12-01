#!/usr/bin/env bash
# 浏览器端到端测试（Playwright + Chromium），本地与 CI 共用同一条命令：
#
#   scripts/run_browser_tests.sh                  # 安装/更新 Playwright Chromium 后运行全部浏览器用例
#   scripts/run_browser_tests.sh -k memory --headed   # 其余参数原样传给 pytest
#
# CI 环境（设置了 CI 变量）会附带安装 Chromium 的系统依赖。
# 无法下载 Chromium 但本机已装 Chrome 时：
#   RADAR_SKIP_BROWSER_INSTALL=1 scripts/run_browser_tests.sh --browser-channel chrome
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ "${RADAR_SKIP_BROWSER_INSTALL:-}" != "1" ]]; then
  if [[ -n "${CI:-}" ]]; then
    uv run playwright install --with-deps chromium
  else
    uv run playwright install chromium
  fi
fi

exec uv run pytest -m browser tests/browser "$@"
