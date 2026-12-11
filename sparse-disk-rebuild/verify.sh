#!/usr/bin/env bash
# 一条命令跑完“224 MiB HEAD 清单 · 合法/末字节损坏”两种输入对照。
# 用法：./verify.sh   （等价于 npm run verify；缺少依赖时先 npm install）
set -euo pipefail

cd "$(dirname "$0")"

if [ ! -d node_modules ]; then
  npm install --no-audit --no-fund
fi

exec npm run verify
