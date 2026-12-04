"""Pytest 引导：将 ``src`` 布局加入 ``sys.path``。

仓库文档约定使用 ``PYTHONPATH=src`` 运行 unittest / pytest；本引导保证
在未设置该环境变量、也未执行可编辑安装时，直接在仓库根目录运行
``python -m pytest`` 同样可以导入 ``farm_machinery_rerank``。
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
