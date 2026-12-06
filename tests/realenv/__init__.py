"""真实环境 / 模拟层双目标对比套件。

    python -m tests.realenv.run_compare                    # 依次跑 sim、real 并出差异矩阵
    python -m tests.realenv.run_compare --targets real
    python -m tests.realenv.run_compare --json realenv/compare.json

无真实容器时 ``real`` 一侧的用例会整体 skip，对比矩阵会显式标注。
"""
