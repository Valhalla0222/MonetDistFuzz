# MonetDistFuzz

《MonetDB 分布式查询测试与覆盖率评估》的配套代码和实验数据。SQLsmith 基线使用单节点。随机组和反馈引导组均在一台 Windows 主机上运行一个协调节点和两个分片节点。

**引导组共覆盖 73,704 行，较 SQLsmith 多 14,841 行，较随机组多 10,093 行。** 三组各运行 120 秒，每 30 秒记录一次，随机种子为 2026。下表对应报告表 5，数字来自同一轮对照实验。

## 实验记录

| 组别与数据 | 成功计数 / 查询计数 | 行覆盖 | 分支覆盖 | 函数覆盖 | 分布式相关行覆盖 |
| --- | ---: | ---: | ---: | ---: | ---: |
| [SQLsmith](results/baseline_sqlsmith_results.json) | 648 / 2,425 | 29.50% | 10.65% | 35.68% | 14.97% |
| [随机组](results/ablation_random_results.json) | 3,219 / 3,289 | 31.88% | 11.44% | 38.51% | 25.51% |
| [引导组](results/guided_results.json) | 2,084 / 2,183 | 36.94% | 13.39% | 44.52% | 25.74% |

全局分母为 199,529 行、411,235 个分支和 9,709 个函数。分布式相关代码单独统计，分母为 5,677 行。引导组相对随机组的全局行覆盖率上升 5.06 个百分点，分布式相关代码只多覆盖 13 行。两项指标反映的范围不同。

![三组实验的全局与分布式相关代码行覆盖率随时间变化](results/charts/coverage_over_time.png)

[整体指标](results/charts/overall_metrics_comparison.png) · [子系统覆盖率](results/charts/subsystem_coverage_comparison.png) · [调度统计](results/charts/ucb1_arm_diagnostics.png)

## 离线核对

从仓库根目录运行以下命令。检查脚本只使用 Python 标准库，无需数据库或网络。

```powershell
python scripts/check_results.py
```

脚本核对覆盖率分母、各检查点、子系统合计和最终摘要，并计算行覆盖差额。引导组存在 8 次查询的计数差额，校验时会提示该差额。参见[报告图表与原始字段对照](docs/RESULTS.md)。

离线校验的单元测试同样只依赖 Python 标准库。

```powershell
python -m unittest discover -s tests -v
```

## 上游反馈

以下为报告第 8 节对应的 GitHub Issue。报告成稿时三项均已提交，待维护者确认。后续状态以各讨论页为准。

| 报告位置 | 观测结果 | MonetDB Issue |
| --- | --- | --- |
| 8.1、图 3 | 本地与远程查询返回的记录不同 | [#8287](https://github.com/MonetDB/MonetDB/issues/8287) |
| 8.2、图 4 | 统计信息收集过程中客户端等待超时 | [#8288](https://github.com/MonetDB/MonetDB/issues/8288) |
| 8.3、图 5 | 远程参数化查询执行失败 | [#8289](https://github.com/MonetDB/MonetDB/issues/8289) |

## 文件与环境

- [monetdistfuzz/](monetdistfuzz/) 保存小组原有 Python 源码。[cluster.py](monetdistfuzz/cluster.py) 对应节点布局，[coverage.py](monetdistfuzz/coverage.py) 定义统计口径，[baseline_sqlsmith.py](monetdistfuzz/baseline_sqlsmith.py) 和 [engine.py](monetdistfuzz/engine.py) 分别对应单节点和三节点实验。
- [scripts/](scripts/) 保存原项目的构建和绘图脚本，以及离线检查脚本。绘图依赖 matplotlib 和 NumPy，重新绘图会覆盖同名图片。
- [requirements.txt](requirements.txt) 列出直接依赖。原实验未附 Python 包版本锁定文件。
- [results/](results/) 保存三组统计摘要和四张原图。单独的故障样例、日志与开发者沟通草稿不随仓库提交。

原实验使用 Windows 64 位、MSYS2 POSIX 工具链、GCC 16.2.0、CMake 4.5.1、Ninja 和 gcov。源码仍采用 MSYS2 默认安装位置 `C:\msys64`，构建脚本从自身位置确定仓库根目录。实验包含本地测试库的默认账号配置，仅适用于隔离的测试环境。

第三方源码未随仓库分发。需要对照原构建时，可从 [MonetDB 对应提交](https://github.com/MonetDB/MonetDB/tree/5811859995fee1efecf9c6fcdcc1958a6e8ceee2) 获取源代码，放在 `third_party/MonetDB/`。原实验所用 [SQLsmith](https://github.com/anse1/sqlsmith) 的提交号未能从本地副本确认，宜使用组员保存的源码快照，放在 `third_party/sqlsmith/`。

本仓库整理时只核对已有数据和文件，未在新机器上重新编译数据库或重跑实验。
