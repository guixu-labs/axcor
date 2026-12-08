# CI

## 合并队列 CI 失败报告

默认分支上的 [`merge-queue-report`](../.github/workflows/merge-queue-report.yml) 在 `ci` 或 `live-llm` 完成后运行，仅报告 `merge_group` 的失败、超时或启动失败（`startup_failure`）。报告从 GitHub 队列分支 `gh-readonly-queue/<目标分支>/pr-<编号>-<SHA>` 取得关联 PR，并通过 API 核对目标分支。合并组可能包含排在该 PR 前面的变更，评论只描述本次合并组的检查结果。

报告按运行编号和尝试次数查询 job，在 PR 下贴出失败或超时的 job、失败步骤和日志入口。没有可列举的 job 时提供 workflow 运行链接。同一次尝试重复报告时复用原评论，重新运行 CI 产生的新尝试保留独立记录。评论只使用 GitHub API 返回的元数据，报告任务不检出或执行 PR 代码，也不登记为必需检查。成功、取消及没有产生失败运行的出队不会触发报告。
