# 发布流程

本文说明 axcor 的自动发布机制与版本策略，对应 `.github/workflows/release.yml`。

## 触发方式

发布由推送到 `main` 或维护分支 `X.Y.x` 触发，不再由手动推送的 `v*` 标签触发：

- 推送命中 `main` 或 `[0-9]+.[0-9]+.x` 分支时运行 `version` job。
- `version` job 比较本次推送前后的根 `pyproject.toml`；只有版本发生变化才推导标签，并在同一次运行内继续 `ci` → `build` → `publish`。
- 手动 `git push` 一个 `v*` 标签不会触发任何发布。该结论仅对指向本工作流变更**之后**提交的标签成立：指向变更之前提交的 `v*` 标签仍会命中旧版（`tags` 触发的）release.yml 并可能发布 release。

## 统一版本与发布步骤

根 `pyproject.toml` 的版本是 axcor 的发布版本，用于生成 Git 标签 `vX.Y.Z`。内核 `packages/kernel/pyproject.toml` 使用相同的版本，使标签、内核发行包和 `workflow-controller --version` 对应同一次发布。CLI 从安装环境中的内核发行包元数据读取版本。插件和 hookserver 仍使用各自的包版本。

将下面的 `X.Y.Z` 替换为本次发布版本。从仓库根目录运行：

```bash
uv version X.Y.Z --frozen
uv version X.Y.Z --package workflow-controller-kernel --frozen
uv lock
```

在同一次提交中更新两个 `pyproject.toml` 与 `uv.lock`。PR CI 校验内核与根项目版本一致，并用 `uv sync --locked` 校验锁文件。发布工作流在根项目或内核配置发生变化时检查版本一致性，仅在根项目版本变化时继续；推送标签前还会用 `uv lock --check` 验证锁文件。

## 版本策略与标签约束

- 发布标签固定为 `vX.Y.Z`，其中 `X.Y.Z` 是根 `pyproject.toml` 的版本；该标签必须未被其他提交占用。
- 版本号应单调递增，由发版人选定。工作流校验标签格式、发布分支及标签对应的提交。同一版本重复出现时，`version` job 校验已有标签是否指向本次提交：指向同一提交则复用，指向其他提交则 fail loud（`发布标签 vX.Y.Z 已指向其他提交`）。
- **回滚一律通过把版本向前移动完成**（例如发布 `0.3.0` 后要回滚，提交一个 bump 到 `0.3.1` 的修复），而不是 revert 版本 bump 提交：revert 会把根版本改回已发布过的值，`version` job 判定版本变化后会在标签占用校验处 fail loud，main 流水线变红。
- 统一版本从 `1.0.1` 开始，承接历史发布标签 `v0.5.0` 与内核版本 `1.0.0`。
- `main` 上发布保留 Latest 标记；维护分支 `X.Y.x` 上发布标记 `--latest=false`。同一分支同时最多运行一条发布流水线，避免并行争用 Latest 标记。
- 跨分支同时 bump 到同一版本号时存在已知竞态：不同分支的 `concurrency` 组互不影响、可并行，两个分支在不同提交上 bump 出同一 `vX.Y.Z` 且预检时都未见到标签时，后到者 push 标签会被 git 以 `rejected` 拒绝，报错形态是 git 原生错误而非工作流自己的「已指向其他提交」文案。行为与策略一致（版本冲突 fail loud），属已知特性。

## 同一分支的发布排队

工作流按分支设置 `queue: max`。每个分支最多有一条运行中和 100 条等待中的运行。队列有空位时，后续的普通推送也会排队，已经等待的版本 bump 会继续等待执行。GitHub 按运行进入并发队列的时间排序，推送顺序可能与入队顺序不同，Latest 标记仍可能受实际发布顺序影响。

队列满时，新运行会被取消。每次运行只比较对应推送的前后版本，因此后续普通推送不会补发被取消的 bump。若发现 bump 对应的运行被取消且该版本尚未发布，等队列恢复后在原推送对应的运行上重跑，以保留原来的版本比较范围。参见 [GitHub Actions 并发队列说明](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency)。

## 新建维护分支的首次推送

`version` job 在分支创建推送（`github.event.created`，此时 `github.event.before` 为全零 SHA）上跳过，因为无法对创建推送做前后 diff。因此新建维护分支必须分两步：

1. 先推送分支本身（例如 `git push -u origin 1.2.x`，不含版本 bump）。
2. 再单独推送同步更新根项目、内核版本和锁文件的提交。

若把「建分支」和「bump 版本」放在同一次 push 里，创建推送会被跳过，而后续推送的 diff 范围从创建后的 head 开始，该次 bump 永远不会被发布（流水线只显示 skipped、不报错）。

## CI 失败后的恢复方式

标签在版本和锁文件预检通过后推送，随后执行 `ci` → `build` → `publish`。若 bump 提交有确定性失败，重跑原 run 会重复失败；随后仅修复失败原因也不会触发发布，因为根项目版本没有变化。恢复方式：

- **继续向前 bump**：在修复提交中把根版本再向前移动（例如 `v0.3.0` 失败后修复并 bump 到 `0.3.1`），新提交会触发完整流水线并发布新版本；失败留下的旧标签 `v0.3.0` 不会自动消失，若确需复用该版本号须带外删除或移动标签。
- 经 PR 合入的 bump 有 PR CI 拦截，正常不会出现该场景；此问题主要影响维护分支「两步直推」这类绕过 PR CI 的流程。

## 已存在的 Release 与草稿

`publish` 先查询同名 release：

- 已发布（`isDraft == false`）：校验附件，缺失的附件用 `gh release upload` 补传（幂等，不破坏已发布的 release）；全部齐全则直接成功（幂等重跑）。
- 草稿（`isDraft == true`）：删除该草稿后重新创建并上传附件，避免 `gh release create` 返回 422 already_exists；删除草稿不会删除已推送的标签。
- 不存在：正常创建。

`dist/` 内若无任何发行包时脚本直接失败，避免创建空 release。
