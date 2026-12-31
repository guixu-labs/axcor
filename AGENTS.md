# 仓库约定

## 规则

- main code（各包 `src/`）禁止用 `getattr`/`setattr`/`hasattr`/`delattr` 的字符串成员名形态访问受保护成员；外部访问受保护成员须在所属类提供公有成员函数或 `@property`。该字符串形态仅限测试与 `examples/`。门禁：`tests/architecture/test_protected_member_escape.py`（棘轮冻结既有清单，只减不增）
- 所有发行包共享 `workflow_controller` PEP 420 命名空间：`workflow_controller/`、`workflow_controller/plugins/` 不携带 `__init__.py`，包内子目录的 `__init__.py` 随包维护
- 修改代码前先修改设计文档；修改或生成文档前，先阅读目标目录或项目相关的 `README.md`
- 内核测试住 `packages/kernel/kernel_tests/`（包名与仓根 `tests/` 错开），插件测试随插件包，跨包架构门禁与共享测试基建住仓根 `tests/`
- 注释是代码的补充，只有代码不能自表达的信息才需要注释；计划后续移除的过渡代码，其注释必须包含「删除」并说明何时可删
- 新增类或函数应有单行简洁注释
- 测试只保留必要用例；命名须易读，不限于单词；删除无用与冗余代码

## Git 提交信息与 PR 标题

Git 提交信息的首行和 PR 标题统一使用 `type: subject`，需要说明影响范围时使用 `type(scope): subject`。`type` 使用下表中的小写类型，英文冒号后加一个空格，`subject` 简洁描述变更。提交类型按该次提交的主要目的选择，PR 类型按整个 PR 的主要目的选择；仅代码格式调整归 `style`，文档内容修改归 `docs`。

| 类型 | 适用场景 | 示例 |
| --- | --- | --- |
| `feat` | 新增功能 | `feat: 增加用户注册功能` |
| `fix` | 修复缺陷 | `fix: 修复登录页面崩溃的问题` |
| `docs` | 仅修改文档 | `docs: 更新 README 文件` |
| `style` | 调整格式、标点或空白等，且不改变代码行为 | `style: 删除多余的空行` |
| `refactor` | 调整代码结构，保持现有功能与行为 | `refactor: 重构用户验证逻辑` |
| `perf` | 改善运行性能或资源使用 | `perf: 优化图片加载速度` |
| `test` | 新增或修改测试 | `test: 增加用户模块的单元测试` |
| `chore` | 日常仓库维护、辅助工具或构建辅助脚本调整 | `chore: 清理过期的本地开发脚本` |
| `build` | 修改构建系统或外部依赖 | `build: 将 Webpack 升级到 5.x` |
| `ci` | 修改持续集成配置或脚本 | `ci: 修改 GitHub Actions 配置` |
| `revert` | 回滚既有提交 | `revert: 回滚 feat: 增加用户注册功能` |

带范围的示例为 `fix(kernel): 修复会话恢复失败`。

- git commit 信息不携带 Co-Authored-By 等 agent 协作信息

## 跨模块重构评审

适用于变更模块间接口、依赖方向或执行生命周期的重构。

- **实现前**在设计文档中明确本次范围，用一条真实调用链说明调用方、输入输出和职责归属，注明新增、迁移或保留的公开入口及用途。明确启动、恢复、执行各阶段的检查时机，并列出读写同一状态的入口和需要覆盖的状态转换。
- **提交前**从调用方核对命名与接口可见性，检查 diff 是否只包含必要改动。以最新目标分支为基线验证最终候选提交，覆盖共用状态的入口及成功、失败、取消和重试时的状态更新顺序。在 PR 描述中记录实际检查结果和未验证项。

## 质量门禁

```bash
uv sync
uv run ruff format --check . && uv run ruff check .
uv run lint-imports --no-cache
uv run codespell $(git ls-files '*.md')
uv run pytest -q
uv build --package <包名>   # 各发行包可独立构建
```

`uv run pytest -q` 默认按 CPU 数并行；调试单个用例或需要即时看到打印时加 `-n 0` 改为串行。
