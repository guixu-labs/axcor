# 按本次尝试绑定验收结论

Agent 验收在节点 `acceptance` 中显式选择 `verdict_format: json`。缺省 `text` 沿用旧判定。脚本验收仍查退出码。

GraphDriver._spawn_verifier 在业务验收条件后附一份回执模板，绑定 graph_id、generation、node_id 和 attempt。验收会话最后一条回复提交 `{"schema":"workflow-controller/verdict@1", "graph_id":"g","generation":0,"node_id":"n","attempt":1,"verdict":"pass","reason":"产物测试通过"}`。
GraphDriver._judge_verify 严格核对身份、结论与理由。日志中的 PASS 或 FAIL:0 不参与判定。格式不合法最多续接三次原验收会话，按同一绑定在快照中记账。只请求订正输出，明确的 fail 和补正耗尽交现有失败策略处理。补正不消耗执行重试次数。正常 pass 仍经工作区集成，写入节点历史。
