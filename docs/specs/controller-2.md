# 以暂停状态重开终态工作流

`POST /api/v1/runs/{run_id}/restart` 可选传入 `{"paused": true}`。未传仍直接续跑。仅终态 workflow 可选择暂停重开。
路由验证布尔值，RunAPI → RunCoordinator → RunStore.reopen 在同一次写入中落 paused 与 user 原因。
工厂在首次 decide 前读取暂停账面。终态图保留执行现场，可查状态、检查点和回退回执、回退节点或重载定义。只有显式 resume 后才继续派发。非法输入不改原记录，重试非终态请求返回冲突。
