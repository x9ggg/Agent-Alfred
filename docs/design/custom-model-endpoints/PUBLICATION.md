# 通用自定义模型端点 r1：规格发布记录

日期：2026-10-25（Asia/Shanghai）。用户在冻结需求 r1 后显式调用 `to-spec`，授权将实施规格发布到项目 Issue tracker。

- 已发布：[实现：通用自定义模型端点管理与两种协议接入 #151](https://github.com/nineofoursyrup/Agent-Alfred/issues/151)。
- 创建时间：2026-10-25 20:53:57 +08:00。
- 读回状态：`OPEN`，标签 `ready-for-agent`，未指派执行者。
- 规格身份：`CUSTOM-MODEL-ENDPOINTS-SPEC-r1`；本地副本为 [SPEC.md](SPEC.md)。
- 本地与远端正文逐字一致，UTF-8 SHA-256：`88bc504a00cf0f33af31b9d60051429c30cb2967bb4022cb5bba59e9b4f9f88d`。
- 核对源码基线：远端 main `6ce7ee4eeba724d1f8bc72dccdf8d03419eebc17`。

已完成冻结范围对照、现有接口与验证接缝核对、七段规格模板检查、文档本地链接与空白检查，以及远端正文、标签、状态读回。自定义端点与 ADR-0030 的覆盖失效差异已明确限定范围，并同步到 ADR-0050。

本轮为文档与 Issue 交付，没有执行产品测试、真实模型请求、Git 提交、推送或合并；既有用户改动及本地 `.env` 均未在本轮改写。规格就绪不表示产品已实现或任何服务已通过线上验证。

## 子票发布

用户随后调用 `to-tickets` 并确认 7 票拆分。已发布 #152–#158，作为 #151 的 7 张原生子票，标记 ready-for-agent；7 条原生阻塞边均已读回验证。所有子票正文与本地发布副本逐字一致，状态 OPEN，未指派；父票标题、正文、状态、标签和 assignees 保持原样。

核对完成时间：2026-10-25 21:50:10 +08:00。实际票号与依赖见[拆票索引](TICKETS.md)，逐票数据库 ID、正文摘要及验证结果见 [TICKETS.json](TICKETS.json)。

已按用户请求准备 [implement-spec 执行 prompt](IMPLEMENT-SPEC-PROMPT.md)。本轮尚未启动实现、本地提交或合并；prompt 中的执行授权由用户提交到执行会话时生效。
