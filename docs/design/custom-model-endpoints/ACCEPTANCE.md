# 通用自定义模型端点：实现与验收入口

冻结合同为 [SPEC](SPEC.md)，发布票据保留在 [tickets/published](tickets/published)。
用户操作见 [使用说明](../../custom-model-endpoints.md)。本轮授权仅本地提交与集成，
不包含远端推送、PR、Issue 修改、main 合并或发布。

原产品基线为 `6ce7ee4eeba724d1f8bc72dccdf8d03419eebc17`。最终候选及 tree、逐票
实现／集成身份、独立 Standards／Spec 评审、每条门禁命令的源码和输入身份、退出码、
网络违规计数、构建 artifact SHA 与视觉图片，统一固定在本地外部证据根：

`/Users/nineofour/.codex/task-evidence/custom-model-endpoints-20261025/`

入口为 `TASK-STATE.json`、`ACCEPTANCE-PLAN.md`、`ticket-158/report.md` 和
`merges/issue-*.json`。命令原始记录在 `commands/<ID>.json/.log`。该外部索引承担最终
候选身份，避免把尚未产生的自身提交 SHA 写入源码。未运行和失败记录不会改写为通过。

| 需求与公共接缝 | 行为证据入口 |
| --- | --- |
| 统一解析、冻结主／辅助配置、捕获与准入、accepted 原子来源、旧 Run unknown | `test_endpoint_bindings.py`、`test_schema_v20.py`、`endpoint-bindings.spec.js` |
| schema 1→2、原子保存、双冲突、写盘不确定 fence、幂等创建和秘密保护 | `test_custom_endpoint_creation.py`、既有 ModelSettingsStore 测试、`endpoint-create.spec.js` |
| 两协议、none／环境认证、手动钉选、实际 SDK 与受控 socket／TLS 边界 | `test_custom_endpoint_models.py`、`test_custom_endpoint_transport.py`、`manual-models.spec.js` |
| 编辑／环境重读、受影响准入隔离、代次与支持覆盖、saved/not_applied 恢复 | `test_custom_endpoint_update.py`、`endpoint-edit.spec.js` |
| 标准目录、完整分页、截止／大小限制、地址认证、失败保留、在途 edit/disable/reread/delete、同名重建、双清理 owner 恢复 | `test_custom_catalog.py`、`custom-catalog-runtime.spec.js` |
| 原子引用阻挡、墓碑／回执、同名重建、固定账目和历史保全 | `test_custom_endpoint_deletion.py`、`endpoint-delete.spec.js` |
| 同一状态从旧 schema／Run 升级，经创建、手动、主／辅助、真实 CLI 与 Dashboard、目录、编辑／重读、解除引用、删除、重启读历史 | `custom-model-runtime.spec.js`（真实 Host、HTTP／SSE；模型和目录离线注入） |

上述 Python 文件位于 `src/agent_alfred/evals/deterministic/`，浏览器文件位于
`tests/browser/`；精确命令与结果以外部报告为准，不将重叠子集数相加。

运行门禁经 `run-isolated.py` 清继承凭据、临时 HOME／状态和独立浏览器端口，使用
OS 回环限制和 Python DNS／TCP guard；即使产品捕获异常，非零禁止尝试仍使 runner
失败。依赖准备单列。旧共享目录夹具曾存在可达真实 builtin URL 的隔离缺口，早期
物理外呼是否发生不可追溯；更正见 `NETWORK-ISOLATION.md` 与
`network-isolation-audit.md`。最终门禁独立记录当前零违规证据，不能反推早期零外呼。

验收仅证明离线工程行为，不使用日用 `.env`、日用状态或真实密钥，不执行真实 provider、
付费、内网或 metadata 探测。四视口临时图片和键盘观察仅覆盖新增表单、错误、引用删除
与目录控件，不替代十页视觉、真实 IME 或浏览器缩放等其他专项验收。
