# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 过期租约接办与救援接续

租约过期被他人接办时按**轮次（round）**保留完整历史，首次领取为第 1 轮，每次接办递增：

- `POST /api/dispatch/jobs/{id}/attestation`：归档到场事实。`到场证明` 可凭**历史轮次的旧 token** 交回（token 只校验原轮次身份，不恢复租约权利，因此不能再录入解救）；`现场核实` 必须由当前有效租约持有人提交。缺少到场时间的证明标记为`待核`，补全时间后升级为`已归档`。同一 `(事件, 轮次, 类型)` 重放幂等，不改变当前持有人与租约。
- `POST /api/dispatch/jobs/{id}/rescue`：登记解救，仅当前有效租约持有人可录入，过期凭据返回 409。
- `GET /api/dispatch/jobs/{id}/handoff`：接办视图，含当前持有人/轮次、资料是否充分（不足时 `can_proceed` 仍为真，可继续现场处置）、待核缺项与当前可补救人。
- `GET /api/dispatch/jobs/{id}/response-time`：响应时长取最早一次已归档实际到场，并注明来源轮次、班组与凭据类型。
- 证明按事件编号隔离，`event_ref` 与投递编号不一致时返回 409，同梯另一次救援的证明不会混入。
