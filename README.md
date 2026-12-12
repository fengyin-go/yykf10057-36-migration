# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 投递库升级与租约代次

领取资格保存在 `leases` 表，每次领取是一个新代次，同一投递同时最多一个有效代次。`deliveries` 上的 `worker` / `token` / `expires` / `done` 保留为旧客户端兼容镜像。

升级部署（旧库仍是写入方时）：

```sh
# 复制并迁移旧库；副本处于 copy 状态，不发放新租约
cd backend && .venv/bin/python -m app.migrate_dispatch \
  --source runtime/old-dispatch.sqlite3 --target runtime/dispatch.sqlite3 --cutover copy
# 服务重启后核对源台账里的编号，并按需要进入待确认期
.venv/bin/python -m app.migrate_dispatch \
  --target runtime/dispatch.sqlite3 --cutover confirm --confirmation-seconds 120 --verify D41
# 旧服务不再写入后正式启用新租约
.venv/bin/python -m app.migrate_dispatch --target runtime/dispatch.sqlite3 --cutover active
```

对应接口：`POST /api/dispatch/maintenance/migrate`（幂等迁移）、`POST /api/dispatch/maintenance/cutover`、`GET /api/dispatch/maintenance/status`、`GET /api/dispatch/receipts/{reference}`、`POST /api/dispatch/reconcile`、`GET /api/dispatch/jobs/{id}/leases`。

迁移规则：旧的已完成记录保留完成状态和送达凭据，不会回到待领；同一旧 token 重复迁移不会新增租约；已过期且未成功确认的旧领取可以重新派发，旧代次仍可回查；待确认期内旧 token 的签收优先落盘，不会因切换消失。

