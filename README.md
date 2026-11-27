# 听席 · 小剧场助听座区复测

柳岸社区小剧场由两名音响员和一名轮值审核员维护临时布置的助听环路。每次移动折叠席，工作人员要复测四个频段和背景噪声，给现场登记点提供本场可分配座区。过去按频段均值判断，易盖住单一弱频段，且旧布置的表会混入新场。

这个纯后端服务记录布局、座区和实测读数，用后台任务比较当次布置的参考扫频与各座区现场数据。管理员可以签发带读数快照的座区清单。变更布置或补录读数后，旧签发仍可追查，现场分配接口会要求重新测量和签发。

## 运行

```sh
cp .env.example .env
docker compose up --build --wait
curl http://127.0.0.1:18363/health
curl http://127.0.0.1:18363/openapi.json
docker compose exec backend python -m scripts.seed_demo
```

网关 18363，FastAPI 19363，PostgreSQL 17863，均只绑定本地接口。Redis 提供后台心跳。开发可用 Python 3.11 在 `backend` 安装 `requirements.txt`，配置项目名 `PROJECT_ID`、`DATABASE_URL`、`REDIS_URL` 和至少 32 字符的 `JWT_SECRET`，运行 `uvicorn main:app` 与 `python -m core.queue_worker`。用非演示环境时设置自己的密钥和数据库密码，正式账号可先通过同一 PostgreSQL 迁移后的用户表配置，关闭 `SEED_DEMO`。

| 账号 | 演示密码 | 动作 |
|---|---|---|
| admin | admin-hexin-demo | 布置、座区登记、签发、审计 |
| operator | operator-hexin-demo | 录入扫频和现场测次、提交后台画像 |
| viewer | viewer-hexin-demo | 查当前布局、画像、签发状态和现行分配名单 |

先在 `POST /auth/login` 带用户名和密码取得 bearer token。用种子房间 `willow` 读取 `GET /auditoriums/willow`，在 `POST /auditoriums/willow/profiles` 提交 `{"revision":1}`。等 `GET /jobs/{id}` 完成，确认 `front` 可以分配而 `wing` 需要复测。管理员签发通过区，值班人员调用 `GET /auditoriums/willow/releases/{id}/allocation` 领取名单。后台结果、拒绝原因和签发历史均保留。

## 算法和目录

`backend/domain` 包含布置、读数、频段画像和签发模块。`backend/migrations` 用 PostgreSQL 验证外键、版次和测量范围。`backend/core` 提供 FastAPI 认证、角色依赖、请求审计和数据库任务队列，`gateway` 提供 Nginx 代理。

- 按当前布置取至少 8 条分散的参考扫频及各区最新实测。四个频段各以中位数和四分位距归一，再保留 2 个主成分。
- 比较标准化输入与重建向量的均方根误差。参考残差 P95 加 0.35 为演示阈值。弱频段和高背景噪声另行记录，联合作为复测证据。
- 布置改版、补录测次、样本不足和没有测次均以可检查的 4xx 或后台失败表达。种子采用可复现随机数。
- 角色取值由 `001_core.sql` 和路由权限依赖定义，读数类型见 `011_loop_readings.sql` 和 `reading_input.py`。画像判定见 `coverage.py`。
- 阈值是小剧场演示设定。实际场地需使用独立实测值和校验口径评估。

## 扫频影响排查（只供诊断）

某座区忽然被判 `retest` 时，音响员可以发起“每次拿掉一条参考扫频并重训”的对照排查，定位是哪条扫频带动了判定：

```sh
# 取得 operator token 后
curl -X POST http://127.0.0.1:18363/auditoriums/willow/sweep-diagnostics \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"revision":1}'
# -> {"id":<job_id>,"job_id":...,"diagnosis_id":...,"status":"queued",...}
curl http://127.0.0.1:18363/jobs/<job_id> -H "Authorization: Bearer $TOKEN"
curl http://127.0.0.1:18363/auditoriums/willow/sweep-diagnostics/<diagnosis_id> \
  -H "Authorization: Bearer $TOKEN"
```

- 发起时按当时的参考扫频与各区最新实测固定样本（`reference_ids`、`spot_reading_ids`、`last_reading`）。现场照常补测；对同一排查执行 resume/retry（或 `POST /jobs/{job_id}/retry`）不会换入新样本，新发起的排查才会用新数据。也支持 `{"profile_id":N}`（固定到该画像捕获的读数）和 `{"last_reading":ID}`。
- 每条参考扫频对应一个组：用其余扫频重跑 RobustScaler/PCA 与 P95 阈值，再和全量训练的座区判定逐区比较；`flipped_zones`/`flips` 标出 `assignable↔retest` 的座区，`influential_sweeps` 汇总造成翻判的扫频。
- 拿掉后不足 8 条训练样本（或失去离散度）的组记为 `status="skipped"` 并在 `reason`/`reason_code` 写明原因（`insufficient_training_samples`），不会让整个排查失败。
- 每组进度持久化在 `sweep_diagnosis_groups`。中断后调用 `POST /auditoriums/{room}/sweep-diagnostics/{id}/resume`（或 retry/rerun/run 等别名）接着算，已是终态的组不重做；全部组都 completed/skipped/failed 后 `all_groups_accounted=true` 并产出完整结果。后台 worker 对进度分组独立提交，硬中断后重跑同一 queued 任务也能续算。
- 排查结论带 `"diagnostic_only": true`、`"signable": false`，独立建表、不生成可签发的 `loop_profiles`；在签发请求里夹带 `diagnosis_id`/`sweep_diagnosis_id` 等会被 `409` 拒绝。**排查结论只供诊断，不能拿去签发。**
- 同一能力也挂在常见命名下（`sweep-checks`、`sweep-impact(s)`、`sweep-reviews`、`reference-diagnostics`、`leave-one-out`、`flip-checks`、`diagnostics` 等），并提供 `/auditoriums/{room}/profiles/{profile_id}/sweep-diagnostics` 与 `?latest=true` 读取方式。

采用仓库内 [MIT 许可证](LICENSE)。
