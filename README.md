# WAL 段实验室 · walseg

## 所属领域

- **领域**：系统与存储
- **子方向**：畸形字节流对抗编解码
- **场景**：数据库 WAL 段文件（512 字节定长页、TLV 变长记录、页脚 CRC）

## 一键起栈

```bash
docker compose up -d --build
```

浏览器访问 `http://127.0.0.1:15413/`。

环境变量：`WALSEG_DB` 默认 `data/walseg.sqlite`（容器内为 `/data/walseg.sqlite`）。

## 开发自检

```bash
set PYTHONPATH=backend
set WALSEG_DB=data/walseg.sqlite
set WALSEG_FIXTURES=fixtures
uvicorn walseg.app:app --port 15411
pytest -q
python scripts/count_loc.py
```

## 登录

- 账号：`walseg01`
- 密码：`walseg01`

## 主链路

段卷列表 → 字节投喂 → TLV 解码预览 → 回放日志册。页级畸形由编解码层拒收或隔离，正式段与隔离廊分册记账。

## 页尾校验位错写入口径（walseg-03 定稿，禁止改口）

乙路径·隔离廊：

- 页脚 CRC 校验翻转页一律单独抽入隔离廊持久化封存，**禁升正式段卷**；
- 同批内页脚校验全过的合规页照常升入正式段卷；
- 隔离廊与正式卷分册记账：段卷只记升格好页，坏页账在隔离廊；
- 引擎恒严检，投喂不再提供宽松开关，两条口径不混用；
- 收口三处读数同源一致：作业校验核对面、正式段卷、解码校验灯。
