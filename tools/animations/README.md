# 动图生成脚本

本目录包含课程 GIF 动图的可运行生成代码，默认输出到仓库根目录的 `assets/animations/`。

## 环境要求

- Python 3.10+
- [Pillow](https://python-pillow.org/)（见 `requirements.txt`）
- 中文字体：Windows 默认使用微软雅黑（`msyh.ttc` / `msyhbd.ttc`）；Linux 默认查找 Noto Sans CJK。也可通过环境变量 `FLINK_ANIM_FONT_REG`、`FLINK_ANIM_FONT_BOLD` 指定字体文件。

## 安装与运行

```bash
pip install -r tools/animations/requirements.txt

# 生成全部 9 张动图到 assets/animations/
python tools/animations/generate_animations.py

# 只生成指定动图（逗号分隔）
python tools/animations/generate_animations.py --only watermark-window,window-types

# 生成到临时目录，并输出 2x2 预览拼图（便于检查排版）
python tools/animations/generate_animations.py --only backpressure \
  --out-dir /tmp/flink-anim --preview-dir /tmp/flink-anim-preview
```

## 动图清单

| 名称 | 输出文件 | 对应章节 | 演示内容 |
| --- | --- | --- | --- |
| `watermark-window` | `watermark-window.gif` | 第 06 章 | Watermark 推进、乱序事件归窗、滚动窗口触发 |
| `window-types` | `window-types.gif` | 第 06 章 | 滚动 / 滑动 / 累积 / 会话窗口切分 |
| `checkpoint-barrier` | `checkpoint-barrier.gif` | 第 08 章 | Barrier 注入、对齐、快照与 Ack |
| `exactly-once` | `exactly-once.gif` | 第 08、10 章 | Kafka 事务缓冲、Checkpoint 完成提交、下游可见 |
| `fault-recovery` | `fault-recovery.gif` | 第 08、16 章 | 失败重启、恢复状态与位点、重放数据 |
| `state-keyby` | `state-keyby.gif` | 第 07 章 | keyBy 路由与 Keyed State 本地更新 |
| `salt-skew` | `salt-skew.gif` | 第 12 章 | 数据倾斜与加盐两阶段聚合 |
| `backpressure` | `backpressure.gif` | 第 12、16 章 | 反压形成、缓冲积压与 credit 流控 |
| `cep-pattern` | `cep-pattern.gif` | 第 11 章 | A → B → C 模式匹配与不匹配事件跳过 |

## 自定义

- 画布尺寸、配色在脚本顶部 `W`、`H`、`C` 中定义。
- 每个动图对应一个函数（见 `ANIMATIONS` 列表），可直接修改事件数据、文案与动画帧数后重新生成。
- 脚本使用固定随机性（无随机数），重复运行会得到一致的动图。
