# -*- coding: utf-8 -*-
"""生成 Flink 课程动图（GIF）。

依赖：Pillow（pip install -r tools/animations/requirements.txt）
用法：
    python tools/animations/generate_animations.py
    python tools/animations/generate_animations.py --only watermark-window,window-types
    python tools/animations/generate_animations.py --preview-dir /tmp/flink-preview

默认输出到仓库根目录下的 assets/animations/，脚本使用 Pillow 逐帧绘制并导出循环 GIF。
中文字体默认查找 Windows 微软雅黑或 Linux Noto Sans CJK，也可通过环境变量
FLINK_ANIM_FONT_REG / FLINK_ANIM_FONT_BOLD 指定字体文件。
"""
import argparse
import os
import math
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "assets" / "animations"
PREV = None

W, H = 960, 540
C = {
    'bg': '#f8fafc', 'panel': '#ffffff', 'border': '#cbd5e1', 'text': '#0f172a',
    'muted': '#64748b', 'blue': '#2563eb', 'blue_l': '#dbeafe', 'blue_ll': '#eff6ff',
    'orange': '#f97316', 'orange_l': '#ffedd5', 'green': '#16a34a', 'green_l': '#dcfce7',
    'red': '#dc2626', 'red_l': '#fee2e2', 'purple': '#7c3aed', 'purple_l': '#ede9fe',
    'teal': '#0d9488', 'teal_l': '#ccfbf1', 'yellow': '#eab308', 'yellow_l': '#fef9c3',
    'gray_l': '#f1f5f9', 'slate': '#334155', 'pink': '#db2777', 'pink_l': '#fce7f3',
}

def _pick_font(bold):
    env_key = "FLINK_ANIM_FONT_BOLD" if bold else "FLINK_ANIM_FONT_REG"
    env_val = os.environ.get(env_key)
    if env_val:
        return env_val
    if bold:
        candidates = [
            "C:/Windows/Fonts/msyhbd.ttc",
            "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
            "/usr/share/fonts/noto-cjk/NotoSansCJK-Bold.ttc",
            "/System/Library/Fonts/PingFang.ttc",
        ]
    else:
        candidates = [
            "C:/Windows/Fonts/msyh.ttc",
            "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
            "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
            "/System/Library/Fonts/PingFang.ttc",
        ]
    for path in candidates:
        if os.path.exists(path):
            return path
    raise RuntimeError(
        f"未找到中文字体（bold={bold}）。请安装微软雅黑或 Noto Sans CJK，"
        f"或通过环境变量 {env_key} 指定字体文件路径。"
    )


FONT_REG = _pick_font(False)
FONT_BOLD = _pick_font(True)
_font_cache = {}


def F(size, bold=False):
    key = (size, bold)
    if key not in _font_cache:
        _font_cache[key] = ImageFont.truetype(FONT_BOLD if bold else FONT_REG, size)
    return _font_cache[key]


def clamp(v, lo=0.0, hi=1.0):
    return max(lo, min(hi, v))


def lerp(a, b, p):
    return a + (b - a) * p


def ease(p):
    p = clamp(p)
    return p * p * (3 - 2 * p)


def base(title, tag, subtitle=""):
    img = Image.new("RGB", (W, H), C['bg'])
    d = ImageDraw.Draw(img)
    d.rectangle([0, 0, W, 76], fill="#ffffff")
    d.line([0, 76, W, 76], fill=C['border'], width=2)
    tf = F(13, True)
    tw = d.textlength(tag, font=tf)
    d.rounded_rectangle([20, 24, 20 + tw + 20, 52], radius=10, fill=C['blue_l'])
    d.text((30, 29), tag, font=tf, fill=C['blue'])
    tx = 20 + tw + 34
    d.text((tx, 12), title, font=F(22, True), fill=C['text'])
    if subtitle:
        d.text((tx, 45), subtitle, font=F(13), fill=C['muted'])
    return img, d


def rr(d, box, r=12, fill=None, outline=None, width=2):
    d.rounded_rectangle(box, radius=r, fill=fill, outline=outline, width=width)


def ctext(d, cx, y, s, f=None, fill=None, font=None):
    f = font or f or F(14)
    w = d.textlength(s, font=f)
    d.text((cx - w / 2, y), s, font=f, fill=fill)


def ctext_box(d, box, s, f, fill):
    x0, y0, x1, y1 = box
    bb = d.textbbox((0, 0), s, font=f)
    w, h = bb[2] - bb[0], bb[3] - bb[1]
    d.text(((x0 + x1 - w) / 2, (y0 + y1 - h) / 2 - bb[1]), s, font=f, fill=fill)


def arrow(d, x0, y0, x1, y1, color=None, width=3, head=10):
    color = color or C['muted']
    d.line([x0, y0, x1, y1], fill=color, width=width)
    ang = math.atan2(y1 - y0, x1 - x0)
    a1 = ang + math.radians(155)
    a2 = ang - math.radians(155)
    d.polygon([
        (x1, y1),
        (x1 + head * math.cos(a1), y1 + head * math.sin(a1)),
        (x1 + head * math.cos(a2), y1 + head * math.sin(a2)),
    ], fill=color)


def dashed_v(d, x, y0, y1, color, width=3, dash=10, gap=6):
    y = y0
    while y < y1:
        d.line([x, y, x, min(y + dash, y1)], fill=color, width=width)
        y += dash + gap


def chip(d, cx, cy, text, fill, text_fill="#ffffff", f=None, pad_x=10, pad_y=5, outline=None):
    f = f or F(12, True)
    w = d.textlength(text, font=f)
    bb = d.textbbox((0, 0), text, font=f)
    h = bb[3] - bb[1]
    box = [cx - w / 2 - pad_x, cy - h / 2 - pad_y, cx + w / 2 + pad_x, cy + h / 2 + pad_y]
    rr(d, box, r=8, fill=fill, outline=outline, width=2 if outline else 0)
    d.text((cx - w / 2, cy - h / 2 - bb[1]), text, font=f, fill=text_fill)
    return box


def save_gif(frames, name, duration=80):
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / name
    idxs = sorted(set(int(i * (len(frames) - 1) / 7) for i in range(8)))
    sample = Image.new("RGB", (W * 2, H * 4))
    for k, i in enumerate(idxs[:8]):
        sample.paste(frames[i], ((k % 2) * W, (k // 2) * H))
    pal = sample.quantize(colors=192, method=Image.MEDIANCUT)
    pframes = [fr.quantize(palette=pal, dither=Image.NONE) for fr in frames]
    pframes[0].save(path, save_all=True, append_images=pframes[1:],
                    duration=duration, loop=0, optimize=True, disposal=1)
    print(f"{name}: {len(frames)} frames, {path.stat().st_size / 1024:.0f} KB -> {path}")


def preview(frames, name, idxs=None):
    if PREV is None:
        return
    PREV.mkdir(parents=True, exist_ok=True)
    if idxs is None:
        idxs = [len(frames) // 5, len(frames) * 2 // 5, len(frames) * 3 // 5, len(frames) - 1]
    sheet = Image.new("RGB", (W * 2, H * 2), "white")
    for k, i in enumerate(idxs):
        sheet.paste(frames[i], ((k % 2) * W, (k // 2) * H))
    sheet.save(PREV / (name + "_sheet.png"))


# ---------------------------------------------------------------- 1. Watermark & Window
def watermark_window():
    events = [
        ("e1", 2, 100, 4),
        ("e2", 7, 200, 12),
        ("e3", 4, 50, 20),
        ("e4", 12, 300, 30),
        ("e5", 16, 120, 38),
        ("e6", 22, 80, 50),
        ("e7", 26, 60, 58),
    ]
    N = 92
    x0, x1 = 100, 900
    X = lambda t: x0 + (x1 - x0) * t / 30.0
    windows = [(0, 10), (10, 20), (20, 30)]
    frames = []
    wm = -3.0
    for f in range(N):
        img, d = base("Watermark 推进与滚动窗口触发", "第 06 章 · 事件时间",
                      "Watermark = 观察到的最大事件时间 − 3s；乱序事件也能被正确归入窗口")
        seen = [e for e in events if e[3] <= f]
        max_t = max([e[1] for e in seen], default=-100)
        target = max_t - 3
        wm += (target - wm) * 0.20
        ty = 442
        d.line([x0, ty, x1, ty], fill=C['border'], width=4)
        for t in range(0, 31, 5):
            x = X(t)
            d.line([x, ty - 8, x, ty + 8], fill=C['muted'], width=2)
            ctext(d, x, ty + 12, f"{t}s", F(13), C['muted'])
        for (ws, we) in windows:
            bx0, bx1 = X(ws) + 8, X(we) - 8
            fired = wm >= we
            rr(d, [bx0, 196, bx1, 392], 14,
               fill=C['green_l'] if fired else C['panel'],
               outline=C['green'] if fired else C['border'],
               width=3 if fired else 2)
            d.text((bx0 + 14, 206), f"窗口 [{ws}s, {we}s)", font=F(14, True),
                   fill=C['green'] if fired else C['text'])
            inside = [e for e in seen if ws <= e[1] < we]
            yy = 238
            for (eid, t, amt, arr) in inside:
                age = f - arr
                col = C['orange'] if age < 6 else C['blue']
                d.ellipse([bx0 + 14, yy + 4, bx0 + 26, yy + 16], fill=col)
                d.text((bx0 + 34, yy), f"{eid}  t={t}s  +{amt}", font=F(13), fill=C['text'])
                yy += 25
            if fired:
                total = sum(e[2] for e in inside)
                lbl = f"已输出 √  {len(inside)} 笔 / ¥{total}"
                rr(d, [bx0 + 12, 352, bx0 + 12 + d.textlength(lbl, font=F(12, True)) + 18, 380],
                   r=8, fill=C['green'])
                d.text((bx0 + 21, 358), lbl, font=F(12, True), fill="#ffffff")
            else:
                d.text((bx0 + 14, 360), "等待 Watermark…", font=F(12), fill=C['muted'])
        wxx = X(clamp(wm, 0, 30))
        dashed_v(d, wxx, 104, 470, C['blue'], width=3)
        lbl = f"Watermark = {max(0, wm):.1f}s"
        lw = d.textlength(lbl, font=F(14, True))
        lx = clamp(wxx, lw / 2 + 30, W - lw / 2 - 30)
        rr(d, [lx - lw / 2 - 12, 104, lx + lw / 2 + 12, 134], r=10, fill=C['blue'])
        d.text((lx - lw / 2, 111), lbl, font=F(14, True), fill="#ffffff")
        for (eid, t, amt, arr) in seen:
            x = X(t)
            recent = f - arr < 6
            r = 9 if recent else 6
            d.ellipse([x - r, ty - r, x + r, ty + r], fill=C['orange'] if recent else C['blue'],
                      outline="#ffffff", width=2)
            ctext(d, x, ty + 30, eid, F(12), C['muted'])
        msg = "事件按到达顺序进入，乱序不影响正确性：窗口只认事件时间"
        if wm >= 10:
            msg = "WM 越过 10s → 窗口 [0s,10s) 触发，输出 e1 / e2 / e3 的结果"
        if wm >= 20:
            msg = "WM 越过 20s → 窗口 [10s,20s) 触发；后续窗口依此类推"
        mw = d.textlength(msg, font=F(14))
        rr(d, [(W - mw - 44) / 2, 486, (W + mw + 44) / 2, 520], r=10, fill=C['gray_l'], outline=C['border'])
        d.text(((W - mw) / 2, 494), msg, font=F(14), fill=C['text'])
        frames.append(img)
    save_gif(frames, "watermark-window.gif")
    preview(frames, "watermark-window")


# ---------------------------------------------------------------- 2. Window types
def window_types():
    N = 92
    events = [1, 3, 6, 11, 13, 17]
    lanes = [
        ("滚动 TUMBLE", "size = 5s", C['blue'], C['blue_l'],
         [(0, 5, 0), (5, 10, 0), (10, 15, 0), (15, 20, 0)]),
        ("滑动 HOP", "size = 10s, slide = 5s", C['purple'], C['purple_l'],
         [(0, 10, 0), (5, 15, 1), (10, 20, 2)]),
        ("累积 CUMULATE", "max = 15s, step = 5s", C['teal'], C['teal_l'],
         [(0, 5, 0), (0, 10, 1), (0, 15, 2)]),
        ("会话 SESSION", "gap = 3s", C['orange'], C['orange_l'],
         [(1, 9, 0), (11, 16, 1), (17, 20, 2)]),
    ]
    x0, x1 = 220, 910
    X = lambda t: x0 + (x1 - x0) * clamp(t, 0, 20) / 20.0
    frames = []
    for f in range(N):
        t = 21.0 * f / (N - 1)
        img, d = base("四种窗口类型：滚动 / 滑动 / 累积 / 会话", "第 06 章 · 窗口",
                      "同一事件流（事件时间 1、3、6、11、13、17 秒）在不同窗口下的切分方式")
        for i, (name, desc, col, col_l, wins) in enumerate(lanes):
            y0 = 104 + i * 98
            rr(d, [20, y0, 930, y0 + 88], r=12, fill=C['panel'], outline=C['border'])
            d.text((34, y0 + 16), name, font=F(15, True), fill=col)
            d.text((34, y0 + 42), desc, font=F(12), fill=C['muted'])
            fired = sum(1 for (s, e, r) in wins if t >= e)
            d.text((34, y0 + 62), f"已输出 {fired} 个", font=F(12), fill=C['green'] if fired else C['muted'])
            base_y = y0 + 76
            d.line([x0, base_y, x1, base_y], fill=C['border'], width=2)
            for s, e, row in wins:
                by0 = y0 + 10 + row * 20
                by1 = by0 + 15
                active = s <= t < e
                done = t >= e
                bx0, bx1 = X(s), X(e)
                fill = col if active else (col_l if not done else '#e2e8f0')
                outline = col if active or done else C['border']
                rr(d, [bx0, by0, bx1, by1], r=6, fill=fill, outline=outline, width=2 if active else 1)
                label = f"[{s},{e})"
                if bx1 - bx0 > 56:
                    d.text((bx0 + 6, by0 + 0), label, font=F(11, True),
                           fill="#ffffff" if active else C['text'])
                if done:
                    d.text((bx1 - 16, by0 - 1), "√", font=F(12, True), fill=C['green'])
            for ev in events:
                ex = X(ev)
                passed = ev <= t
                d.ellipse([ex - 5, base_y - 5, ex + 5, base_y + 5],
                          fill=col if passed else "#cbd5e1", outline="#ffffff", width=1)
        cx = X(min(t, 20))
        d.line([cx, 96, cx, 492], fill=C['red'], width=2)
        lbl = f"t = {t:.1f}s"
        lw = d.textlength(lbl, font=F(13, True))
        lx = clamp(cx, lw / 2 + 26, W - lw / 2 - 26)
        rr(d, [lx - lw / 2 - 10, 80, lx + lw / 2 + 10, 104], r=8, fill=C['red'])
        d.text((lx - lw / 2, 84), lbl, font=F(13, True), fill="#ffffff")
        frames.append(img)
    save_gif(frames, "window-types.gif")
    preview(frames, "window-types")


# ---------------------------------------------------------------- 3. Checkpoint barrier
def checkpoint_barrier():
    cycle = 68
    cycles = 2
    N = cycle * cycles
    frames = []
    for f in range(N):
        k = f // cycle + 1
        rel = f % cycle
        img, d = base("Checkpoint 流程：Barrier 注入、对齐与状态快照", "第 08 章 · 容错",
                      "JobManager 触发 Checkpoint，Barrier 随数据流下传；全部 Ack 到齐后 Checkpoint 完成")
        # JM box
        jm = [340, 92, 620, 164]
        if rel >= 58:
            jm_fill, jm_out = C['green_l'], C['green']
            status = f"Checkpoint #{k} 完成 √"
        else:
            jm_fill, jm_out = C['panel'], C['blue'] if rel < 8 else C['border']
            if rel < 8:
                status = f"触发 Checkpoint #{k}"
            elif rel < 24:
                status = "Barrier 随数据流下传…"
            elif rel < 44:
                status = "算子快照状态中…"
            else:
                status = "收集 Ack 中…"
        rr(d, jm, r=14, fill=jm_fill, outline=jm_out, width=3 if rel < 8 or rel >= 58 else 2)
        d.text((360, 102), "JobManager · CheckpointCoordinator", font=F(14, True), fill=C['text'])
        d.text((360, 128), status, font=F(14, True),
               fill=C['green'] if rel >= 58 else (C['blue'] if rel < 8 else C['slate']))
        # rows
        rows = [262, 404]
        cols = {
            'src': [60, 204], 'op': [344, 504], 'sink': [664, 824]
        }
        # flow dots first (behind boxes)
        for ri, cy in enumerate(rows):
            for seg, (sx, ex) in enumerate([(208, 340), (508, 660)]):
                for j in range(3):
                    ph = ((f * 0.045 + j * 0.33 + seg * 0.17 + ri * 0.12) % 1.0)
                    dx = sx + ph * (ex - sx)
                    d.ellipse([dx - 5, cy - 5, dx + 5, cy + 5], fill="#94a3b8")
        for ri, cy in enumerate(rows):
            # boxes
            for key, label in [('src', f"Source-{ri}"), ('op', f"Operator-{ri}"), ('sink', f"Sink-{ri}")]:
                x0, x1 = cols[key]
                y0, y1 = cy - 38, cy + 38
                flash = False
                if key == 'op' and 24 <= rel < 32:
                    flash = True
                if key == 'sink' and 44 <= rel < 52:
                    flash = True
                rr(d, [x0, y0, x1, y1], r=12,
                   fill=C['green_l'] if flash else C['panel'],
                   outline=C['green'] if flash else C['border'], width=3 if flash else 2)
                ctext_box(d, [x0, y0, x1, y1], label, F(14, True), C['text'])
                if flash:
                    txt = "快照 state √" if key == 'op' else "flush + 快照 √"
                    ctext(d, (x0 + x1) / 2, y0 - 22, txt, F(12, True), C['green'])
            arrow(d, 208, cy, 336, cy, C['muted'], width=2, head=8)
            arrow(d, 508, cy, 656, cy, C['muted'], width=2, head=8)
            # barrier
            if rel >= 8:
                if rel < 24:
                    bx = lerp(208, 344, ease((rel - 8) / 16))
                    by = cy
                    show = True
                elif rel < 32:
                    bx = 344
                    by = cy
                    show = True
                elif rel < 44:
                    bx = lerp(508, 664, ease((rel - 32) / 12))
                    by = cy
                    show = True
                else:
                    show = False
                if show:
                    rr(d, [bx - 9, by - 30, bx + 9, by + 30], r=5, fill=C['red'])
                    ctext(d, bx, by - 10, "B", F(14, True), "#ffffff")
        # acks from sinks to JM
        if 46 <= rel < 58:
            p = ease((rel - 46) / 12)
            for ri, cy in enumerate(rows):
                sx, sy = 744, cy - 38
                tx, ty = 480, 164
                ax = lerp(sx, tx, p)
                ay = lerp(sy, ty, p) - 24 * math.sin(math.pi * p)
                d.ellipse([ax - 9, ay - 9, ax + 9, ay + 9], fill=C['green'])
                ctext(d, ax, ay - 6, "√", F(12, True), "#ffffff")
        # ack counter on JM
        if 44 <= rel < 58:
            acked = 0 if rel < 50 else (1 if rel < 54 else 2)
            ctext(d, 480, 170, f"Ack {acked}/2", F(12, True), C['green'])
        # bottom note
        note = "Barrier 对齐：算子要等所有输入通道的 Barrier 都到齐后才做快照；Ack 全部到齐，Checkpoint 才算完成"
        nw = d.textlength(note, font=F(13))
        rr(d, [(W - nw - 40) / 2, 488, (W + nw + 40) / 2, 520], r=10, fill=C['gray_l'], outline=C['border'])
        d.text(((W - nw) / 2, 495), note, font=F(13), fill=C['text'])
        frames.append(img)
    save_gif(frames, "checkpoint-barrier.gif")
    preview(frames, "checkpoint-barrier")


# ---------------------------------------------------------------- 4. Exactly once
def exactly_once():
    N = 100
    records = [("alice", 100), ("alice", 200), ("bob", 80)]
    frames = []
    for f in range(N):
        img, d = base("端到端 Exactly-Once：Checkpoint + Kafka 两阶段提交", "第 08/10 章 · 一致性",
                      "事务在 Checkpoint 完成时才提交；未提交的数据对下游不可见，失败可回滚重放")
        # top banner
        if f < 34:
            banner, bcol = "① 正常处理，数据写入 Kafka Sink 事务（未提交）", C['slate']
        elif f < 44:
            banner, bcol = "② Barrier 到达：快照状态与位点，Sink flush 但不提交", C['orange']
        elif f < 54:
            banner, bcol = "③ Checkpoint 完成 → 通知 Sink 提交事务", C['green']
        elif f < 68:
            banner, bcol = "④ commitTransaction：事务中的数据对下游可见", C['green']
        else:
            banner, bcol = "端到端 Exactly-Once：状态 + 位点 + 事务一起生效，不重不漏", C['green']
        bw = d.textlength(banner, font=F(14, True))
        rr(d, [(W - bw - 44) / 2, 86, (W + bw + 44) / 2, 118], r=10, fill=C['gray_l'], outline=C['border'])
        d.text(((W - bw) / 2, 93), banner, font=F(14, True), fill=bcol)
        # pipeline boxes
        boxes = {
            'src': [46, 140, 206, 252],
            'op': [276, 140, 446, 252],
            'sink': [516, 140, 696, 252],
            'topic': [766, 140, 924, 252],
        }
        # state values based on processed records
        processed = 0
        if f >= 14: processed = 1
        if f >= 24: processed = 2
        if f >= 34: processed = 3
        state = {}
        for i in range(processed):
            u, a = records[i]
            c, s = state.get(u, (0, 0))
            state[u] = (c + 1, s + a)
        # boxes drawing
        for key, box in boxes.items():
            fill = C['panel']
            outline = C['border']
            if key == 'op' and 34 <= f < 44:
                fill, outline = C['green_l'], C['green']
            if key == 'sink' and 44 <= f < 54:
                fill, outline = C['green_l'], C['green']
            if key == 'sink' and 68 <= f < 80:
                fill, outline = C['green_l'], C['green']
            rr(d, box, r=12, fill=fill, outline=outline, width=2)
            x0, y0, x1, y1 = box
            title = {"src": "Kafka Source", "op": "有状态算子", "sink": "Kafka Sink", "topic": "下游 Topic"}[key]
            ctext(d, (x0 + x1) / 2, y0 + 12, title, F(14, True), C['text'])
            if key == 'src':
                ctext(d, (x0 + x1) / 2, y0 + 44, f"offset: 0 → {processed}", F(12), C['muted'])
            elif key == 'op':
                lines = [f"{u}: {c} 笔 / {s}" for u, (c, s) in state.items()] or ["state: 空"]
                for i, line in enumerate(lines[:2]):
                    ctext(d, (x0 + x1) / 2, y0 + 42 + i * 20, line, F(12), C['text'])
                if 34 <= f < 44:
                    ctext(d, (x0 + x1) / 2, y0 - 20, "快照 state √", F(12, True), C['green'])
            elif key == 'sink':
                if f < 44:
                    ctext(d, (x0 + x1) / 2, y0 + 44, "事务 T1：打开", F(12), C['orange'])
                elif f < 54:
                    ctext(d, (x0 + x1) / 2, y0 + 44, "flush √（暂不提交）", F(12, True), C['orange'])
                else:
                    ctext(d, (x0 + x1) / 2, y0 + 44, "commitTransaction √", F(12, True), C['green'])
            elif key == 'topic':
                vis = 0 if f < 54 else (1 if f < 58 else (2 if f < 62 else 3))
                ctext(d, (x0 + x1) / 2, y0 + 44, f"可见消息：{vis} 条", F(12), C['green'] if vis else C['muted'])
        for a, b in [('src', 'op'), ('op', 'sink'), ('sink', 'topic')]:
            ax1 = boxes[a][2]
            ax0 = boxes[b][0]
            cy = 196
            arrow(d, ax1, cy, ax0 - 4, cy, C['muted'], width=2, head=8)
        # moving record chip for current record
        if 8 <= f < 38:
            idx = min(2, (f - 8) // 10)
            p = ((f - 8) % 10) / 10.0
            u, a = records[idx]
            x_start, x_end = 126, 606
            if p < 0.45:
                cx = lerp(x_start, 360, p / 0.45)
            else:
                cx = lerp(360, x_end, (p - 0.45) / 0.55)
            chip(d, cx, 196, f"{u} {a}", C['blue'])
        # barrier during 34..44
        if 34 <= f < 44:
            p = ease((f - 34) / 10)
            bx = lerp(206, 696, p)
            rr(d, [bx - 8, 168, bx + 8, 224], r=5, fill=C['red'])
            ctext(d, bx, 184, "B", F(14, True), "#ffffff")
        # transaction buffer box
        buf = [50, 310, 460, 480]
        vis_box = [510, 310, 920, 480]
        rr(d, buf, r=14, fill=C['panel'], outline=C['border'])
        rr(d, vis_box, r=14, fill=C['panel'], outline=C['border'])
        d.text((68, 322), "Kafka Sink 事务缓冲区", font=F(15, True), fill=C['text'])
        d.text((68, 346), "未提交 → 对下游不可见（失败可回滚）", font=F(12), fill=C['muted'])
        d.text((528, 322), "下游 Topic（已提交）", font=F(15, True), fill=C['text'])
        d.text((528, 346), "只有 commit 之后才能被消费者看到", font=F(12), fill=C['muted'])
        # chips in buffer
        buf_count = processed
        committed = 0
        if f >= 54:
            committed = min(3, int((f - 54) / 4) + 1)
            if f >= 66: committed = 3
        for i in range(3):
            u, a = records[i]
            # buffer chips (not yet committed)
            if i < buf_count and i >= committed:
                cy = 392 + i * 28
                chip(d, 170, cy, f"{u}  {a}", "#cbd5e1", C['slate'], f=F(13, True), pad_x=16)
                ctext(d, 340, cy - 8, "未提交", F(12), C['muted'])
            if i < committed:
                cy = 392 + i * 28
                chip(d, 630, cy, f"{u}  {a}", C['green'], "#ffffff", f=F(13, True), pad_x=16)
                ctext(d, 820, cy - 8, "+I 可见", F(12, True), C['green'])
        # arrow buffer -> visible
        if f >= 54:
            arrow(d, 460, 395, 506, 395, C['green'], width=4, head=10)
            ctext(d, 483, 368, "commit", F(11, True), C['green'])
            # flying chips
            if 54 <= f < 66:
                p = ((f - 54) % 4) / 4.0
                idx = min(2, (f - 54) // 4)
                u, a = records[idx]
                fx = lerp(440, 620, p)
                chip(d, fx, 396 + idx * 28, f"{u} {a}", C['green'], "#ffffff", f=F(12, True))
        # note line at bottom
        note = "关键：Checkpoint 完成前事务不提交；若作业失败，未提交事务回滚，从上一个 Checkpoint 重放"
        nw = d.textlength(note, font=F(13))
        d.text(((W - nw) / 2, 492), note, font=F(13), fill=C['muted'])
        frames.append(img)
    save_gif(frames, "exactly-once.gif")
    preview(frames, "exactly-once")


# ---------------------------------------------------------------- 5. Fault recovery
def fault_recovery():
    N = 116
    frames = []
    for f in range(N):
        img, d = base("故障恢复：从最近完成的 Checkpoint 恢复", "第 08/16 章 · 容错",
                      "Task 失败 → 重启作业 → 恢复状态与 Kafka 位点 → 重放未提交数据，结果不丢不重")
        # status pill
        if f < 20:
            st, scol = "运行中：正常处理数据", C['green']
        elif f < 32:
            st, scol = "Operator 失败 ×，作业停止", C['red']
        elif f < 44:
            st, scol = "按重启策略重启（fixed-delay）…", C['orange']
        elif f < 60:
            st, scol = "从 Checkpoint #1 恢复状态与位点…", C['blue']
        elif f < 92:
            st, scol = "恢复后继续处理：重放未提交数据", C['blue']
        else:
            st, scol = "恢复完成 √ 状态延续，输出不重不漏", C['green']
        sw = d.textlength(st, font=F(14, True))
        rr(d, [(W - sw - 44) / 2, 86, (W + sw + 44) / 2, 118], r=10,
           fill=C['gray_l'], outline=scol, width=2)
        d.text(((W - sw) / 2, 93), st, font=F(14, True), fill=scol)
        # pipeline boxes
        boxes = {
            'src': [46, 138, 206, 248],
            'op': [276, 138, 456, 248],
            'sink': [526, 138, 686, 248],
            'out': [736, 138, 924, 248],
        }
        failed = 20 <= f < 44
        restored = f >= 60
        for key, box in boxes.items():
            x0, y0, x1, y1 = box
            fill, outline, w = C['panel'], C['border'], 2
            if failed and key in ('op', 'sink'):
                fill, outline, w = C['red_l'], C['red'], 3
            if key == 'op' and 44 <= f < 60:
                fill, outline, w = C['blue_ll'], C['blue'], 3
            if key == 'out' and f >= 84:
                fill, outline, w = C['green_l'], C['green'], 3
            rr(d, box, r=12, fill=fill, outline=outline, width=w)
            title = {"src": "Kafka Source", "op": "有状态算子", "sink": "Sink", "out": "输出结果"}[key]
            ctext(d, (x0 + x1) / 2, y0 + 12, title, F(14, True), C['text'])
            if key == 'src':
                off = 0 if f < 4 else (1 if f < 12 else (2 if f < 20 else 2))
                if f >= 64: off = 2
                ctext(d, (x0 + x1) / 2, y0 + 46, f"offset: {off}", F(12), C['muted'])
            elif key == 'op':
                cnt, tot = (0, 0)
                if f >= 10: cnt, tot = (1, 100)
                if f >= 20: cnt, tot = (2, 300)
                if failed:
                    ctext(d, (x0 + x1) / 2, y0 + 46, "状态丢失 / 失败", F(12, True), C['red'])
                else:
                    if f >= 44 and f < 60:
                        ctext(d, (x0 + x1) / 2, y0 + 44, "恢复 state: 2 笔 / 300", F(12, True), C['blue'])
                    elif f >= 84:
                        ctext(d, (x0 + x1) / 2, y0 + 44, "alice: 3 笔 / 350", F(12, True), C['green'])
                    else:
                        ctext(d, (x0 + x1) / 2, y0 + 44, f"alice: {cnt} 笔 / {tot}", F(12), C['text'])
            elif key == 'out':
                if f >= 84:
                    ctext(d, (x0 + x1) / 2, y0 + 42, "alice count=3", F(12, True), C['green'])
                    ctext(d, (x0 + x1) / 2, y0 + 62, "total=350.00", F(12, True), C['green'])
                else:
                    ctext(d, (x0 + x1) / 2, y0 + 46, "等待数据…", F(12), C['muted'])
        for a, b in [('src', 'op'), ('op', 'sink'), ('sink', 'out')]:
            arrow(d, boxes[a][2], 193, boxes[b][0] - 4, 193, C['muted'], width=2, head=8)
        # flowing records
        def flow_chip(x, y, text, fill):
            chip(d, x, y, text, fill, "#ffffff", f=F(12, True))
        if 4 <= f < 20:
            for idx, start in [(0, 4), (1, 12)]:
                p = (f - start) / 8.0
                if 0 <= p <= 1:
                    x = lerp(126, 606, p)
                    flow_chip(x, 193, ["alice 100", "alice 200"][idx], C['blue'])
        if 60 <= f < 84:
            p = (f - 60) / 24.0
            x = lerp(126, 606, p)
            flow_chip(x, 193, "alice 50", C['orange'])
        # failure mark
        if failed:
            cx, cy = 366, 193
            d.line([cx - 22, cy - 22, cx + 22, cy + 22], fill=C['red'], width=5)
            d.line([cx - 22, cy + 22, cx + 22, cy - 22], fill=C['red'], width=5)
        # checkpoint store
        store = [46, 316, 430, 478]
        rr(d, store, r=14, fill=C['green_l'] if f >= 14 else C['panel'],
           outline=C['green'] if f >= 14 else C['border'], width=3 if 44 <= f < 60 else 2)
        d.text((66, 330), "Checkpoint #1（已完成）", font=F(15, True), fill=C['green'] if f >= 14 else C['muted'])
        if f >= 14:
            d.text((66, 362), "• Kafka offset = 2", font=F(13), fill=C['text'])
            d.text((66, 390), "• state: alice → count=2, total=300", font=F(13), fill=C['text'])
            d.text((66, 418), "• 存储：file:///opt/flink/checkpoints", font=F(12), fill=C['muted'])
        else:
            d.text((66, 370), "等待 Checkpoint 完成…", font=F(13), fill=C['muted'])
        # restore arrows / dots from store to src and op
        if 44 <= f < 60:
            p = ease((f - 44) / 16)
            for (tx, ty) in [(126, 248), (366, 248)]:
                sx, sy = 238, 316
                ax, ay = lerp(sx, tx, p), lerp(sy, ty, p)
                d.ellipse([ax - 8, ay - 8, ax + 8, ay + 8], fill=C['blue'])
                ctext(d, ax, ay - 6, "√", F(12, True), "#ffffff")
            ctext(d, 238, 290, "恢复 state / offset", F(12, True), C['blue'])
        # log panel
        log = [466, 316, 924, 478]
        rr(d, log, r=14, fill=C['panel'], outline=C['border'])
        d.text((486, 330), "事件时间线", font=F(15, True), fill=C['text'])
        entries = [
            (14, "√ 处理 2 条消息，Checkpoint #1 完成", C['green']),
            (22, "× Operator 失败，作业停止", C['red']),
            (36, "→ 按重启策略重启作业", C['orange']),
            (46, "√ 从 Checkpoint #1 恢复状态与 offset", C['blue']),
            (64, "> 重放 offset=2 之后的记录：alice 50", C['blue']),
            (86, "√ 输出 alice count=3 total=350.00（不重不漏）", C['green']),
        ]
        yy = 360
        for (start, text, col) in entries:
            if f >= start:
                d.text((486, yy), text, font=F(13, True if col == C['green'] else False), fill=col)
            yy += 19
        frames.append(img)
    save_gif(frames, "fault-recovery.gif")
    preview(frames, "fault-recovery")


# ---------------------------------------------------------------- 6. Keyed state
def state_keyby():
    events = [("alice", 30), ("bob", 12), ("alice", 20), ("carol", 8), ("bob", 5), ("alice", 10)]
    target = {"alice": 0, "bob": 1, "carol": 0}
    colors = {"alice": C['blue'], "bob": C['purple'], "carol": C['teal']}
    colors_l = {"alice": C['blue_l'], "bob": C['purple_l'], "carol": C['teal_l']}
    per = 15
    hold = 16
    N = len(events) * per + hold
    state = {"alice": [0, 0.0], "bob": [0, 0.0], "carol": [0, 0.0]}
    just_key, just_frame = None, -100
    updated = set()
    frames = []
    for f in range(N):
        img, d = base("Keyed State：相同 key 路由到同一个 Subtask", "第 07 章 · 状态",
                      "keyBy 按 hash(key) % 并行度 分区；每个 key 的状态只存在于对应的 Subtask")
        # 处理状态更新
        if f < len(events) * per:
            i = f // per
            p = (f - i * per) / per
            u, a = events[i]
            if p >= 0.85 and i not in updated:
                updated.add(i)
                state[u][0] += 1
                state[u][1] += a
                just_key, just_frame = u, f
        # 左侧事件列表
        rr(d, [26, 104, 226, 500], r=14, fill=C['panel'], outline=C['border'])
        d.text((44, 118), "事件流 (user, amount)", font=F(14, True), fill=C['text'])
        cur = min(len(events) - 1, f // per)
        for i, (u, a) in enumerate(events):
            yy = 156 + i * 48
            done = f >= (i + 1) * per
            active = i == cur and f < len(events) * per
            fill = C['gray_l'] if (done and not active) else C['panel']
            out = C['border']
            if active:
                fill, out = colors_l[u], colors[u]
            rr(d, [44, yy, 208, yy + 36], r=10, fill=fill, outline=out, width=2 if active else 1)
            d.text((58, yy + 8), f"{u}, {a}", font=F(13, True if active else False),
                   fill=C['muted'] if (done and not active) else C['text'])
            if done and not active:
                d.text((178, yy + 8), "√", font=F(13, True), fill=C['green'])
        # 路由节点
        rc = (420, 292)
        rr(d, [rc[0] - 74, rc[1] - 64, rc[0] + 74, rc[1] + 64], r=60,
           fill=C['blue_ll'], outline=C['blue'], width=2)
        ctext(d, rc[0], rc[1] - 28, "hash(key)", font=F(13, True), fill=C['blue'])
        ctext(d, rc[0], rc[1] - 2, "% 2", font=F(17, True), fill=C['blue'])
        ctext(d, rc[0], rc[1] + 28, "分区路由", font=F(12), fill=C['muted'])
        sub0 = [600, 108, 934, 282]
        sub1 = [600, 310, 934, 484]
        cur_event = events[cur] if f < len(events) * per else None
        if cur_event:
            t_idx = target[cur_event[0]]
            col = colors[cur_event[0]]
            arrow(d, rc[0] + 74, rc[1] - 20, 596, 200 if t_idx == 0 else 392, col, width=4, head=10)
            arrow(d, rc[0] + 74, rc[1] + 20, 596, 392 if t_idx == 0 else 200, C['border'], width=2, head=8)
        else:
            arrow(d, rc[0] + 74, rc[1] - 20, 596, 200, C['border'], width=2, head=8)
            arrow(d, rc[0] + 74, rc[1] + 20, 596, 392, C['border'], width=2, head=8)
        # Subtask 与状态表
        for idx, box in [(0, sub0), (1, sub1)]:
            rr(d, box, r=14, fill=C['panel'], outline=C['border'])
            d.text((box[0] + 16, box[1] + 12), f"Subtask {idx}", font=F(15, True), fill=C['text'])
            d.text((box[0] + 16, box[1] + 38), "Keyed State（ValueState）", font=F(12), fill=C['muted'])
            hy = box[1] + 66
            d.line([box[0] + 16, hy + 22, box[2] - 16, hy + 22], fill=C['border'], width=1)
            d.text((box[0] + 54, hy), "key", font=F(12), fill=C['muted'])
            d.text((box[0] + 150, hy), "count", font=F(12), fill=C['muted'])
            d.text((box[0] + 225, hy), "total", font=F(12), fill=C['muted'])
            keys = ["alice", "carol"] if idx == 0 else ["bob"]
            for j, k in enumerate(keys):
                ry = hy + 32 + j * 38
                active_row = (k == just_key and f - just_frame < 9)
                if active_row:
                    rr(d, [box[0] + 14, ry - 6, box[2] - 14, ry + 28], r=8,
                       fill=colors_l[k], outline=colors[k], width=2)
                d.ellipse([box[0] + 28, ry + 5, box[0] + 40, ry + 17], fill=colors[k])
                d.text((box[0] + 50, ry), k, font=F(13, True), fill=C['text'])
                c, t = state[k]
                d.text((box[0] + 156, ry), str(c), font=F(13), fill=C['text'])
                d.text((box[0] + 226, ry), f"{t:.0f}", font=F(13), fill=C['text'])
        # 移动的事件卡片
        if f < len(events) * per:
            i = f // per
            p = (f - i * per) / per
            u, a = events[i]
            t_idx = target[u]
            if p < 0.38:
                cx = lerp(120, 420, ease(p / 0.38))
                cy = 292
            else:
                pp = ease((p - 0.38) / 0.47)
                tx, ty = 640, 196 if t_idx == 0 else 398
                cx = lerp(420, tx, pp)
                cy = lerp(292, ty, pp)
            chip(d, cx, cy, f"{u}, {a}", colors[u], "#ffffff", f=F(13, True), pad_x=12)
        note = "相同 key 永远落到同一个 Subtask：状态本地读写，无需跨节点共享；扩缩容时按 Key Group 迁移"
        nw = d.textlength(note, font=F(13))
        rr(d, [(W - nw - 40) / 2, 494, (W + nw + 40) / 2, 524], r=10, fill=C['gray_l'], outline=C['border'])
        d.text(((W - nw) / 2, 501), note, font=F(13), fill=C['text'])
        frames.append(img)
    save_gif(frames, "state-keyby.gif")
    preview(frames, "state-keyby")


# ---------------------------------------------------------------- 7. Salt skew
def salt_skew():
    N = 106
    boxes = [[110, 170, 280, 330], [300, 170, 470, 330], [490, 170, 660, 330], [680, 170, 850, 330]]
    task_colors = [C['blue'], C['purple'], C['teal'], C['orange']]
    frames = []
    for f in range(N):
        img, d = base("数据倾斜治理：加盐两阶段聚合", "第 12 章 · 性能",
                      "热点 key 打散到多个桶做局部聚合，再去盐合并最终结果")
        phase = 1 if f < 38 else 2
        if phase == 1:
            label = "① 未加盐：热点 key A 全部打到同一个 Subtask，造成数据倾斜"
            lcol = C['red']
        else:
            label = "② 加盐两阶段聚合：A#0 ~ A#3 均匀分散，先局部求和，再按 key 合并"
            lcol = C['green']
        lw = d.textlength(label, font=F(14, True))
        rr(d, [(W - lw - 44) / 2, 86, (W + lw + 44) / 2, 118], r=10, fill=C['gray_l'], outline=lcol, width=2)
        d.text(((W - lw) / 2, 93), label, font=F(14, True), fill=lcol)
        if phase == 1:
            ctext(d, 480, 124, "事件流", F(13, True), C['muted'])
        else:
            ctext(d, 480, 124, "事件流（加盐后）：A#0  A#1  A#2  A#3", F(12, True), C['green'])
        for i, box in enumerate(boxes):
            x0, y0, x1, y1 = box
            if phase == 1:
                hot = i == 1
                rr(d, box, r=12, fill=C['red_l'] if hot else C['panel'],
                   outline=C['red'] if hot else C['border'], width=3 if hot else 2)
                d.text((x0 + 12, y0 + 10), f"Subtask {i}", font=F(14, True), fill=C['text'])
                d.text((x0 + 12, y0 + 38), "负载", font=F(12), fill=C['muted'])
                gx0, gx1, gy = x0 + 12, x1 - 12, y0 + 60
                rr(d, [gx0, gy, gx1, gy + 14], r=7, fill="#e2e8f0")
                if hot:
                    p = clamp((f - 4) / 24)
                    rr(d, [gx0, gy, gx0 + (gx1 - gx0) * p, gy + 14], r=7, fill=C['red'])
                    d.text((x0 + 12, y0 + 86), f"热点 A：{int(p * 100)}%", font=F(13, True), fill=C['red'])
                    ctext(d, (x0 + x1) / 2, y0 + 116, "全部打到这里", font=F(12, True), fill=C['red'])
                else:
                    d.text((x0 + 12, y0 + 86), "空闲 0%", font=F(13), fill=C['muted'])
            else:
                f2 = f - 38
                p = clamp(f2 / 28)
                rr(d, box, r=12, fill=C['green_l'] if p >= 1 else C['panel'],
                   outline=C['green'] if p >= 1 else C['border'], width=2)
                d.text((x0 + 12, y0 + 10), f"Subtask {i}", font=F(14, True), fill=C['text'])
                d.text((x0 + 12, y0 + 38), f"局部聚合：A#{i}", font=F(13, True), fill=C['green'])
                ctext(d, (x0 + x1) / 2, y0 + 66, f"sum = {int(250 * p)}", font=F(15, True), fill=C['text'])
                gx0, gx1, gy = x0 + 12, x1 - 12, y0 + 104
                rr(d, [gx0, gy, gx1, gy + 12], r=6, fill="#e2e8f0")
                rr(d, [gx0, gy, gx0 + (gx1 - gx0) * 0.25, gy + 12], r=6, fill=C['green'])
                ctext(d, (x0 + x1) / 2, y0 + 124, "负载均衡 25%", font=F(12), fill=C['muted'])
        if phase == 1:
            n = min(9, int(f / 3.2))
            for k in range(n):
                p = clamp((f - k * 3.2) / 12)
                if p <= 0:
                    continue
                tx, ty = 385, 172
                cx = lerp(480, tx, ease(p))
                cy = lerp(140, ty, ease(p))
                d.ellipse([cx - 8, cy - 8, cx + 8, cy + 8], fill=C['orange'], outline="#ffffff", width=1)
                ctext(d, cx, cy - 7, "A", F(10, True), "#ffffff")
            note = "热点 key 的并行度用不起来：一个 Subtask 过载，其余 Subtask 空闲，整体吞吐被最慢节点拖住"
            nw = d.textlength(note, font=F(13))
            rr(d, [(W - nw - 40) / 2, 478, (W + nw + 40) / 2, 512], r=10, fill=C['gray_l'], outline=C['border'])
            d.text(((W - nw) / 2, 486), note, font=F(13), fill=C['text'])
        else:
            f2 = f - 38
            total_emit = min(16, int(f2 / 1.8))
            for k in range(total_emit):
                p = clamp((f2 - k * 1.8) / 10)
                if p <= 0:
                    continue
                t = k % 4
                bx = boxes[t]
                tx, ty = (bx[0] + bx[2]) / 2, bx[1]
                cx = lerp(480, tx, ease(p))
                cy = lerp(146, ty, ease(p))
                d.ellipse([cx - 13, cy - 9, cx + 13, cy + 9], fill=task_colors[t], outline="#ffffff", width=1)
                ctext(d, cx, cy - 7, f"A#{t}", F(9, True), "#ffffff")
            merge = [330, 408, 630, 498]
            arrived = 0
            for t in range(4):
                if f2 >= 42 + t * 2:
                    arrived += 1
            rr(d, merge, r=14, fill=C['green_l'] if arrived == 4 else C['panel'],
               outline=C['green'] if arrived == 4 else C['border'], width=3 if arrived == 4 else 2)
            d.text((352, 418), "第二阶段：按 key = A 去盐合并", font=F(13, True), fill=C['text'])
            if arrived == 4:
                ctext(d, 480, 446, "最终结果：A → 1000", font=F(17, True), fill=C['green'])
                ctext(d, 480, 472, "每个桶只处理 1/4 的数据量，热点被彻底打散", font=F(11), fill=C['muted'])
            else:
                ctext(d, 480, 450, f"已合并 {arrived}/4 个局部结果，合计 {arrived * 250}", font=F(14), fill=C['slate'])
            for t in range(4):
                p = clamp((f2 - (32 + t * 2)) / 10)
                if p <= 0 or p >= 0.96:
                    continue
                bx = boxes[t]
                sx, sy = (bx[0] + bx[2]) / 2, bx[3]
                tx, ty = 390 + t * 60, 412
                cx = lerp(sx, tx, ease(p))
                cy = lerp(sy, ty, ease(p))
                chip(d, cx, cy, f"A#{t}:250", task_colors[t], "#ffffff", f=F(11, True), pad_x=6, pad_y=3)
        frames.append(img)
    save_gif(frames, "salt-skew.gif")
    preview(frames, "salt-skew")


# ---------------------------------------------------------------- 8. Backpressure
def backpressure():
    N = 104
    boxes = [[30, 150, 160, 280], [260, 150, 390, 280], [490, 150, 620, 280], [720, 150, 850, 280]]
    labels = ["Source", "Map", "Window", "Sink"]
    offs = [0.0, 0.0, 0.0]
    frames = []
    for f in range(N):
        img, d = base("反压：下游处理慢如何向上游传播", "第 12/16 章 · 性能",
                      "基于 Credit 的流控：下游缓冲耗尽 → 不再发放 credit → 上游逐步减速，不丢数据")
        sink_slow = ease((f - 12) / 16)
        b3 = clamp((f - 18) / 22)
        b2 = clamp((f - 30) / 22)
        b1 = clamp((f - 42) / 22)
        src_rate = 1.0 - 0.75 * ease((f - 52) / 20)
        seg_speed = [src_rate, lerp(1.0, 0.35, ease((f - 44) / 22)), lerp(1.0, 0.25, sink_slow)]
        if f < 12:
            st, scol = "正常运行：各环节速率匹配", C['green']
        elif f < 34:
            st, scol = "Sink 处理慢：Sink 前的输入缓冲开始积压", C['orange']
        elif f < 56:
            st, scol = "反压向上游传播：Window / Map 缓冲逐步占满", C['orange']
        else:
            st, scol = "反压传播到 Source：消费速率下降（不丢数据，延迟升高）", C['red']
        sw = d.textlength(st, font=F(14, True))
        rr(d, [(W - sw - 44) / 2, 86, (W + sw + 44) / 2, 118], r=10, fill=C['gray_l'], outline=scol, width=2)
        d.text(((W - sw) / 2, 93), st, font=F(14, True), fill=scol)
        # 算子框
        for i, (box, label) in enumerate(zip(boxes, labels)):
            x0, y0, x1, y1 = box
            fill, outline = C['panel'], C['border']
            if i == 3 and f >= 14:
                fill, outline = C['orange_l'], C['orange']
            if i == 2 and b3 > 0.55:
                fill, outline = C['yellow_l'], C['yellow']
            if i == 1 and b2 > 0.55:
                fill, outline = C['yellow_l'], C['yellow']
            if i == 0 and b1 > 0.55:
                fill, outline = C['red_l'], C['red']
            rr(d, box, r=12, fill=fill, outline=outline, width=2)
            ctext(d, (x0 + x1) / 2, y0 + 18, label, F(16, True), C['text'])
            sub = ["发送速率", "过滤 / 转换", "窗口聚合", "写出到下游"][i]
            ctext(d, (x0 + x1) / 2, y0 + 52, sub, F(12), C['muted'])
            if i == 0:
                ctext(d, (x0 + x1) / 2, y0 + 86, f"{int(1000 * src_rate)} 条/s", F(14, True),
                      C['blue'] if src_rate > 0.6 else C['red'])
            if i == 3:
                ctext(d, (x0 + x1) / 2, y0 + 86, "200 条/s（慢）" if f >= 14 else "1000 条/s",
                      F(14, True), C['orange'] if f >= 14 else C['text'])
        # 箭头与流动数据点
        for i in range(3):
            x_start = boxes[i][2] + 4
            x_end = boxes[i + 1][0] - 4
            cy = 190
            arrow(d, x_start, cy, x_end, cy, C['muted'], width=2, head=8)
            offs[i] = (offs[i] + 2.4 * seg_speed[i]) % 48
            for k in range(2):
                dx = x_start + ((offs[i] + k * 24) % 48) + 8
                if dx < x_end - 10:
                    d.ellipse([dx - 5, cy - 5, dx + 5, cy + 5], fill=C['blue'])
        # 缓冲区进度条
        fills = [b1, b2, b3]
        for i in range(3):
            gx0 = boxes[i][2] + 12
            gx1 = boxes[i + 1][0] - 12
            gy = 246
            lvl = fills[i]
            d.text((gx0, gy - 20), f"缓冲区 {int(lvl * 100)}%", font=F(11), fill=C['muted'])
            rr(d, [gx0, gy, gx1, gy + 12], r=6, fill="#e2e8f0")
            if lvl > 0:
                col = C['green'] if lvl < 0.5 else (C['yellow'] if lvl < 0.85 else C['red'])
                rr(d, [gx0, gy, gx0 + (gx1 - gx0) * lvl, gy + 12], r=6, fill=col)
        # 下方左卡片：速率与 Credit
        left = [30, 322, 440, 508]
        rr(d, left, r=14, fill=C['panel'], outline=C['border'])
        d.text((50, 336), "速率与 Credit", font=F(15, True), fill=C['text'])
        rows = [
            ("Source 发送速率", src_rate, f"{int(1000 * src_rate)} 条/s", C['blue']),
            ("Sink 处理速率", 0.2, "200 条/s（固定较慢）", C['orange']),
            ("Credit（下游可用缓冲）", 1 - b3, f"{int((1 - b3) * 100)}%", C['purple']),
        ]
        for j, (name, val, txt, col) in enumerate(rows):
            yy = 368 + j * 42
            d.text((50, yy), name, font=F(12), fill=C['muted'])
            rr(d, [50, yy + 20, 300, yy + 32], r=6, fill="#e2e8f0")
            rr(d, [50, yy + 20, 50 + 250 * clamp(val), yy + 32], r=6, fill=col)
            d.text((310, yy + 16), txt, font=F(12, True), fill=col)
        # 下方右卡片：反压传播链
        right = [460, 322, 930, 508]
        rr(d, right, r=14, fill=C['panel'], outline=C['border'])
        d.text((480, 336), "反压传播链（从下游往上游）", font=F(15, True), fill=C['text'])
        steps = [
            (14, "① Sink 处理慢 → Sink 前缓冲积压"),
            (30, "② 下游不再返回 credit → 上游停止发送"),
            (42, "③ 反压逐级向上游传播：Sink ← Window ← Map ← Source"),
            (54, "④ 不丢数据，但端到端延迟升高；Source 消费变慢"),
        ]
        for j, (start, txt) in enumerate(steps):
            yy = 372 + j * 30
            active = f >= start
            col = C['red'] if (active and j == 3) else (C['text'] if active else "#94a3b8")
            if active and (j == 3 and f < start + 14 or j < 3 and f < steps[j + 1][0]):
                col = C['orange']
            d.text((480, yy), txt, font=F(13, True if active else False), fill=col)
        frames.append(img)
    save_gif(frames, "backpressure.gif")
    preview(frames, "backpressure")


# ---------------------------------------------------------------- 9. CEP pattern
def cep_pattern():
    events = [
        ("alice", 1200, 0),
        ("bob", 500, -1),
        ("alice", 1500, 1),
        ("alice", 300, -1),
        ("alice", 2200, 2),
        ("alice", 900, -1),
    ]
    per = 15
    hold = 18
    N = len(events) * per + hold
    slot_x = [320, 490, 660]
    slot_names = ["A", "B", "C"]
    frames = []
    for f in range(N):
        img, d = base("CEP 模式匹配：在事件流中发现连续大额交易", "第 11 章 · CEP",
                      "Pattern: A → B → C（每笔金额 > 1000），within 1 分钟")
        # 顶部事件流区域
        rr(d, [40, 96, 920, 192], r=14, fill=C['panel'], outline=C['border'])
        d.text((58, 108), "交易事件流", font=F(13, True), fill=C['muted'])
        # 匹配器
        matcher = [180, 220, 780, 400]
        rr(d, matcher, r=14, fill=C['panel'], outline=C['border'])
        d.text((200, 232), "CEP 匹配器（NFA）", font=F(14, True), fill=C['text'])
        # 已填充的槽位
        filled = {}
        for i, (u, a, slot) in enumerate(events):
            if slot >= 0 and f >= (i + 1) * per:
                filled[slot] = (u, a, (i + 1) * per)
        for s in range(3):
            sx = slot_x[s]
            box = [sx - 66, 286, sx + 66, 372]
            is_filled = s in filled
            flash = is_filled and (f - filled[s][2] < 8)
            rr(d, box, r=12,
               fill=C['green_l'] if is_filled else C['gray_l'],
               outline=C['green'] if is_filled else C['border'],
               width=3 if flash else 2)
            ctext(d, sx, 292, f"{slot_names[s]} · 金额>1000", F(12, True),
                  C['green'] if is_filled else C['muted'])
            if is_filled:
                u, a, _ = filled[s]
                ctext(d, sx, 318, f"{u}  {a}", F(14, True), C['text'])
                ctext(d, sx, 342, f"t + {s * 10}s", F(11), C['muted'])
            else:
                ctext(d, sx, 328, "等待事件…", F(12), C['muted'])
            if s < 2:
                arrow(d, sx + 68, 329, slot_x[s + 1] - 70, 329, C['muted'], width=2, head=7)
        # 右侧 within 时间与 NFA 状态
        side = [800, 220, 930, 400]
        rr(d, side, r=14, fill=C['panel'], outline=C['border'])
        d.text((816, 232), "within 1 分钟", font=F(13, True), fill=C['text'])
        elapsed = 20.0 * clamp(f / (N - 1))
        remain = 60.0 - elapsed
        ctext(d, 865, 262, f"剩余 {remain:.0f}s", F(14, True), C['blue'])
        rr(d, [816, 292, 914, 302], r=5, fill="#e2e8f0")
        rr(d, [816, 292, 816 + 98 * (remain / 60), 302], r=5, fill=C['blue'])
        exp = len(filled)
        exp_txt = slot_names[exp] if exp < 3 else "匹配完成"
        ctext(d, 865, 322, "期望下一个", F(11), C['muted'])
        ctext(d, 865, 344, exp_txt, F(15, True), C['green'] if exp == 3 else C['orange'])
        # 结果区
        result = [180, 420, 930, 500]
        if f >= 5 * per:
            rr(d, result, r=14, fill=C['green_l'], outline=C['green'], width=3)
            ctext(d, 555, 434, "匹配成功：alice [1200, 1500, 2200]，合计 4900.00（耗时 20s）", F(16, True), C['green'])
            ctext(d, 555, 466, "连续三笔大额交易触发风控告警；金额不足或非目标用户的事件被自动忽略", F(12), C['muted'])
        else:
            rr(d, result, r=14, fill=C['panel'], outline=C['border'])
            ctext(d, 555, 444, "等待匹配：A → B → C", F(15, True), C['muted'])
            ctext(d, 555, 472, "只有满足条件的事件才会进入槽位，不匹配的事件直接跳过", F(12), C['muted'])
        # 当前事件卡片
        if f < len(events) * per:
            i = f // per
            p = (f - i * per) / per
            u, a, slot = events[i]
            col = C['blue'] if slot >= 0 else "#94a3b8"
            if p < 0.45:
                cx = lerp(880, 480, ease(p / 0.45))
                cy = 146
                chip(d, cx, cy, f"{u}  {a}", col, "#ffffff", f=F(14, True), pad_x=14)
            elif p < 0.68:
                chip(d, 480, 146, f"{u}  {a}", col, "#ffffff", f=F(14, True), pad_x=14)
                verdict = f"匹配 {slot_names[slot]}" if slot >= 0 else "不匹配，跳过"
                vcol = C['green'] if slot >= 0 else C['red']
                ctext(d, 620, 136, verdict, F(13, True), vcol)
            else:
                if slot >= 0:
                    pp = ease((p - 0.68) / 0.32)
                    tx, ty = slot_x[slot], 329
                    cx = lerp(480, tx, pp)
                    cy = lerp(146, ty, pp)
                    chip(d, cx, cy, f"{u} {a}", col, "#ffffff", f=F(12, True), pad_x=10)
                else:
                    cx = lerp(480, 700, ease((p - 0.68) / 0.32))
                    chip(d, cx, 146, f"{u} {a}", "#cbd5e1", C['slate'], f=F(13, True), pad_x=12)
        frames.append(img)
    save_gif(frames, "cep-pattern.gif")
    preview(frames, "cep-pattern")


ANIMATIONS = [
    ("watermark-window", watermark_window),
    ("window-types", window_types),
    ("checkpoint-barrier", checkpoint_barrier),
    ("exactly-once", exactly_once),
    ("fault-recovery", fault_recovery),
    ("state-keyby", state_keyby),
    ("salt-skew", salt_skew),
    ("backpressure", backpressure),
    ("cep-pattern", cep_pattern),
]


def main():
    global OUT, PREV
    parser = argparse.ArgumentParser(description="生成 Flink 课程 GIF 动图")
    parser.add_argument("--only", default="",
                        help="只生成指定动图，逗号分隔，例如 watermark-window,window-types")
    parser.add_argument("--out-dir", default=str(OUT),
                        help=f"输出目录（默认 {OUT}）")
    parser.add_argument("--preview-dir", default=None,
                        help="可选：同时输出 2x2 预览拼图到该目录，便于检查排版")
    args = parser.parse_args()
    OUT = Path(args.out_dir)
    PREV = Path(args.preview_dir) if args.preview_dir else None
    selected = {s.strip() for s in args.only.split(",") if s.strip()}
    valid = {name for name, _ in ANIMATIONS}
    unknown = selected - valid
    if unknown:
        parser.error(f"未知动图：{', '.join(sorted(unknown))}；可选：{', '.join(sorted(valid))}")
    for name, fn in ANIMATIONS:
        if not selected or name in selected:
            fn()


if __name__ == "__main__":
    main()
