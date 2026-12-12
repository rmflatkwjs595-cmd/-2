# -*- coding: utf-8 -*-
"""PWA/앱 아이콘 생성 (192, 512, 안드로이드 mipmap + adaptive icon).

    python3 tools/make_icons.py

디자인: 짙은 네이비 배경(#0b0f17→#12203a) 위에 에메랄드/골드 상승 캔들 3개 + 골드 추세선,
오른쪽 아래에 금색 테두리의 작은 'US' 배지 — 미국주식 앱임을 한눈에 보여 준다.
"""
import os

from PIL import Image, ImageDraw, ImageFont

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

BG_TOP = (10, 14, 22)
BG_BOT = (18, 32, 58)
GRID = (30, 38, 54)
EMERALD = (52, 211, 153)
EMERALD_SOFT = (20, 110, 84)
EMERALD_BRIGHT = (96, 230, 170)
GOLD = (224, 180, 100)
GOLD_SOFT = (154, 116, 32)
INK = (236, 238, 243)

FONT_CANDIDATES = (
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/truetype/freefont/FreeSansBold.ttf",
)


def _font(px):
    for path in FONT_CANDIDATES:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, px)
            except Exception:                               # noqa: BLE001
                continue
    try:
        return ImageFont.load_default(px)
    except Exception:                                       # noqa: BLE001
        return ImageFont.load_default()


def _art(d, S, scale=1.0, offset=(0.0, 0.0), badge=True):
    """캔들 3개 + 우상향 추세선 + US 배지를 S 기준 좌표로 그린다(scale·offset으로 축소 이동)."""
    u = S / 512.0 * scale
    ox, oy = offset

    def X(v):
        return ox + v * u

    def Y(v):
        return oy + v * u

    def candle(cx, body_top, body_bot, half_w, wick_top, wick_bot, color):
        d.line([(X(cx), Y(wick_top)), (X(cx), Y(wick_bot))],
               fill=color, width=max(2, int(S / 80 * scale)))
        d.rounded_rectangle([X(cx - half_w), Y(body_top), X(cx + half_w), Y(body_bot)],
                            radius=max(2, int(S / 80 * scale)), fill=color)

    candle(148, 312, 398, 24, 284, 424, EMERALD_SOFT)
    candle(244, 252, 344, 24, 222, 374, EMERALD)
    candle(340, 182, 278, 24, 152, 312, EMERALD_BRIGHT)

    pts = [(X(92), Y(344)), (X(196), Y(292)), (X(300), Y(238)), (X(414), Y(152))]
    d.line(pts, fill=GOLD, width=max(3, int(S * 0.024 * scale)), joint="curve")
    ax, ay = pts[-1]
    d.polygon([(ax, ay), (ax - 44 * u, ay + 6 * u), (ax - 8 * u, ay + 46 * u)], fill=GOLD)

    if not badge:
        return

    # 'US' 배지 — 금색 테두리 원 + 흰 글자
    r = S * 0.132 * scale
    cx, cy = X(404), Y(398)
    ring = max(2, int(S * 0.017 * scale))
    d.ellipse([cx - r, cy - r, cx + r, cy + r], fill=(11, 15, 23), outline=GOLD, width=ring)
    fs = max(9, int(r * 1.05))
    f = _font(fs)
    text = "US"
    tb = d.textbbox((0, 0), text, font=f)
    tw, th = tb[2] - tb[0], tb[3] - tb[1]
    d.text((cx - tw / 2 - tb[0], cy - th / 2 - tb[1]), text, font=f, fill=INK)


def rounded_icon(size, badge=True):
    S = size
    img = Image.new("RGB", (S, S), BG_TOP)
    d = ImageDraw.Draw(img)
    for y in range(S):
        t = y / max(1, S - 1)
        c = tuple(int(BG_TOP[i] + (BG_BOT[i] - BG_TOP[i]) * t) for i in range(3))
        d.line([(0, y), (S, y)], fill=c)

    step = S // 8
    for x in range(step, S, step):
        d.line([(x, 0), (x, S)], fill=GRID)
    for y in range(step, S, step):
        d.line([(0, y), (S, y)], fill=GRID)

    _art(d, S, badge=badge)

    mask = Image.new("L", (S, S), 0)
    ImageDraw.Draw(mask).rounded_rectangle([0, 0, S - 1, S - 1], radius=int(S * 0.22), fill=255)
    out = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    out.paste(img, (0, 0), mask)
    return out


def adaptive_foreground(size):
    """adaptive 아이콘 전경: 투명 배경 + 안전 영역(108dp 중 66dp)에 맞춘 아트."""
    S = size
    img = Image.new("RGBA", (S, S), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    art_px = S * 0.62
    off = (S - art_px) / 2.0
    _art(d, S, scale=art_px / S, offset=(off, off))
    return img


ADAPTIVE_XML = """<?xml version="1.0" encoding="utf-8"?>
<adaptive-icon xmlns:android="http://schemas.android.com/apk/res/android">
    <background android:drawable="@color/ic_launcher_background" />
    <foreground android:drawable="@mipmap/ic_launcher_foreground" />
    <monochrome android:drawable="@mipmap/ic_launcher_foreground" />
</adaptive-icon>
"""

COLORS_XML = """<?xml version="1.0" encoding="utf-8"?>
<resources>
    <color name="ic_launcher_background">#0b0f17</color>
</resources>
"""


def main():
    for size in (192, 512):
        rounded_icon(size).save(os.path.join(HERE, "icon-%d.png" % size))
        print("icon-%d.png" % size)

    densities = {"mdpi": 48, "hdpi": 72, "xhdpi": 96, "xxhdpi": 144, "xxxhdpi": 192}
    fg_densities = {"mdpi": 108, "hdpi": 162, "xhdpi": 216, "xxhdpi": 324, "xxxhdpi": 432}
    for name, px in densities.items():
        d = os.path.join(HERE, "android", "app", "src", "main", "res", "mipmap-" + name)
        os.makedirs(d, exist_ok=True)
        flat = Image.new("RGB", (px, px), BG_TOP)
        ic = rounded_icon(px * 4, badge=px >= 96).resize((px, px), Image.LANCZOS)
        flat.paste(ic, (0, 0), ic)
        flat.save(os.path.join(d, "ic_launcher.png"))
        print("mipmap-%s/ic_launcher.png" % name)

    for name, px in fg_densities.items():
        d = os.path.join(HERE, "android", "app", "src", "main", "res", "mipmap-" + name)
        os.makedirs(d, exist_ok=True)
        adaptive_foreground(px).save(os.path.join(d, "ic_launcher_foreground.png"))
        print("mipmap-%s/ic_launcher_foreground.png" % name)

    res = os.path.join(HERE, "android", "app", "src", "main", "res")
    anydpi = os.path.join(res, "mipmap-anydpi-v26")
    os.makedirs(anydpi, exist_ok=True)
    with open(os.path.join(anydpi, "ic_launcher.xml"), "w", encoding="utf-8") as f:
        f.write(ADAPTIVE_XML)
    os.makedirs(os.path.join(res, "values"), exist_ok=True)
    with open(os.path.join(res, "values", "colors.xml"), "w", encoding="utf-8") as f:
        f.write(COLORS_XML)
    print("mipmap-anydpi-v26/ic_launcher.xml, values/colors.xml")


if __name__ == "__main__":
    main()
