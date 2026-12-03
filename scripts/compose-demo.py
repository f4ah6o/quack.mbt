import json
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

work = Path("test-results/demo-frames")
frames = json.loads((work / "frames.json").read_text())
destination = Path("test-results/quack-two-tabs.gif")
font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 19)
bold = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", 18)
stills = []
for index, entry in enumerate(frames):
    with Image.open(work / f"{index}-server.png") as left, Image.open(work / f"{index}-client.png") as right:
        width, height = left.size
        pane_gap = 12
        top = 68
        canvas = Image.new("RGB", (2 * width + 3 * pane_gap, top + height + pane_gap), "#101513")
        draw = ImageDraw.Draw(canvas)
        draw.text((22, 10), entry["label"], font=font, fill="#e7efe8")
        for x, caption, screenshot in (
            (pane_gap, "Server tab  ·  Wasm-GC", left),
            (width + 2 * pane_gap, "Client tab  ·  JS", right),
        ):
            draw.rounded_rectangle((x, 40, x + width - 1, top + height), radius=7,
                                   fill="#27352d", outline="#4e6456")
            draw.text((x + 13, 44), caption, font=bold, fill="#c2eea0")
            canvas.paste(screenshot.convert("RGB"), (x, top))
        stills.append(canvas.quantize(colors=128, dither=Image.Dither.NONE))
stills[0].save(destination, save_all=True, append_images=stills[1:],
               duration=[entry["duration"] for entry in frames], loop=0, optimize=True)
with Image.open(destination) as gif:
    assert gif.n_frames == len(frames)
    print(f"{destination}: {gif.width} × {gif.height}, {gif.n_frames} frames, {destination.stat().st_size} bytes")
