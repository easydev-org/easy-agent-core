package core

import (
	"bytes"
	"image"
	"image/color"
	"image/png"
	"testing"
)

func TestNormalizeImageDownscalesOversized(t *testing.T) {
	// 3000x1200 noisy PNG -> above 2000 width, must be resized to <=2000.
	img := image.NewRGBA(image.Rect(0, 0, 3000, 1200))
	for y := 0; y < 1200; y++ {
		for x := 0; x < 3000; x++ {
			img.Set(x, y, color.RGBA{uint8(x), uint8(y), uint8(x ^ y), 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	out, mt, resized := normalizeImage(buf.Bytes())
	if !resized {
		t.Fatalf("expected resize for 3000x1200 png")
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Width > imageMaxWidth || cfg.Height > imageMaxHeight {
		t.Fatalf("still too large: %dx%d (%s)", cfg.Width, cfg.Height, mt)
	}
	if (len(out)+2)/3*4 > imageMaxBase64Size {
		t.Fatalf("still over base64 budget: %d", len(out))
	}
}

func TestNormalizeImageLeavesSmallAlone(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 64, 64))
	for y := 0; y < 64; y++ {
		for x := 0; x < 64; x++ {
			img.Set(x, y, color.RGBA{255, 0, 0, 255})
		}
	}
	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	in := buf.Bytes()
	out, _, resized := normalizeImage(in)
	if resized || !bytes.Equal(out, in) {
		t.Fatalf("small image should be unchanged (resized=%v)", resized)
	}
}
