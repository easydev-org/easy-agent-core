package core

import (
	"bytes"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"

	"github.com/disintegration/imaging"
	_ "golang.org/x/image/webp"
)

// Limits mirroring opencode's image reader: auto-resize true, max 2000x2000,
// max base64 size 5 MiB. When an image exceeds them it is downscaled and
// re-encoded (JPEG first for opaque photos, PNG for preserving alpha) until it
// fits the byte budget.
const (
	imageMaxWidth      = 2000
	imageMaxHeight     = 2000
	imageMaxBase64Size = 5 * 1024 * 1024 // 5242880
)

// normalizeImage enforces the size limits. It returns the (possibly re-encoded)
// bytes, media type, and whether a resize/re-encode happened. Inputs that are
// already within limits (and small enough / not oversized PNGs) are returned
// unchanged. Invalid images are returned unchanged (caller already sniffed).
func normalizeImage(data []byte) ([]byte, string, bool) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 {
		return data, "", false
	}
	mt := imageMediaType(format)
	// base64-encoded size matters for the gateway payload budget
	b64 := func(n int) int { return (n + 2) / 3 * 4 }
	within := cfg.Width <= imageMaxWidth && cfg.Height <= imageMaxHeight && b64(len(data)) <= imageMaxBase64Size
	// Small images need no re-encode; only oversized PNGs get converted to JPEG
	// when that actually makes them smaller (opencode heuristic).
	if within {
		if format != "png" || len(data) <= 300*1024 || int64(cfg.Width)*int64(cfg.Height) <= 1_000_000 {
			return data, mt, false
		}
	}
	// Decompression-bomb guard.
	if int64(cfg.Width)*int64(cfg.Height) > 80_000_000 {
		return data, mt, false
	}
	img, err := imaging.Decode(bytes.NewReader(data), imaging.AutoOrientation(true))
	if err != nil {
		return data, mt, false
	}
	hasAlpha := imageHasAlpha(img)
	// Candidate scales: fit to max 2000, then 75% steps (opencode: 32 steps max).
	w, h := img.Bounds().Dx(), img.Bounds().Dy()
	scale := 1.0
	if cfg.Width > imageMaxWidth || cfg.Height > imageMaxHeight {
		sx := float64(imageMaxWidth) / float64(cfg.Width)
		sy := float64(imageMaxHeight) / float64(cfg.Height)
		if sx < sy {
			scale = sx
		} else {
			scale = sy
		}
	}
	for step := 0; step < 32; step++ {
		tw := int(float64(w) * scale)
		th := int(float64(h) * scale)
		if tw < 1 {
			tw = 1
		}
		if th < 1 {
			th = 1
		}
		var cand image.Image = img
		if tw != w || th != h {
			cand = imaging.Resize(img, tw, th, imaging.Lanczos)
		}
		// Try JPEG (usually much smaller) unless alpha must be preserved; try
		// PNG first for alpha or tiny images.
		type enc struct {
			mime string
			enc  func(*bytes.Buffer) error
		}
		var tries []enc
		jpegEnc := func(b *bytes.Buffer) error { return jpeg.Encode(b, cand, &jpeg.Options{Quality: 85}) }
		pngEnc := func(b *bytes.Buffer) error { return png.Encode(b, cand) }
		if hasAlpha || tw*th <= 1_000_000 {
			tries = []enc{{"image/png", pngEnc}, {"image/jpeg", jpegEnc}}
		} else {
			tries = []enc{{"image/jpeg", jpegEnc}, {"image/png", pngEnc}}
		}
		for _, e := range tries {
			var buf bytes.Buffer
			if err := e.enc(&buf); err != nil {
				continue
			}
			// Accept the first encoding that fits the byte budget.
			if b64(buf.Len()) <= imageMaxBase64Size {
				// Within limits already: only keep it if smaller than input.
				if within && buf.Len() >= len(data) {
					continue
				}
				return buf.Bytes(), e.mime, true
			}
		}
		if tw == 1 && th == 1 {
			break
		}
		scale *= 0.75
	}
	return data, mt, false
}

func imageMediaType(format string) string {
	switch format {
	case "png":
		return "image/png"
	case "jpeg":
		return "image/jpeg"
	case "gif":
		return "image/gif"
	case "webp":
		return "image/webp"
	}
	return "image/" + format
}

func imageHasAlpha(img image.Image) bool {
	if _, ok := img.(*image.Gray); ok {
		return false
	}
	switch img.(type) {
	case *image.YCbCr:
		return false
	}
	b := img.Bounds()
	for y := b.Min.Y; y < b.Max.Y; y += 2 {
		for x := b.Min.X; x < b.Max.X; x += 2 {
			_, _, _, a := img.At(x, y).RGBA()
			if a < 0xffff {
				return true
			}
		}
	}
	return false
}

var _ = gif.Decode
