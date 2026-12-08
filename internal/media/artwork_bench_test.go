package media

import (
	"image"
	"testing"
)

func BenchmarkResizeArtwork_2Pass(b *testing.B) {
	// Representative 1920x1080 backdrop resized to w780 (780x438).
	src := image.NewNRGBA(image.Rect(0, 0, 1920, 1080))
	for i := 0; i < len(src.Pix); i += 4 {
		src.Pix[i] = byte(i)
		src.Pix[i+1] = byte(i >> 2)
		src.Pix[i+2] = byte(i >> 4)
		src.Pix[i+3] = 255
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst := resizeNRGBAArea(src, 780, 438, false)
		if dst.Bounds().Dx() != 780 {
			b.Fatalf("unexpected width %d", dst.Bounds().Dx())
		}
	}
}
