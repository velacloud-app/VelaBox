package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
)

const (
	localThumbMinBytes   = 180 * 1024 // 180 KiB: skip re-encoding already small artwork
	thumbMaxSourcePixels = 40_000_000 // 40 MP memory guardrail for NAS devices
	thumbJPEGQuality     = 84
)

// artworkTargetWidth returns the maximum target width in pixels for size,
// or 0 when no server-side resizing should be performed.
func artworkTargetWidth(size string) int {
	switch strings.ToLower(strings.TrimSpace(size)) {
	case "w342":
		return 342
	case "w500":
		return 500
	case "w780":
		return 780
	case "w1280":
		return 1280
	case "original", "":
		return 0
	default:
		return 0
	}
}

func (m *ArtworkManager) thumbMinSourceBytes() int64 {
	m.mu.RLock()
	v := m.thumbMinBytes
	m.mu.RUnlock()
	if v > 0 {
		return v
	}
	return localThumbMinBytes
}

func (m *ArtworkManager) thumbCacheBasePath(sourceKey string, fileSize, fileMtime int64, size string) (basePath, keyHash string) {
	key := fmt.Sprintf("v1|%s|%d|%d|%s", sourceKey, fileSize, fileMtime, size)
	sum := sha256.Sum256([]byte(key))
	keyHash = hex.EncodeToString(sum[:])
	return filepath.Join(m.CacheDir(), "thumb", keyHash), keyHash
}

func (m *ArtworkManager) findCachedThumbFile(basePath, srcExt string) (path, ext string, fi os.FileInfo, ok bool) {
	exts := []string{".jpg", ".png"}
	if strings.EqualFold(srcExt, ".png") {
		exts = []string{".png", ".jpg"}
	}
	for _, candidateExt := range exts {
		cand := basePath + candidateExt
		cfi, err := os.Stat(cand)
		if err == nil && cfi.Mode().IsRegular() && cfi.Size() > 0 && cfi.Size() <= maxArtworkBytes {
			return cand, candidateExt, cfi, true
		}
	}
	return "", "", nil, false
}

func computeCachedThumbETag(keyHash string, fileSize int64) string {
	prefix := keyHash
	if len(prefix) > 24 {
		prefix = prefix[:24]
	}
	return fmt.Sprintf("\"thb-%s-%x\"", prefix, fileSize)
}

// serveCachedThumbnailConditional serves a pure-Go resized thumbnail from <CacheDir>/thumb/
// with singleflight deduplication, ETag/304 short-circuiting, and automatic fallback to
// the original file when resizing is unnecessary or the image cannot be decoded.
func (m *ArtworkManager) serveCachedThumbnailConditional(
	ctx context.Context,
	srcPath, srcExt, sourceKey string,
	fileSize, fileMtime int64,
	origETag, size string,
	targetWidth int,
	ifNoneMatch string,
) (data []byte, contentType string, etag string, notModified bool, err error) {
	basePath, keyHash := m.thumbCacheBasePath(sourceKey, fileSize, fileMtime, size)
	memKey := "thb:" + keyHash

	// Tier-0 fast path: in-memory byte-bounded LRU (0 syscalls).
	if d, ct, tag, ok := m.memLRU.Get(memKey); ok && len(d) > 0 {
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		return d, ct, tag, false, nil
	}

	// Tier-1 fast path: metadata-only 304 or direct disk cache hit.
	if thumbPath, thumbExt, tfi, ok := m.findCachedThumbFile(basePath, srcExt); ok {
		touchCacheFileIfStale(thumbPath, tfi.ModTime())
		tag := computeCachedThumbETag(keyHash, tfi.Size())
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		if d, rErr := os.ReadFile(thumbPath); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
			ct := detectArtworkContentType(thumbExt, d)
			tag = computeCachedThumbETag(keyHash, int64(len(d)))
			m.memLRU.Put(memKey, d, ct, tag)
			return d, ct, tag, false, nil
		}
	}

	sfKey := "thumb:" + keyHash
	res, err := m.sf.Do(ctx, sfKey, func(workCtx context.Context) (artworkResult, error) {
		if d, ct, tag, ok := m.memLRU.Get(memKey); ok && len(d) > 0 {
			return artworkResult{data: d, contentType: ct, etag: tag}, nil
		}
		if thumbPath, thumbExt, tfi, ok := m.findCachedThumbFile(basePath, srcExt); ok {
			touchCacheFileIfStale(thumbPath, tfi.ModTime())
			if d, rErr := os.ReadFile(thumbPath); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
				ct := detectArtworkContentType(thumbExt, d)
				tag := computeCachedThumbETag(keyHash, int64(len(d)))
				m.memLRU.Put(memKey, d, ct, tag)
				return artworkResult{
					data:        d,
					contentType: ct,
					etag:        tag,
				}, nil
			}
		}

		srcData, rErr := readBoundedArtworkFile(srcPath)
		if rErr != nil {
			return artworkResult{}, rErr
		}
		origCT := detectArtworkContentType(srcExt, srcData)

		resizedData, resizedCT, resizedExt, resized := m.resizeArtworkBounded(workCtx, srcData, targetWidth)
		if !resized || len(resizedData) == 0 || len(resizedData) > maxArtworkBytes {
			// Cache pass-through images in RAM LRU too so narrow/undecodable files
			// never re-read and re-decode from disk on every request.
			m.memLRU.Put(memKey, srcData, origCT, origETag)
			return artworkResult{
				data:        srcData,
				contentType: origCT,
				etag:        origETag,
			}, nil
		}

		thumbPath := basePath + resizedExt
		if wErr := writeFileAtomically(thumbPath, resizedData); wErr == nil {
			newTotal := m.cacheBytes.Add(int64(len(resizedData)))
			if capBytes := m.configuredMaxBytes(); capBytes > 0 && (!m.cacheBytesReady.Load() || newTotal > capBytes) {
				m.scheduleAutoPrune(capBytes)
			}
		}
		tag := computeCachedThumbETag(keyHash, int64(len(resizedData)))
		m.memLRU.Put(memKey, resizedData, resizedCT, tag)
		return artworkResult{
			data:        resizedData,
			contentType: resizedCT,
			etag:        tag,
		}, nil
	})
	if err != nil {
		return nil, "", "", false, err
	}
	if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, res.etag) {
		return nil, "", res.etag, true, nil
	}
	return res.data, res.contentType, res.etag, false, nil
}

func (m *ArtworkManager) resizeArtworkBounded(ctx context.Context, srcData []byte, targetWidth int) ([]byte, string, string, bool) {
	if m != nil && m.resizeSem != nil {
		select {
		case m.resizeSem <- struct{}{}:
			defer func() { <-m.resizeSem }()
		case <-ctx.Done():
			return nil, "", "", false
		}
	}
	return resizeArtworkImage(srcData, targetWidth)
}

func readBoundedArtworkFile(cleanPath string) ([]byte, error) {
	f, err := os.Open(cleanPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxArtworkBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, errors.New("empty artwork file")
	}
	if len(data) > maxArtworkBytes {
		return nil, fmt.Errorf("artwork file exceeds %d bytes", maxArtworkBytes)
	}
	return data, nil
}

// resizeArtworkImage downscales a JPEG or PNG image in pure Go so its width equals targetWidth.
// Returns resized=false when the source is already narrow enough, exceeds the 40 MP memory guardrail,
// or cannot be decoded (e.g. WebP), allowing callers to fall back to the original bytes seamlessly.
func resizeArtworkImage(srcData []byte, targetWidth int) (data []byte, contentType string, ext string, resized bool) {
	if targetWidth <= 0 || len(srcData) == 0 {
		return nil, "", "", false
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(srcData))
	if err != nil || cfg.Width <= 0 || cfg.Height <= 0 {
		return nil, "", "", false
	}
	if int64(cfg.Width)*int64(cfg.Height) > thumbMaxSourcePixels {
		return nil, "", "", false
	}
	if cfg.Width <= targetWidth {
		return nil, "", "", false
	}

	img, decFormat, err := image.Decode(bytes.NewReader(srcData))
	if err != nil || img == nil {
		return nil, "", "", false
	}
	if decFormat != "" {
		format = decFormat
	}

	srcNRGBA, hasAlpha := decodeToNRGBA(img, format)
	srcW := srcNRGBA.Bounds().Dx()
	srcH := srcNRGBA.Bounds().Dy()
	if srcW <= targetWidth || srcH <= 0 {
		return nil, "", "", false
	}

	dstW := targetWidth
	dstH := int(math.Round(float64(srcH) * float64(dstW) / float64(srcW)))
	if dstH < 1 {
		dstH = 1
	}

	var dst *image.NRGBA
	if srcW > dstW*2 || srcH > dstH*2 {
		dst = resizeNRGBAArea(srcNRGBA, dstW, dstH, hasAlpha)
	} else {
		dst = resizeNRGBABilinear(srcNRGBA, dstW, dstH, hasAlpha)
	}

	var buf bytes.Buffer
	if format == "png" && hasAlpha {
		enc := png.Encoder{CompressionLevel: png.BestSpeed}
		if err := enc.Encode(&buf, dst); err != nil {
			return nil, "", "", false
		}
		return buf.Bytes(), "image/png", ".png", true
	}

	if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: thumbJPEGQuality}); err != nil {
		return nil, "", "", false
	}
	return buf.Bytes(), "image/jpeg", ".jpg", true
}

// decodeToNRGBA converts img into a normalized (0,0)-(w,h) *image.NRGBA and reports
// whether any pixel has non-opaque alpha (< 255).
func decodeToNRGBA(img image.Image, format string) (*image.NRGBA, bool) {
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= 0 || h <= 0 {
		return image.NewNRGBA(image.Rect(0, 0, 0, 0)), false
	}

	switch s := img.(type) {
	case *image.NRGBA:
		if b.Min.X == 0 && b.Min.Y == 0 {
			if format == "jpeg" {
				return s, false
			}
			return s, scanNRGBAHasAlpha(s, w, h)
		}
		dst := image.NewNRGBA(image.Rect(0, 0, w, h))
		hasAlpha := false
		for y := 0; y < h; y++ {
			sOff := s.PixOffset(b.Min.X, b.Min.Y+y)
			dOff := y * dst.Stride
			row := dst.Pix[dOff : dOff+w*4]
			copy(row, s.Pix[sOff:sOff+w*4])
			if format != "jpeg" && !hasAlpha {
				for i := 3; i < len(row); i += 4 {
					if row[i] < 255 {
						hasAlpha = true
						break
					}
				}
			}
		}
		return dst, hasAlpha

	case *image.YCbCr:
		dst := image.NewNRGBA(image.Rect(0, 0, w, h))
		fastSubsample := b.Min.X == 0 && b.Min.Y == 0 &&
			(s.SubsampleRatio == image.YCbCrSubsampleRatio420 ||
				s.SubsampleRatio == image.YCbCrSubsampleRatio422 ||
				s.SubsampleRatio == image.YCbCrSubsampleRatio444 ||
				s.SubsampleRatio == image.YCbCrSubsampleRatio440)
		xShift := uint(0)
		if s.SubsampleRatio == image.YCbCrSubsampleRatio420 || s.SubsampleRatio == image.YCbCrSubsampleRatio422 {
			xShift = 1
		}
		for y := 0; y < h; y++ {
			sy := b.Min.Y + y
			dRow := dst.Pix[y*dst.Stride:]
			if fastSubsample {
				yRow := s.Y[s.YOffset(0, sy):]
				cOffBase := s.COffset(0, sy)
				cbRow := s.Cb[cOffBase:]
				crRow := s.Cr[cOffBase:]
				for x := 0; x < w; x++ {
					cx := x >> xShift
					r, g, bv := color.YCbCrToRGB(yRow[x], cbRow[cx], crRow[cx])
					off := x * 4
					dRow[off] = r
					dRow[off+1] = g
					dRow[off+2] = bv
					dRow[off+3] = 255
				}
				continue
			}
			for x := 0; x < w; x++ {
				sx := b.Min.X + x
				yi := s.YOffset(sx, sy)
				ci := s.COffset(sx, sy)
				r, g, bv := color.YCbCrToRGB(s.Y[yi], s.Cb[ci], s.Cr[ci])
				off := x * 4
				dRow[off] = r
				dRow[off+1] = g
				dRow[off+2] = bv
				dRow[off+3] = 255
			}
		}
		return dst, false

	case *image.RGBA:
		dst := image.NewNRGBA(image.Rect(0, 0, w, h))
		hasAlpha := false
		for y := 0; y < h; y++ {
			sRow := s.Pix[s.PixOffset(b.Min.X, b.Min.Y+y):]
			dRow := dst.Pix[y*dst.Stride:]
			for x := 0; x < w; x++ {
				off := x * 4
				a := sRow[off+3]
				switch a {
				case 255:
					dRow[off] = sRow[off]
					dRow[off+1] = sRow[off+1]
					dRow[off+2] = sRow[off+2]
					dRow[off+3] = 255
				case 0:
					hasAlpha = true
					dRow[off] = 0
					dRow[off+1] = 0
					dRow[off+2] = 0
					dRow[off+3] = 0
				default:
					hasAlpha = true
					au := uint32(a)
					half := au / 2
					r := (uint32(sRow[off])*255 + half) / au
					g := (uint32(sRow[off+1])*255 + half) / au
					bv := (uint32(sRow[off+2])*255 + half) / au
					if r > 255 {
						r = 255
					}
					if g > 255 {
						g = 255
					}
					if bv > 255 {
						bv = 255
					}
					dRow[off] = uint8(r)
					dRow[off+1] = uint8(g)
					dRow[off+2] = uint8(bv)
					dRow[off+3] = a
				}
			}
		}
		return dst, hasAlpha

	case *image.Gray:
		dst := image.NewNRGBA(image.Rect(0, 0, w, h))
		for y := 0; y < h; y++ {
			sRow := s.Pix[s.PixOffset(b.Min.X, b.Min.Y+y):]
			dRow := dst.Pix[y*dst.Stride:]
			for x := 0; x < w; x++ {
				v := sRow[x]
				off := x * 4
				dRow[off] = v
				dRow[off+1] = v
				dRow[off+2] = v
				dRow[off+3] = 255
			}
		}
		return dst, false

	case *image.Paletted:
		pal := make([][4]uint8, len(s.Palette))
		for i, c := range s.Palette {
			nc := color.NRGBAModel.Convert(c).(color.NRGBA)
			pal[i] = [4]uint8{nc.R, nc.G, nc.B, nc.A}
		}
		dst := image.NewNRGBA(image.Rect(0, 0, w, h))
		hasAlpha := false
		for y := 0; y < h; y++ {
			sRow := s.Pix[s.PixOffset(b.Min.X, b.Min.Y+y):]
			dRow := dst.Pix[y*dst.Stride:]
			for x := 0; x < w; x++ {
				idx := int(sRow[x])
				var p [4]uint8
				if idx < len(pal) {
					p = pal[idx]
				}
				if p[3] < 255 {
					hasAlpha = true
				}
				off := x * 4
				dRow[off] = p[0]
				dRow[off+1] = p[1]
				dRow[off+2] = p[2]
				dRow[off+3] = p[3]
			}
		}
		return dst, hasAlpha

	default:
		dst := image.NewNRGBA(image.Rect(0, 0, w, h))
		hasAlpha := false
		for y := 0; y < h; y++ {
			sy := b.Min.Y + y
			dRow := dst.Pix[y*dst.Stride:]
			for x := 0; x < w; x++ {
				nc := color.NRGBAModel.Convert(img.At(b.Min.X+x, sy)).(color.NRGBA)
				if nc.A < 255 {
					hasAlpha = true
				}
				off := x * 4
				dRow[off] = nc.R
				dRow[off+1] = nc.G
				dRow[off+2] = nc.B
				dRow[off+3] = nc.A
			}
		}
		return dst, hasAlpha
	}
}

func scanNRGBAHasAlpha(s *image.NRGBA, w, h int) bool {
	for y := 0; y < h; y++ {
		row := s.Pix[y*s.Stride : y*s.Stride+w*4]
		for i := 3; i < len(row); i += 4 {
			if row[i] < 255 {
				return true
			}
		}
	}
	return false
}

type areaSpan struct {
	i0, i1        int
	leftW, rightW float64
	totalW        float64
}

func buildAreaSpans(srcLen, dstLen int) []areaSpan {
	spans := make([]areaSpan, dstLen)
	scale := float64(srcLen) / float64(dstLen)
	maxF := float64(srcLen)
	for d := 0; d < dstLen; d++ {
		f0 := float64(d) * scale
		f1 := float64(d+1) * scale
		if f1 > maxF {
			f1 = maxF
		}
		i0 := int(math.Floor(f0))
		i1 := int(math.Ceil(f1))
		if i0 < 0 {
			i0 = 0
		}
		if i1 > srcLen {
			i1 = srcLen
		}
		if i1 <= i0 {
			i1 = i0 + 1
			if i1 > srcLen {
				i0 = srcLen - 1
				i1 = srcLen
			}
		}
		sp := areaSpan{i0: i0, i1: i1, totalW: f1 - f0}
		if i1 == i0+1 {
			sp.leftW = f1 - f0
		} else {
			sp.leftW = float64(i0+1) - f0
			sp.rightW = f1 - float64(i1-1)
		}
		spans[d] = sp
	}
	return spans
}

// resizeNRGBAArea performs exact fractional-area box filtering for high-ratio downscaling (>2x)
// using a streaming 2-pass separable horizontal+vertical decomposition with L1-resident row buffers
// (zero multi-MB intermediate allocations, 100% sequential row-major memory scans, premultiplied alpha).
func resizeNRGBAArea(src *image.NRGBA, dstW, dstH int, hasAlpha bool) *image.NRGBA {
	srcW := src.Bounds().Dx()
	srcH := src.Bounds().Dy()
	dst := image.NewNRGBA(image.Rect(0, 0, dstW, dstH))

	xSpans := buildAreaSpans(srcW, dstW)
	ySpans := buildAreaSpans(srcH, dstH)

	if !hasAlpha {
		hRow := make([]float64, dstW*3)
		acc := make([]float64, dstW*3)
		cachedSY := -1

		computeHorizRow := func(sy int) {
			sRow := src.Pix[sy*src.Stride:]
			for dx := 0; dx < dstW; dx++ {
				xs := xSpans[dx]
				o0 := xs.i0 * 4
				rowR := xs.leftW * float64(sRow[o0])
				rowG := xs.leftW * float64(sRow[o0+1])
				rowB := xs.leftW * float64(sRow[o0+2])
				if xs.i1 > xs.i0+1 {
					var midR, midG, midB uint32
					for sx := xs.i0 + 1; sx < xs.i1-1; sx++ {
						off := sx * 4
						midR += uint32(sRow[off])
						midG += uint32(sRow[off+1])
						midB += uint32(sRow[off+2])
					}
					oLast := (xs.i1 - 1) * 4
					rowR += float64(midR) + xs.rightW*float64(sRow[oLast])
					rowG += float64(midG) + xs.rightW*float64(sRow[oLast+1])
					rowB += float64(midB) + xs.rightW*float64(sRow[oLast+2])
				}
				base := dx * 3
				hRow[base] = rowR
				hRow[base+1] = rowG
				hRow[base+2] = rowB
			}
			cachedSY = sy
		}

		for dy := 0; dy < dstH; dy++ {
			ys := ySpans[dy]
			clear(acc)
			for sy := ys.i0; sy < ys.i1; sy++ {
				var wy float64
				switch {
				case sy == ys.i0:
					wy = ys.leftW
				case sy == ys.i1-1:
					wy = ys.rightW
				default:
					wy = 1.0
				}
				if wy <= 0 {
					continue
				}
				if sy != cachedSY {
					computeHorizRow(sy)
				}
				if wy == 1.0 {
					for i := range acc {
						acc[i] += hRow[i]
					}
				} else {
					for i := range acc {
						acc[i] += wy * hRow[i]
					}
				}
			}

			dRow := dst.Pix[dy*dst.Stride:]
			for dx := 0; dx < dstW; dx++ {
				sumW := xSpans[dx].totalW * ys.totalW
				if sumW <= 0 {
					continue
				}
				invW := 1.0 / sumW
				base := dx * 3
				dOff := dx * 4
				dRow[dOff] = clampUint8(acc[base] * invW)
				dRow[dOff+1] = clampUint8(acc[base+1] * invW)
				dRow[dOff+2] = clampUint8(acc[base+2] * invW)
				dRow[dOff+3] = 255
			}
		}
		return dst
	}

	// Premultiplied alpha path.
	hRow := make([]float64, dstW*4)
	acc := make([]float64, dstW*4)
	cachedSY := -1

	computeHorizRowAlpha := func(sy int) {
		sRow := src.Pix[sy*src.Stride:]
		for dx := 0; dx < dstW; dx++ {
			xs := xSpans[dx]
			o0 := xs.i0 * 4
			wa0 := xs.leftW * float64(sRow[o0+3])
			rowR := wa0 * float64(sRow[o0])
			rowG := wa0 * float64(sRow[o0+1])
			rowB := wa0 * float64(sRow[o0+2])
			rowA := wa0
			if xs.i1 > xs.i0+1 {
				var midR, midG, midB, midA uint32
				for sx := xs.i0 + 1; sx < xs.i1-1; sx++ {
					off := sx * 4
					a := uint32(sRow[off+3])
					midR += uint32(sRow[off]) * a
					midG += uint32(sRow[off+1]) * a
					midB += uint32(sRow[off+2]) * a
					midA += a
				}
				oLast := (xs.i1 - 1) * 4
				waLast := xs.rightW * float64(sRow[oLast+3])
				rowR += float64(midR) + waLast*float64(sRow[oLast])
				rowG += float64(midG) + waLast*float64(sRow[oLast+1])
				rowB += float64(midB) + waLast*float64(sRow[oLast+2])
				rowA += float64(midA) + waLast
			}
			base := dx * 4
			hRow[base] = rowR
			hRow[base+1] = rowG
			hRow[base+2] = rowB
			hRow[base+3] = rowA
		}
		cachedSY = sy
	}

	for dy := 0; dy < dstH; dy++ {
		ys := ySpans[dy]
		clear(acc)
		for sy := ys.i0; sy < ys.i1; sy++ {
			var wy float64
			switch {
			case sy == ys.i0:
				wy = ys.leftW
			case sy == ys.i1-1:
				wy = ys.rightW
			default:
				wy = 1.0
			}
			if wy <= 0 {
				continue
			}
			if sy != cachedSY {
				computeHorizRowAlpha(sy)
			}
			if wy == 1.0 {
				for i := range acc {
					acc[i] += hRow[i]
				}
			} else {
				for i := range acc {
					acc[i] += wy * hRow[i]
				}
			}
		}

		dRow := dst.Pix[dy*dst.Stride:]
		for dx := 0; dx < dstW; dx++ {
			sumW := xSpans[dx].totalW * ys.totalW
			if sumW <= 0 {
				continue
			}
			base := dx * 4
			sumA := acc[base+3]
			outA := clampUint8(sumA / sumW)
			dOff := dx * 4
			if outA == 0 || sumA <= 0 {
				dRow[dOff] = 0
				dRow[dOff+1] = 0
				dRow[dOff+2] = 0
				dRow[dOff+3] = 0
			} else {
				invA := 1.0 / sumA
				dRow[dOff] = clampUint8(acc[base] * invA)
				dRow[dOff+1] = clampUint8(acc[base+1] * invA)
				dRow[dOff+2] = clampUint8(acc[base+2] * invA)
				dRow[dOff+3] = outA
			}
		}
	}
	return dst
}

// resizeNRGBABilinear performs bilinear interpolation for modest downscaling (<=2x),
// using premultiplied alpha weighting when hasAlpha is true.
func resizeNRGBABilinear(src *image.NRGBA, dstW, dstH int, hasAlpha bool) *image.NRGBA {
	srcW := src.Bounds().Dx()
	srcH := src.Bounds().Dy()
	dst := image.NewNRGBA(image.Rect(0, 0, dstW, dstH))

	scaleX := float64(srcW) / float64(dstW)
	scaleY := float64(srcH) / float64(dstH)
	maxX := float64(srcW - 1)
	maxY := float64(srcH - 1)

	for dy := 0; dy < dstH; dy++ {
		sy := (float64(dy)+0.5)*scaleY - 0.5
		if sy < 0 {
			sy = 0
		} else if sy > maxY {
			sy = maxY
		}
		y0 := int(math.Floor(sy))
		y1 := y0 + 1
		if y1 >= srcH {
			y1 = srcH - 1
		}
		ty := sy - float64(y0)
		wy0 := 1.0 - ty
		wy1 := ty

		row0 := src.Pix[y0*src.Stride:]
		row1 := src.Pix[y1*src.Stride:]
		dRow := dst.Pix[dy*dst.Stride:]

		for dx := 0; dx < dstW; dx++ {
			sx := (float64(dx)+0.5)*scaleX - 0.5
			if sx < 0 {
				sx = 0
			} else if sx > maxX {
				sx = maxX
			}
			x0 := int(math.Floor(sx))
			x1 := x0 + 1
			if x1 >= srcW {
				x1 = srcW - 1
			}
			tx := sx - float64(x0)

			w00 := (1.0 - tx) * wy0
			w10 := tx * wy0
			w01 := (1.0 - tx) * wy1
			w11 := tx * wy1

			o0 := x0 * 4
			o1 := x1 * 4
			dOff := dx * 4

			if !hasAlpha {
				r := w00*float64(row0[o0]) + w10*float64(row0[o1]) + w01*float64(row1[o0]) + w11*float64(row1[o1])
				g := w00*float64(row0[o0+1]) + w10*float64(row0[o1+1]) + w01*float64(row1[o0+1]) + w11*float64(row1[o1+1])
				bv := w00*float64(row0[o0+2]) + w10*float64(row0[o1+2]) + w01*float64(row1[o0+2]) + w11*float64(row1[o1+2])
				dRow[dOff] = clampUint8(r)
				dRow[dOff+1] = clampUint8(g)
				dRow[dOff+2] = clampUint8(bv)
				dRow[dOff+3] = 255
			} else {
				a00 := w00 * float64(row0[o0+3])
				a10 := w10 * float64(row0[o1+3])
				a01 := w01 * float64(row1[o0+3])
				a11 := w11 * float64(row1[o1+3])
				sumA := a00 + a10 + a01 + a11
				outA := clampUint8(sumA)
				if outA == 0 || sumA <= 0 {
					dRow[dOff] = 0
					dRow[dOff+1] = 0
					dRow[dOff+2] = 0
					dRow[dOff+3] = 0
				} else {
					invA := 1.0 / sumA
					r := (a00*float64(row0[o0]) + a10*float64(row0[o1]) + a01*float64(row1[o0]) + a11*float64(row1[o1])) * invA
					g := (a00*float64(row0[o0+1]) + a10*float64(row0[o1+1]) + a01*float64(row1[o0+1]) + a11*float64(row1[o1+1])) * invA
					bv := (a00*float64(row0[o0+2]) + a10*float64(row0[o1+2]) + a01*float64(row1[o0+2]) + a11*float64(row1[o1+2])) * invA
					dRow[dOff] = clampUint8(r)
					dRow[dOff+1] = clampUint8(g)
					dRow[dOff+2] = clampUint8(bv)
					dRow[dOff+3] = outA
				}
			}
		}
	}
	return dst
}

func clampUint8(v float64) uint8 {
	if v <= 0 {
		return 0
	}
	if v >= 255 {
		return 255
	}
	return uint8(v + 0.5)
}
