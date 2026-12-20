# Third-Party Notices

VelaBox is licensed under the [MIT License](./LICENSE).
This document lists the third-party open-source Go dependencies compiled into the VelaBox binary, optional container runtime packages, and UI theme palette attributions.

---

## 1. Compiled Go Dependencies (12 Modules)

All Go dependencies listed in `go.mod` use permissive open-source licenses compatible with the MIT License.

### Direct Dependencies

| Module | Version | License | Copyright / Upstream Notes |
| --- | --- | --- | --- |
| `golang.org/x/sys` | `v0.49.0` | BSD-3-Clause | Copyright 2009 The Go Authors |
| `golang.org/x/text` | `v0.44.0` | BSD-3-Clause | Copyright 2009 The Go Authors |
| `gopkg.in/yaml.v3` | `v3.0.1` | MIT & Apache-2.0 | Copyright (c) 2006-2011 Kirill Simonov (MIT, Go port of `libyaml`); Copyright 2011-2016 Canonical Ltd. (Apache-2.0) |
| `modernc.org/sqlite` | `v1.62.0` | BSD-3-Clause | Copyright (c) 2017 The Sqlite Authors; bundles SQLite (Public Domain) and `sqlite-vec` (MIT, Copyright (c) 2024 Alex Garcia) |

### Indirect Compiled Dependencies

| Module | Version | License | Copyright / Upstream Notes |
| --- | --- | --- | --- |
| `github.com/dustin/go-humanize` | `v1.1.0` | MIT | Copyright (c) 2005-2008 Dustin Sallings |
| `github.com/google/uuid` | `v1.6.0` | BSD-3-Clause | Copyright (c) 2009, 2014 Google Inc. |
| `github.com/mattn/go-isatty` | `v0.0.24` | MIT | Copyright (c) Yasuhiro MATSUMOTO |
| `github.com/ncruces/go-strftime` | `v1.1.0` | MIT | Copyright (c) 2022 Nuno Cruces |
| `github.com/remyoudompheng/bigfft` | `v0.0.0-20230129092748-24d4a6f8daec` | BSD-3-Clause | Copyright (c) 2012 The Go Authors |
| `modernc.org/libc` | `v1.80.1` | BSD-3-Clause | Copyright (c) 2017 The Libc Authors (includes Go runtime and musl libc notices per upstream `LICENSE-3RD-PARTY.md`) |
| `modernc.org/mathutil` | `v1.7.1` | BSD-3-Clause | Copyright (c) 2014 The mathutil Authors |
| `modernc.org/memory` | `v1.12.1` | BSD-3-Clause | Copyright (c) 2017 The Memory Authors (includes `mmap-go`, BSD-3-Clause, Copyright (c) 2011 Evan Shaw) |

---

## 2. Container Runtime Notice (Alpine Linux & FFmpeg)

- The standalone `velabox` Go binary is statically compiled with `CGO_ENABLED=0` and **does not** link against FFmpeg C libraries (`libavcodec`, `libavformat`, etc.).
- The official [`Dockerfile`](./Dockerfile) is based on **Alpine Linux 3.21** and installs external runtime packages via `apk`: `ca-certificates`, `tzdata`, `su-exec`, `wget`, and **`ffmpeg`**.
- **FFmpeg** is invoked strictly as an external standalone command-line tool (`ffmpeg` / `ffprobe` via `os/exec`) for optional live fMP4 remuxing, HLS transcoding, embedded subtitle extraction, and video-frame thumbnail generation.
- Depending on the Alpine Linux package build configuration, `ffmpeg` and its codec dependencies are distributed under the **GNU LGPL v2.1+**, **GNU GPL v2+**, and/or **GNU GPL v3+** licenses. Source code and exact package license metadata for Alpine packages are available from [Alpine Linux aports](https://gitlab.alpinelinux.org/alpine/aports) and [FFmpeg](https://ffmpeg.org/).
- If you redistribute Docker images built from this `Dockerfile`, please ensure your distribution complies with the applicable Alpine Linux and FFmpeg open-source license obligations (including corresponding source availability where required).

---

## 3. UI Theme Palette Attributions

The embedded offline Web UI (`internal/server/ui/index.html`) includes selectable light and dark color palettes inspired by and adapted from the following open-source theme projects:

- **Rosé Pine** (Dawn, Moon, and Main palettes) — [https://rosepinetheme.com/](https://rosepinetheme.com/), licensed under the **MIT License**.
- **Catppuccin** (Latte and Mocha palettes) — [https://catppuccin.com/](https://catppuccin.com/), licensed under the **MIT License**.
- **Vela Teal** — Original brand color palette by VelaCloud Infrastructure LLC.
