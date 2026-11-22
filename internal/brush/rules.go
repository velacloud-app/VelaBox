package brush

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"velabox/internal/model"
)

const (
	bytesPerGB                = 1024 * 1024 * 1024
	minAvgUpSpeedGraceSeconds = 600 // 10-minute grace period before enforcing MinAvgUpSpeedKB
)

var (
	freeDeadlineRFC3339Layouts = []string{time.RFC3339Nano, time.RFC3339}
	freeDeadlineLocalLayouts   = []string{
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04",
		"20060102_1504",
	}
)

type compiledBrushRule struct {
	rule      model.BrushRule
	includeRe *regexp.Regexp
	excludeRe *regexp.Regexp
}

func compileBrushRule(rule model.BrushRule) (*compiledBrushRule, error) {
	cr := &compiledBrushRule{rule: rule}
	if s := strings.TrimSpace(rule.IncludeRegex); s != "" {
		re, err := regexp.Compile(s)
		if err != nil {
			return nil, fmt.Errorf("invalid include_regex %q: %w", s, err)
		}
		cr.includeRe = re
	}
	if s := strings.TrimSpace(rule.ExcludeRegex); s != "" {
		re, err := regexp.Compile(s)
		if err != nil {
			return nil, fmt.Errorf("invalid exclude_regex %q: %w", s, err)
		}
		cr.excludeRe = re
	}
	return cr, nil
}

// MatchBrushRule evaluates whether a candidate MTeamTorrent satisfies a BrushRule.
// Returns (true, "", nil) if matched, or (false, reason, nil) if filtered out.
func MatchBrushRule(rule model.BrushRule, item model.MTeamTorrent, now time.Time) (bool, string, error) {
	cr, err := compileBrushRule(rule)
	if err != nil {
		return false, "", err
	}
	ok, reason := cr.match(item, now)
	return ok, reason, nil
}

func (cr *compiledBrushRule) match(item model.MTeamTorrent, now time.Time) (bool, string) {
	r := cr.rule

	// Promotion checks
	if r.DoubleFreeOnly {
		if !item.DoubleFree && !strings.EqualFold(item.Discount, "_2X_FREE") {
			return false, "not_double_free"
		}
	} else if r.FreeOnly {
		isFree := item.Free || item.DoubleFree ||
			strings.EqualFold(item.Discount, "FREE") ||
			strings.EqualFold(item.Discount, "_2X_FREE")
		if !isFree {
			return false, "not_free"
		}
	}
	if (r.DoubleFreeOnly || r.FreeOnly) && strings.TrimSpace(item.DiscountEndTime) != "" && !now.IsZero() {
		if deadline, err := ParseFreeDeadline(item.DiscountEndTime, now.Location()); err == nil {
			if !deadline.After(now) {
				return false, "free_expired"
			}
		}
	}

	// H&R check
	if r.ExcludeHR && item.HR {
		return false, "hr_excluded"
	}

	// Size checks
	if r.MinSizeGB > 0 {
		minBytes := int64(r.MinSizeGB * float64(bytesPerGB))
		if item.Size < minBytes {
			return false, "below_min_size"
		}
	}
	if r.MaxSizeGB > 0 {
		maxBytes := int64(r.MaxSizeGB * float64(bytesPerGB))
		if item.Size <= 0 || item.Size > maxBytes {
			return false, "above_max_size"
		}
	}

	// Seeder count checks
	if r.MinSeeders > 0 && item.Seeders < r.MinSeeders {
		return false, "below_min_seeders"
	}
	if r.MaxSeeders > 0 && item.Seeders > r.MaxSeeders {
		return false, "above_max_seeders"
	}

	// Publish age check
	if r.MaxPubAgeHours > 0 && !item.CreatedDate.IsZero() {
		ageHours := now.Sub(item.CreatedDate).Hours()
		if ageHours > r.MaxPubAgeHours {
			return false, "too_old"
		}
	}

	// Title regex checks
	if cr.includeRe != nil && !cr.includeRe.MatchString(item.Title) {
		return false, "include_regex_mismatch"
	}
	if cr.excludeRe != nil && cr.excludeRe.MatchString(item.Title) {
		return false, "exclude_regex_matched"
	}

	return true, ""
}

// matchPreEnrich runs cheap, detail-independent checks (size when known, publish age,
// and title include/exclude regexes) on RSS candidates before invoking M-Team GetDetail.
func (cr *compiledBrushRule) matchPreEnrich(item model.MTeamTorrent, now time.Time) (bool, string) {
	r := cr.rule

	if item.Size > 0 {
		if r.MinSizeGB > 0 {
			minBytes := int64(r.MinSizeGB * float64(bytesPerGB))
			if item.Size < minBytes {
				return false, "below_min_size"
			}
		}
		if r.MaxSizeGB > 0 {
			maxBytes := int64(r.MaxSizeGB * float64(bytesPerGB))
			if item.Size > maxBytes {
				return false, "above_max_size"
			}
		}
	}

	if r.MaxPubAgeHours > 0 && !item.CreatedDate.IsZero() {
		if now.Sub(item.CreatedDate).Hours() > r.MaxPubAgeHours {
			return false, "too_old"
		}
	}

	if item.Title != "" {
		if cr.includeRe != nil && !cr.includeRe.MatchString(item.Title) {
			return false, "include_regex_mismatch"
		}
		if cr.excludeRe != nil && cr.excludeRe.MatchString(item.Title) {
			return false, "exclude_regex_matched"
		}
	}

	return true, ""
}

// ParseFreeDeadline parses a torrent's free promotion deadline string.
// Supports Unix timestamps (seconds or milliseconds), RFC3339,
// "2006-01-02 15:04:05", "2006-01-02T15:04:05", and "20060102_1504".
func ParseFreeDeadline(raw string, loc *time.Location) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, errors.New("empty free deadline")
	}
	if loc == nil {
		loc = time.Local
	}

	// Unix timestamp (ms or s)
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n > 1e12 {
			return time.UnixMilli(n).In(loc), nil
		}
		if n > 1e9 {
			return time.Unix(n, 0).In(loc), nil
		}
	}

	for _, layout := range freeDeadlineRFC3339Layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	for _, layout := range freeDeadlineLocalLayouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid free deadline format: %q", s)
}

// CheckRemoveRule checks whether a qBittorrent torrent satisfies any configured BrushRemoveRule.
// Returns (true, reason) if the torrent should be deleted.
func CheckRemoveRule(rule model.BrushRemoveRule, qt model.QBTorrent, now time.Time) (bool, string) {
	nowUnix := now.Unix()
	isCompleted := qt.Progress >= 1.0

	// Compute elapsed download/active seconds
	var dlSec int64
	if qt.AddedOn > 0 && nowUnix > qt.AddedOn {
		dlSec = nowUnix - qt.AddedOn
	} else if qt.TimeActive > 0 {
		dlSec = qt.TimeActive
	}

	// Compute seeding seconds
	seedingSec := qt.SeedingTime
	if seedingSec <= 0 && isCompleted && qt.CompletionOn > 0 && nowUnix > qt.CompletionOn {
		seedingSec = nowUnix - qt.CompletionOn
	}

	// Compute inactive seconds
	var inactiveSec int64
	if qt.LastActivity > 0 && nowUnix > qt.LastActivity {
		inactiveSec = nowUnix - qt.LastActivity
	}

	// Compute effective share ratio
	ratio := qt.Ratio
	if ratio <= 0 && qt.Uploaded > 0 {
		denom := qt.TotalSize
		if denom <= 0 {
			denom = qt.Size
		}
		if denom > 0 {
			ratio = float64(qt.Uploaded) / float64(denom)
		}
	}

	// 1. MaxSeedingHours (completed / seeding torrents)
	if rule.MaxSeedingHours > 0 && seedingSec > 0 {
		if float64(seedingSec) >= rule.MaxSeedingHours*3600 {
			return true, "max_seeding_hours"
		}
	}

	// 2. MinRatio (delete once target share ratio is achieved)
	if rule.MinRatio > 0 && ratio >= rule.MinRatio {
		return true, "min_ratio_reached"
	}

	// 3. MaxDownloadHours (still-downloading torrents exceeding time limit)
	if rule.MaxDownloadHours > 0 && !isCompleted && dlSec > 0 {
		if float64(dlSec) >= rule.MaxDownloadHours*3600 {
			return true, "max_download_hours"
		}
	}

	// 4. MinAvgUpSpeedKB (delete torrents with average upload speed below threshold after grace period)
	if rule.MinAvgUpSpeedKB > 0 {
		elapsed := dlSec
		if elapsed <= 0 {
			elapsed = seedingSec
		}
		if elapsed >= minAvgUpSpeedGraceSeconds {
			avgUpBytesPerSec := float64(qt.Uploaded) / float64(elapsed)
			if avgUpBytesPerSec < rule.MinAvgUpSpeedKB*1024 {
				return true, "min_avg_up_speed"
			}
		}
	}

	// 5. MaxInactiveHours (delete torrents idle for too long)
	if rule.MaxInactiveHours > 0 && inactiveSec > 0 {
		if float64(inactiveSec) >= rule.MaxInactiveHours*3600 {
			return true, "max_inactive_hours"
		}
	}

	// 6. MaxUploadedGB (delete once uploaded volume reaches threshold)
	if rule.MaxUploadedGB > 0 {
		if float64(qt.Uploaded) >= rule.MaxUploadedGB*float64(bytesPerGB) {
			return true, "max_uploaded_gb"
		}
	}

	return false, ""
}

// SelectFractionFiles selects file indices to keep (up to TargetRatio / MaxSizeGB)
// and returns the remaining file indices to skip (set to priority 0).
func SelectFractionFiles(files []model.QBTorrentFile, rule model.FractionRule) (keepIDs, skipIDs []int, selectedBytes, totalBytes int64, err error) {
	if len(files) == 0 {
		return nil, nil, 0, 0, errors.New("no files in torrent")
	}

	for _, f := range files {
		if f.Size > 0 {
			totalBytes += f.Size
		}
	}
	if totalBytes <= 0 {
		return nil, nil, 0, 0, errors.New("torrent total file size is 0")
	}

	target := float64(totalBytes)
	if rule.TargetRatio > 0 && rule.TargetRatio < 1.0 {
		target = float64(totalBytes) * rule.TargetRatio
	}
	if rule.MaxSizeGB > 0 {
		capBytes := rule.MaxSizeGB * float64(bytesPerGB)
		if capBytes < target {
			target = capBytes
		}
	}

	limitBytes := int64(target)
	if limitBytes <= 0 {
		return nil, nil, 0, totalBytes, errors.New("computed fraction target size is 0")
	}

	for _, f := range files {
		if selectedBytes+f.Size <= limitBytes {
			selectedBytes += f.Size
			keepIDs = append(keepIDs, f.Index)
		} else {
			skipIDs = append(skipIDs, f.Index)
		}
	}

	if len(keepIDs) == 0 {
		return nil, nil, 0, totalBytes, fmt.Errorf("no files fit within fraction target (%d bytes)", limitBytes)
	}

	return keepIDs, skipIDs, selectedBytes, totalBytes, nil
}
