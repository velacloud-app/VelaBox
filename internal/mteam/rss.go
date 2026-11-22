package mteam

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"velabox/internal/model"
)

type rssDocument struct {
	XMLName xml.Name   `xml:"rss"`
	Version string     `xml:"version,attr"`
	Channel rssChannel `xml:"channel"`
}

type rssChannel struct {
	Title         string    `xml:"title"`
	Link          string    `xml:"link"`
	Description   string    `xml:"description"`
	Language      string    `xml:"language,omitempty"`
	Generator     string    `xml:"generator,omitempty"`
	TTL           int       `xml:"ttl,omitempty"`
	LastBuildDate string    `xml:"lastBuildDate,omitempty"`
	Items         []rssItem `xml:"item"`
}

type rssItem struct {
	Title       string        `xml:"title"`
	Description string        `xml:"description"`
	Link        string        `xml:"link"`
	PubDate     string        `xml:"pubDate,omitempty"`
	GUID        *rssGUID      `xml:"guid,omitempty"`
	Enclosure   *rssEnclosure `xml:"enclosure,omitempty"`
	Category    string        `xml:"category,omitempty"`
}

type rssGUID struct {
	IsPermaLink string `xml:"isPermaLink,attr,omitempty"`
	Value       string `xml:",chardata"`
}

type rssEnclosure struct {
	URL    string `xml:"url,attr"`
	Length string `xml:"length,attr"`
	Type   string `xml:"type,attr"`
}

var (
	rssExpiredSnippets = [][]byte{
		[]byte("RSS 链接已过期"),
		[]byte("RSS Link has expired"),
	}
	rssZonedDateLayouts = []string{
		time.RFC1123Z,
		time.RFC1123,
		time.RFC822Z,
		time.RFC822,
		"Mon, 2 Jan 2006 15:04:05 -0700",
		"Mon, 2 Jan 2006 15:04:05 MST",
		time.RFC3339Nano,
		time.RFC3339,
	}
	rssLocalDateLayouts = []string{
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04",
		"2006/01/02 15:04:05",
		"Mon, 02 Jan 2006 15:04:05",
		"Mon, 2 Jan 2006 15:04:05",
	}
)

// ParseRSS fetches and parses an RSS 2.0 feed into MTeamTorrent records.
// It supports both standard feeds with <enclosure url="..." length="..."/> and
// newer M-Team RSS feeds that provide only a <link> detail URL without <enclosure>.
func (c *Client) ParseRSS(ctx context.Context, rssURL string) ([]model.MTeamTorrent, error) {
	target := strings.TrimSpace(rssURL)
	if target == "" {
		return nil, errors.New("empty rss url")
	}
	status, body, err := c.doRequest(ctx, http.MethodGet, target, nil, "", "application/rss+xml, application/xml, text/xml, */*")
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("fetch rss failed with HTTP %d", status)
	}
	return parseRSSBytesWithLocation(body, c.location())
}

// ParseRSSBytes parses raw RSS 2.0 XML bytes into MTeamTorrent records.
func ParseRSSBytes(data []byte) ([]model.MTeamTorrent, error) {
	return parseRSSBytesWithLocation(data, defaultRSSLocation())
}

func defaultRSSLocation() *time.Location {
	return loadCachedLocation("Asia/Shanghai")
}

func parseRSSBytesWithLocation(data []byte, loc *time.Location) ([]model.MTeamTorrent, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, errors.New("empty rss response")
	}
	for _, snippet := range rssExpiredSnippets {
		if bytes.Contains(trimmed, snippet) {
			return nil, fmt.Errorf("rss link expired: %s", string(snippet))
		}
	}

	var doc rssDocument
	if err := xml.Unmarshal(trimmed, &doc); err != nil {
		return nil, fmt.Errorf("parse rss xml: %w", err)
	}

	torrents := make([]model.MTeamTorrent, 0, len(doc.Channel.Items))
	for _, item := range doc.Channel.Items {
		title := strings.TrimSpace(item.Title)
		if title == "" {
			continue
		}

		link := strings.TrimSpace(item.Link)
		var encURL string
		var size int64
		if item.Enclosure != nil {
			encURL = strings.TrimSpace(item.Enclosure.URL)
			if lenStr := strings.TrimSpace(item.Enclosure.Length); lenStr != "" {
				if parsedSize, err := strconv.ParseInt(lenStr, 10, 64); err == nil && parsedSize > 0 {
					size = parsedSize
				}
			}
		}

		if encURL == "" && link == "" && item.GUID != nil {
			guidVal := strings.TrimSpace(item.GUID.Value)
			if isHTTPURL(guidVal) {
				link = guidVal
			}
		}
		if encURL == "" && link == "" {
			continue
		}

		pageURL := link
		downloadURL := encURL
		if pageURL == "" {
			pageURL = encURL
		}
		if downloadURL == "" && strings.Contains(link, "api/rss/dl") {
			downloadURL = link
		}

		id := ""
		if link != "" {
			id = ExtractTorrentID(link)
		}
		if id == "" && encURL != "" {
			id = ExtractTorrentID(encURL)
		}

		pubDate, _ := parseRSSPubDateWithLocation(item.PubDate, loc)

		torrents = append(torrents, model.MTeamTorrent{
			ID:                   id,
			Title:                title,
			SmallDescr:           strings.TrimSpace(item.Description),
			Category:             strings.TrimSpace(item.Category),
			Size:                 size,
			UploadVolumeFactor:   1.0,
			DownloadVolumeFactor: 1.0,
			PageURL:              pageURL,
			DownloadURL:          downloadURL,
			CreatedDate:          pubDate,
		})
	}

	return torrents, nil
}

// BuildLargePackRSSXML generates a valid RSS 2.0 XML document for large-pack torrents.
func (c *Client) BuildLargePackRSSXML(torrents []model.MTeamTorrent) ([]byte, error) {
	siteLink := siteBaseURL(c.getConfig().MTeam.Domain)
	return BuildLargePackRSSXMLWithLink(siteLink, torrents)
}

// BuildLargePackRSSXMLWithLink generates a valid RSS 2.0 XML document with the specified channel link.
func BuildLargePackRSSXMLWithLink(channelLink string, torrents []model.MTeamTorrent) ([]byte, error) {
	if strings.TrimSpace(channelLink) == "" {
		channelLink = defaultDomain
	}

	now := time.Now()
	items := make([]rssItem, 0, len(torrents))
	for _, t := range torrents {
		link := strings.TrimSpace(t.PageURL)
		if link == "" && t.ID != "" {
			link = strings.TrimRight(channelLink, "/") + "/detail/" + t.ID
		}
		enclosureURL := strings.TrimSpace(t.DownloadURL)
		if enclosureURL == "" {
			enclosureURL = link
		}
		pub := t.CreatedDate
		if pub.IsZero() {
			pub = now
		}
		guidVal := enclosureURL
		if guidVal == "" {
			guidVal = t.ID
		}

		items = append(items, rssItem{
			Title:       t.Title,
			Description: t.SmallDescr,
			Link:        link,
			PubDate:     pub.Format(time.RFC1123Z),
			GUID: &rssGUID{
				IsPermaLink: "false",
				Value:       guidVal,
			},
			Enclosure: &rssEnclosure{
				URL:    enclosureURL,
				Length: strconv.FormatInt(t.Size, 10),
				Type:   "application/x-bittorrent",
			},
			Category: t.Category,
		})
	}

	doc := rssDocument{
		Version: "2.0",
		Channel: rssChannel{
			Title:         "M-Team Large Pack Torrents",
			Link:          channelLink,
			Description:   "Latest FREE/2XFREE large-pack torrents from M-Team",
			Language:      "zh-tw",
			Generator:     "VelaBox M-Team RSS Generator",
			TTL:           60,
			LastBuildDate: now.Format(time.RFC1123Z),
			Items:         items,
		},
	}

	encoded, err := xml.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal large pack rss xml: %w", err)
	}

	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	buf.Write(encoded)
	buf.WriteByte('\n')
	return buf.Bytes(), nil
}

func parseRSSPubDate(raw string) (time.Time, error) {
	return parseRSSPubDateWithLocation(raw, defaultRSSLocation())
}

func parseRSSPubDateWithLocation(raw string, loc *time.Location) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, errors.New("empty pubDate")
	}
	if loc == nil {
		loc = defaultRSSLocation()
	}
	for _, layout := range rssZonedDateLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	for _, layout := range rssLocalDateLayouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized rss pubDate %q", s)
}
