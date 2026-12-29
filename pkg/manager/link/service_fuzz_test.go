package link

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// linkProvider is both the debrid API (issues links, caches the current one
// like the account cache does) and the CDN that answers for them.
type linkProvider struct {
	debrid.Client
	cached types.DownloadLink
	status map[string]answer // by download URL
	next   answer            // what a newly issued link will answer
	issued int
}

type answer struct {
	status int
	xError string
}

var good = answer{status: http.StatusOK}

func (p *linkProvider) GetDownloadLink(_ context.Context, _ string, file *types.File) (types.DownloadLink, error) {
	if p.cached.Empty() {
		p.issued++
		url := fmt.Sprintf("https://cdn.invalid/%d", p.issued)
		p.status[url] = p.next
		p.cached = types.DownloadLink{Debrid: "torbox", Filename: file.Name, Link: file.Link, DownloadLink: url}
	}
	return p.cached, nil
}

func (p *linkProvider) DeleteLink(types.DownloadLink) error {
	p.cached = types.DownloadLink{}
	return nil
}

func (p *linkProvider) RoundTrip(req *http.Request) (*http.Response, error) {
	a := p.status[req.URL.String()]
	if a.status == 0 {
		return nil, fmt.Errorf("connection refused")
	}
	h := http.Header{}
	if a.xError != "" {
		h.Set("X-Error", a.xError)
	}
	return &http.Response{StatusCode: a.status, Header: h, Body: http.NoBody, Request: req}, nil
}

// answers are the ways a link can stop working without the account being at fault.
var answers = []answer{
	good, {}, {status: 400}, {status: 401}, {status: 403}, {status: 404}, {status: 405}, {status: 410},
	{status: 429}, {status: 500}, {status: 503}, {status: 404, xError: "link_not_found"},
	{status: 404, xError: "never_seen_before"}, {status: 410, xError: "link_expired"},
}

// FuzzReadRecoversOnceProviderIssuesWorkingLinks: whatever links did before,
//   - one GetLink never asks the provider for more than two links, and never
//     returns one the CDN has just rejected as expired;
//   - once the current link has stopped being honored (any 4xx a CDN uses for
//     that) and the provider issues working links again, a read succeeds.
func FuzzReadRecoversOnceProviderIssuesWorkingLinks(f *testing.F) {
	f.Add([]byte{2, 1, 5}, uint8(3)) // read, then the cached link starts to 404
	f.Add([]byte{0, 5, 2, 2}, uint8(0))
	f.Fuzz(func(t *testing.T, ops []byte, expiry uint8) {
		ctx := context.Background()
		p := &linkProvider{status: map[string]answer{}, next: good}
		clients := xsync.NewMap[string, debrid.Client]()
		clients.Store("torbox", p)
		s := New(clients, nil, nil, nil, &http.Client{Transport: p}, 0, zerolog.Nop())
		entry := &storage.Entry{
			InfoHash:       "hash",
			ActiveProvider: "torbox",
			Files:          map[string]*storage.File{"a.mkv": {Name: "a.mkv"}},
			Providers: map[string]*storage.ProviderEntry{"torbox": {
				ID: "1", Files: map[string]*storage.ProviderFile{"a.mkv": {Id: "1", Link: "torbox://1/1"}},
			}},
		}
		get := func() (types.DownloadLink, error) {
			before := p.issued
			dl, err := s.GetLink(ctx, entry, "a.mkv")
			if n := p.issued - before; n > 2 {
				t.Fatalf("one GetLink requested %d links", n)
			}
			return dl, err
		}

		for len(ops) >= 2 {
			a := answers[int(ops[1])%len(answers)]
			switch ops[0] % 3 {
			case 0:
				p.next = a
			case 1:
				p.status[p.cached.DownloadLink] = a
			case 2:
				clear := ops[1]%4 == 0
				if clear {
					s.Clear() // the daily reset: nothing is trusted from memory
				}
				dl, err := get()
				if clear && err == nil {
					if a := p.status[dl.DownloadLink]; a.status == 403 || a.status == 404 || a.status == 410 {
						t.Fatalf("GetLink returned a link the CDN answers with %d", a.status)
					}
				}
			}
			ops = ops[2:]
		}

		p.next = good
		if !p.cached.Empty() {
			gone := []int{400, 401, 403, 404, 410}
			p.status[p.cached.DownloadLink] = answer{status: gone[int(expiry)%len(gone)]}
		}
		// A stream opens the link and, if the CDN rejects it, refreshes once.
		dl, err := get()
		if err == nil && p.status[dl.DownloadLink] != good {
			if _, err = s.Refresh(ctx, entry, dl); err == nil {
				dl, err = get()
			}
		}
		if err != nil || p.status[dl.DownloadLink] != good {
			t.Fatalf("file still unreadable though the provider issues working links: %v", err)
		}
	})
}

// FuzzRefreshNeverPanicsAndStaysRecoverable: an entry whose file has no link
// yet is refreshed on read. Whatever the refresher answers,
//   - GetLink returns either an error or a usable link, and never panics;
//   - a failed read leaves the entry as it was, and unless the refresh found
//     the file gone, the error isn't permanent;
//   - once the refresher returns a complete entry, the read succeeds.
func FuzzRefreshNeverPanicsAndStaysRecoverable(f *testing.F) {
	f.Add([]byte{0}) // no entry and no error: still incomplete at the provider
	f.Add([]byte{1, 2, 3, 4, 5, 6})
	f.Fuzz(func(t *testing.T, refreshes []byte) {
		newEntry := func(link string) *storage.Entry {
			return &storage.Entry{
				InfoHash:       "hash",
				ActiveProvider: "torbox",
				Files:          map[string]*storage.File{"a.mkv": {Name: "a.mkv"}},
				Providers: map[string]*storage.ProviderEntry{"torbox": {
					ID: "1", Files: map[string]*storage.ProviderFile{"a.mkv": {Link: link}},
				}},
			}
		}
		var kind byte
		refresher := func(string) (*storage.Entry, error) {
			e := newEntry("torbox://1/1")
			switch kind {
			case 0:
				return nil, nil
			case 1:
				return nil, fmt.Errorf("provider unavailable")
			case 2:
				e.Files = nil
			case 3:
				e.Providers = nil
			case 4:
				e.Providers["torbox"].Files = nil
			case 5:
				e.Providers["torbox"].Files["a.mkv"].Link = ""
			}
			return e, nil
		}

		p := &linkProvider{status: map[string]answer{}, next: good}
		clients := xsync.NewMap[string, debrid.Client]()
		clients.Store("torbox", p)
		s := New(clients, refresher, nil, nil, &http.Client{Transport: p}, 0, zerolog.Nop())
		entry := newEntry("")
		for _, b := range append(refreshes, 6) { // 6: complete
			kind = b % 7
			unread := entry.Providers["torbox"].Files["a.mkv"].Link == ""
			dl, err := s.GetLink(context.Background(), entry, "a.mkv")
			if (err == nil) == dl.Empty() {
				t.Fatalf("refresh %d: link %q with error %v", kind, dl.DownloadLink, err)
			}
			if err == nil {
				continue
			}
			if !unread || kind == 6 {
				t.Fatalf("refresh %d: readable file failed: %v", kind, err)
			}
			if entry.Providers["torbox"].Files["a.mkv"].Link != "" {
				t.Fatalf("refresh %d: failed read changed the entry", kind)
			}
			if lerr := GetLinkError(err); lerr == nil || (kind < 2 && lerr.IsPermanent()) {
				t.Fatalf("refresh %d: temporary failure reported as permanent: %v", kind, err)
			}
		}
	})
}
