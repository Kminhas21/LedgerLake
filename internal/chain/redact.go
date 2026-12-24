package chain

// RPC providers put the API key in the URL's path, and net/url, net/http and
// the websocket dialer all quote that URL in their error text. Every error
// Client returns goes through redactor so Error() keeps scheme and host at most.

import (
	"net/url"
	"regexp"
	"strings"
)

// urlInText matches a URL inside an error message, capturing its scheme and host.
var urlInText = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)(?:[^/?#\s"]*@)?([^/?#\s"]*)[^\s"]*`)

// redactor holds the parts of the configured URLs that can show up without a
// scheme in front, e.g. in a provider's error body.
type redactor []string

// add records rawURL's secret parts. New sorts them longest first, so a whole
// path is replaced before its segments.
//
// shortcut: single parts under 8 characters are not matched on their own, so
// that "v2" does not blank unrelated text; lower it if a provider issues keys
// that short.
func (r *redactor) add(rawURL string) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return // New rejects these without quoting them
	}
	if u.Scheme == "" || u.Host == "" {
		*r = append(*r, rawURL) // dialled as a file path, and quoted as one
	}
	for _, s := range []string{u.RequestURI(), u.EscapedPath(), u.Path} {
		if len(s) > 1 {
			*r = append(*r, s)
		}
	}
	parts := append(strings.Split(u.Path, "/"), u.Opaque, u.User.Username())
	if p, ok := u.User.Password(); ok {
		parts = append(parts, p)
	}
	for _, values := range u.Query() {
		parts = append(parts, values...)
	}
	for _, s := range parts {
		if len(s) >= 8 {
			*r = append(*r, s)
		}
	}
}

// wrap returns err with a redacted message, keeping it reachable through
// errors.Is and errors.As. A nil err stays nil.
func (r redactor) wrap(err error) error {
	if err == nil {
		return nil
	}
	msg := urlInText.ReplaceAllString(err.Error(), "$1$2")
	for _, s := range r {
		msg = strings.ReplaceAll(msg, s, "REDACTED")
	}
	return &redactedError{msg: msg, err: err}
}

type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }
