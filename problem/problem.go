// Bu paket skylab-kulubu/skynotify-backend@de5251439eeb internal/apperrors (apperror.go,
// errors.go, problem.go) ve skylab-kulubu/core-backend@1e82b093 internal/handlers/problem.go
// dosyalarından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

// Package problem writes and reads RFC 9457 problem details
// (application/problem+json), the error body of every SKY LAB API, and
// carries the application errors a handler returns (Error) to the error
// handler that answers them.
//
// A problem is the standard members (type, title, status, detail,
// instance), the extension member code, the stable reason a client branches
// on, and any further extension members (RFC 9457 §3.2). An Error adds
// message and params, the body SkyNotify and SkyMail answered before RFC
// 9457, so a client that reads them reads them as before.
//
// The instance is the request's path without its query: a query can carry
// an e-mail address or a share token, and the body would hand it back.
package problem

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"

	"github.com/gofiber/fiber/v3"
)

// ContentType is the media type of a problem (RFC 9457 §3).
const ContentType = "application/problem+json"

// BlankType is the type of a problem that is no more than what its status
// says (RFC 9457 §4.2.1); a Problem's zero Type.
const BlankType = "about:blank"

// Problem is a problem details object. The zero Type is BlankType and the
// zero Title the status's reason phrase, so a problem built from a status
// and a code needs nothing else.
//
// It is written code first, then type, title, status, detail and instance,
// then the extension members by name: a reader that prints only the head of
// a refusal still finds the code and the detail. RFC 9457 gives the order
// no meaning. The json tags are for API documentation generators; the
// encoding is MarshalJSON's.
type Problem struct {
	// Type is a URI that names the problem type; "" is BlankType.
	Type string `json:"type"`
	// Title is a short summary of the type; "" is the status's reason
	// phrase (http.StatusText).
	Title string `json:"title"`
	// Status is the HTTP status code.
	Status int `json:"status"`
	// Detail explains this occurrence, for a person.
	Detail string `json:"detail"`
	// Instance names this occurrence: the request's path, without its
	// query. Send and Write fill it in when it is "".
	Instance string `json:"instance,omitempty"`
	// Code is the stable, machine-readable reason (the extension member
	// code), left out when "".
	Code string `json:"code,omitempty"`
	// Extensions are further members, such as how to fix the request. A
	// member named like a standard member or code is left out: an
	// extension never replaces one.
	Extensions map[string]any `json:"-"`
}

// reserved are the members Problem's own fields write.
var reserved = []string{"code", "type", "title", "status", "detail", "instance"}

// MarshalJSON writes p in the order the type's comment gives.
func (p Problem) MarshalJSON() ([]byte, error) {
	typ := p.Type
	if typ == "" {
		typ = BlankType
	}
	title := p.Title
	if title == "" {
		title = http.StatusText(p.Status)
	}
	var b bytes.Buffer
	b.WriteByte('{')
	member := func(name string, value any) error {
		raw, err := json.Marshal(value)
		if err != nil {
			return fmt.Errorf("problem: member %q: %w", name, err)
		}
		if b.Len() > 1 {
			b.WriteByte(',')
		}
		key, _ := json.Marshal(name)
		b.Write(key)
		b.WriteByte(':')
		b.Write(raw)
		return nil
	}
	if p.Code != "" {
		_ = member("code", p.Code)
	}
	_ = member("type", typ)
	_ = member("title", title)
	_ = member("status", p.Status)
	_ = member("detail", p.Detail)
	if p.Instance != "" {
		_ = member("instance", p.Instance)
	}
	names := make([]string, 0, len(p.Extensions))
	for name := range p.Extensions {
		if !slices.Contains(reserved, name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		if err := member(name, p.Extensions[name]); err != nil {
			return nil, err
		}
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// UnmarshalJSON reads a problem another service answered. A standard
// member (or code) whose value is not of its type is ignored, as RFC 9457
// §3.1 says; every other member goes to Extensions. A missing type is
// BlankType, which Problem keeps as "".
func (p *Problem) UnmarshalJSON(data []byte) error {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(data, &members); err != nil {
		return err
	}
	if members == nil {
		return fmt.Errorf("problem: not a JSON object")
	}
	*p = Problem{}
	text := func(name string, dst *string) {
		if raw, ok := members[name]; ok {
			delete(members, name)
			var s string
			if json.Unmarshal(raw, &s) == nil {
				*dst = s
			}
		}
	}
	text("type", &p.Type)
	text("title", &p.Title)
	text("detail", &p.Detail)
	text("instance", &p.Instance)
	text("code", &p.Code)
	if raw, ok := members["status"]; ok {
		delete(members, "status")
		var status int
		if json.Unmarshal(raw, &status) == nil {
			p.Status = status
		}
	}
	if p.Type == BlankType {
		p.Type = ""
	}
	if len(members) > 0 {
		p.Extensions = make(map[string]any, len(members))
		for name, raw := range members {
			var value any
			if err := json.Unmarshal(raw, &value); err != nil {
				return err
			}
			p.Extensions[name] = value
		}
	}
	return nil
}

// status is p's status as a response's: 500 for one outside 100-599.
func (p Problem) status() int {
	if p.Status < 100 || p.Status > 599 {
		return http.StatusInternalServerError
	}
	return p.Status
}

// Instance is the path of c's request without its query, as a problem's
// instance.
func Instance(c fiber.Ctx) string {
	instance := c.Path()
	if u := c.Request().URI(); u != nil {
		if path := string(u.Path()); path != "" {
			instance = path
		}
	}
	return instance
}

// Send answers p as c's response. An Instance of "" is the request's path
// (Instance); a Status outside 100-599 is answered as 500.
func Send(c fiber.Ctx, p Problem) error {
	p.Status = p.status()
	if p.Instance == "" {
		p.Instance = Instance(c)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	c.Set(fiber.HeaderContentType, ContentType)
	return c.Status(p.Status).Send(raw)
}

// Write answers p to w, for a net/http handler. An Instance of "" is r's
// path (r may be nil); a Status outside 100-599 is answered as 500.
func Write(w http.ResponseWriter, r *http.Request, p Problem) error {
	p.Status = p.status()
	if p.Instance == "" && r != nil && r.URL != nil {
		p.Instance = r.URL.Path
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", ContentType)
	w.WriteHeader(p.Status)
	_, err = w.Write(raw)
	return err
}
