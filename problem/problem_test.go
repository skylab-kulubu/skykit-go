// Bu dosya skylab-kulubu/skynotify-backend@de5251439eeb problem_json_test.go
// dosyasından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

package problem_test

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/skylab-kulubu/skykit-go/problem"
)

// errorHandler is a service's error handler, the way SkyMail and SkyNotify
// write theirs.
func errorHandler(c fiber.Ctx, err error) error {
	var e *problem.Error
	if errors.As(err, &e) {
		return problem.SendError(c, e.Status, e)
	}
	var fe *fiber.Error
	if errors.As(err, &fe) {
		e = problem.FromFiberError(fe)
	} else {
		e = problem.ErrStatusInternalServer
	}
	return problem.SendError(c, e.Status, e)
}

func do(t *testing.T, app *fiber.App, method, target string) (*http.Response, map[string]any, string) {
	t.Helper()
	response, err := app.Test(httptest.NewRequest(method, target, nil))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("body %s: %v", raw, err)
	}
	return response, body, string(raw)
}

// Every error is an RFC 9457 problem: application/problem+json with type
// about:blank, the status's reason phrase as title, status, detail and the
// path without its query as instance; and, as extension members, the body
// SkyNotify and SkyMail answered before: code, message, params.
func TestErrorsAreProblemDetailsThatKeepTheOldBody(t *testing.T) {
	t.Parallel()
	app := fiber.New(fiber.Config{ErrorHandler: errorHandler})
	app.Post("/v1/approvals/:id/approve", func(fiber.Ctx) error {
		return problem.New("approval.state_conflict", "The request is not pending.", fiber.StatusConflict).
			WithParams(map[string]any{"state": "approved"})
	})
	app.Post("/v1/busy", func(fiber.Ctx) error {
		return problem.New("approval.busy", "Try again.", fiber.StatusServiceUnavailable).WithRetryAfter(5)
	})
	app.Get("/v1/boom", func(fiber.Ctx) error { return errors.New("a database password in an error") })

	for _, c := range []struct {
		method, target, instance string
		status                   int
		title, code              string
		params                   map[string]any
		retryAfter               string
	}{
		{fiber.MethodPost, "/v1/approvals/7/approve?x=secret@example.com", "/v1/approvals/7/approve", fiber.StatusConflict,
			"Conflict", "approval.state_conflict", map[string]any{"state": "approved"}, ""},
		{fiber.MethodPost, "/v1/busy", "/v1/busy", fiber.StatusServiceUnavailable, "Service Unavailable", "approval.busy", nil, "5"},
		{fiber.MethodGet, "/v1/boom", "/v1/boom", fiber.StatusInternalServerError, "Internal Server Error",
			problem.ErrStatusInternalServer.Code, nil, ""},
		// Fiber's own: a route that is not there.
		{fiber.MethodGet, "/v1/nowhere?token=abc", "/v1/nowhere", fiber.StatusNotFound, "Not Found", problem.ErrStatusNotFound.Code,
			map[string]any{"original_code": float64(404), "original_message": "Not Found"}, ""},
	} {
		t.Run(c.target, func(t *testing.T) {
			response, body, raw := do(t, app, c.method, c.target)
			if response.StatusCode != c.status {
				t.Fatalf("status %d, want %d", response.StatusCode, c.status)
			}
			if got := response.Header.Get(fiber.HeaderContentType); got != problem.ContentType {
				t.Errorf("Content-Type %q, want %s", got, problem.ContentType)
			}
			if got := response.Header.Get(fiber.HeaderRetryAfter); got != c.retryAfter {
				t.Errorf("Retry-After %q, want %q", got, c.retryAfter)
			}
			want := map[string]any{
				"type": "about:blank", "title": c.title, "status": float64(c.status),
				"detail": body["message"], "instance": c.instance, "code": c.code,
			}
			for key, value := range want {
				if body[key] != value {
					t.Errorf("%s = %#v, want %#v (body %s)", key, body[key], value, raw)
				}
			}
			if message, _ := body["message"].(string); message == "" {
				t.Errorf("message lost: %s", raw)
			}
			if strings.Contains(raw, "secret") || strings.Contains(raw, "token") || strings.Contains(raw, "password") {
				t.Errorf("the body hands back the query or the error: %s", raw)
			}
			if c.params != nil {
				params, _ := body["params"].(map[string]any)
				for key, value := range c.params {
					if params[key] != value {
						t.Errorf("params.%s = %#v, want %#v", key, params[key], value)
					}
				}
			} else if _, ok := body["params"]; ok {
				t.Errorf("params written without any: %s", raw)
			}
		})
	}
}

// The members are written code first, then the standard members, then the
// extensions by name; an extension never replaces a standard member.
func TestProblemMemberOrder(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(problem.Problem{
		Status: 409, Detail: "Taken.", Instance: "/v1/x", Code: "x.taken",
		Extensions: map[string]any{"status": 200, "zeta": 1, "alpha": []string{"a"}, "code": "other"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"code":"x.taken","type":"about:blank","title":"Conflict","status":409,"detail":"Taken.","instance":"/v1/x","alpha":["a"],"zeta":1}`
	if string(raw) != want {
		t.Fatalf("got  %s\nwant %s", raw, want)
	}
}

// core's problems: a title of its own, a detail, a code and fields that say
// how to fix the request; no code, no code member.
func TestProblemWithATitleOfItsOwnAndNoCode(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(problem.Problem{
		Type: "https://example.org/problems/x", Title: "Invalid lifecycle", Status: 400, Detail: "lifecycle must be one of active, archived",
		Extensions: map[string]any{"allowed": []string{"active", "archived"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"type":"https://example.org/problems/x","title":"Invalid lifecycle","status":400,"detail":"lifecycle must be one of active, archived","allowed":["active","archived"]}`
	if string(raw) != want {
		t.Fatalf("got  %s\nwant %s", raw, want)
	}
}

func TestProblemWithAnExtensionJSONCannotWriteFails(t *testing.T) {
	t.Parallel()
	_, err := json.Marshal(problem.Problem{Status: 500, Extensions: map[string]any{"f": func() {}}})
	if err == nil || !strings.Contains(err.Error(), `"f"`) {
		t.Fatalf("err %v, want one that names the member", err)
	}
}

// A problem another service answered reads back: the standard members and
// code into their fields, a member of the wrong type ignored (RFC 9457
// §3.1), everything else into Extensions.
func TestProblemReadsBack(t *testing.T) {
	t.Parallel()
	var p problem.Problem
	err := json.Unmarshal([]byte(`{"type":"about:blank","title":"Conflict","status":409,"detail":"Taken.",
		"instance":"/v1/x","code":"x.taken","message":"Taken.","params":{"n":2},"extra":null}`), &p)
	if err != nil {
		t.Fatal(err)
	}
	if p.Type != "" || p.Title != "Conflict" || p.Status != 409 || p.Detail != "Taken." || p.Instance != "/v1/x" || p.Code != "x.taken" {
		t.Fatalf("read %+v", p)
	}
	if p.Extensions["message"] != "Taken." || p.Extensions["params"].(map[string]any)["n"] != float64(2) {
		t.Fatalf("extensions %#v", p.Extensions)
	}
	if v, ok := p.Extensions["extra"]; !ok || v != nil {
		t.Fatalf("extra %#v %v", v, ok)
	}

	var wrong problem.Problem
	if err := json.Unmarshal([]byte(`{"status":"409","title":5,"code":["a"],"type":"https://example.org/t"}`), &wrong); err != nil {
		t.Fatal(err)
	}
	if wrong.Status != 0 || wrong.Title != "" || wrong.Code != "" || wrong.Type != "https://example.org/t" || len(wrong.Extensions) != 0 {
		t.Fatalf("read %+v", wrong)
	}

	for _, bad := range []string{`null`, `[]`, `"x"`, `{`} {
		var p problem.Problem
		if err := json.Unmarshal([]byte(bad), &p); err == nil {
			t.Fatalf("%s read as %+v", bad, p)
		}
	}
}

// Send fills in the instance and answers a status outside 100-599 as 500.
func TestSend(t *testing.T) {
	t.Parallel()
	app := fiber.New()
	app.Get("/v1/a/:id", func(c fiber.Ctx) error {
		return problem.Send(c, problem.Problem{Status: fiber.StatusUnprocessableEntity, Code: "a.invalid", Detail: "No."})
	})
	app.Get("/v1/zero", func(c fiber.Ctx) error { return problem.Send(c, problem.Problem{}) })
	app.Get("/v1/own", func(c fiber.Ctx) error {
		return problem.Send(c, problem.Problem{Status: 404, Instance: "/v1/own/elsewhere"})
	})

	response, body, raw := do(t, app, fiber.MethodGet, "/v1/a/42?q=x")
	if response.StatusCode != 422 || body["instance"] != "/v1/a/42" || body["title"] != "Unprocessable Entity" || body["code"] != "a.invalid" {
		t.Fatalf("%d %s", response.StatusCode, raw)
	}
	response, body, raw = do(t, app, fiber.MethodGet, "/v1/zero")
	if response.StatusCode != 500 || body["status"] != float64(500) || body["title"] != "Internal Server Error" {
		t.Fatalf("%d %s", response.StatusCode, raw)
	}
	if _, ok := body["code"]; ok {
		t.Fatalf("code without one: %s", raw)
	}
	_, body, raw = do(t, app, fiber.MethodGet, "/v1/own")
	if body["instance"] != "/v1/own/elsewhere" {
		t.Fatalf("instance replaced: %s", raw)
	}
}

// Write is Send for a net/http handler.
func TestWrite(t *testing.T) {
	t.Parallel()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/b?e=someone@example.com", nil)
	if err := problem.Write(recorder, request, problem.Problem{Status: 403, Code: "b.forbidden"}); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != 403 || recorder.Header().Get("Content-Type") != problem.ContentType {
		t.Fatalf("%d %q", recorder.Code, recorder.Header().Get("Content-Type"))
	}
	want := `{"code":"b.forbidden","type":"about:blank","title":"Forbidden","status":403,"detail":"","instance":"/v1/b"}`
	if got := recorder.Body.String(); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}

	recorder = httptest.NewRecorder()
	if err := problem.Write(recorder, nil, problem.Problem{Status: 99}); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != 500 || strings.Contains(recorder.Body.String(), "instance") {
		t.Fatalf("%d %s", recorder.Code, recorder.Body.String())
	}
}
