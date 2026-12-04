package problem_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/skylab-kulubu/skykit-go/problem"
)

// A copy made with params or a Retry-After is still the same error to
// errors.Is, and the catalog's errors are not changed by it.
func TestErrorCopiesMatchByCode(t *testing.T) {
	t.Parallel()
	withParams := problem.ErrConflict.WithParams(map[string]any{"field": "name"})
	wrapped := fmt.Errorf("saving: %w", withParams.WithRetryAfter(3))
	if !errors.Is(wrapped, problem.ErrConflict) {
		t.Fatal("a copy of ErrConflict is not ErrConflict")
	}
	if errors.Is(wrapped, problem.ErrForbidden) {
		t.Fatal("ErrConflict matched ErrForbidden")
	}
	if problem.ErrConflict.Params != nil || problem.ErrConflict.RetryAfter != 0 {
		t.Fatal("the catalog's error was changed")
	}
	if errors.Is(errors.New("server.conflict"), problem.ErrConflict) {
		t.Fatal("a plain error matched by its text")
	}
	if got := withParams.Error(); got != "server.conflict: The resource conflicts with existing data." {
		t.Fatalf("Error() = %q", got)
	}
}

func TestErrorAsProblem(t *testing.T) {
	t.Parallel()
	p := problem.New("x.gone", "It is gone.", 410).Problem(410, "/v1/x")
	if p.Status != 410 || p.Code != "x.gone" || p.Detail != "It is gone." || p.Instance != "/v1/x" {
		t.Fatalf("%+v", p)
	}
	if p.Extensions["message"] != "It is gone." {
		t.Fatalf("message %#v", p.Extensions)
	}
	if _, ok := p.Extensions["params"]; ok {
		t.Fatal("params without any")
	}
}

// Fiber's own errors keep their status when it is the client's (431, 413,
// 400) and take the catalog's code for the ones it names.
func TestFromFiberError(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		in     *fiber.Error
		code   string
		status int
	}{
		{fiber.ErrNotFound, problem.ErrStatusNotFound.Code, 404},
		{fiber.ErrMethodNotAllowed, problem.ErrStatusMethodNotAllowed.Code, 405},
		{fiber.ErrUnprocessableEntity, problem.ErrValidation.Code, problem.ErrValidation.Status},
		{fiber.ErrTooManyRequests, problem.ErrStatusTooManyRequests.Code, 429},
		{fiber.ErrRequestHeaderFieldsTooLarge, problem.ErrUnknownError.Code, 431},
		{fiber.ErrRequestEntityTooLarge, problem.ErrUnknownError.Code, 413},
		{fiber.ErrBadRequest, problem.ErrUnknownError.Code, 400},
		{fiber.NewError(302, "Found"), problem.ErrUnknownError.Code, 500},
	} {
		got := problem.FromFiberError(c.in)
		if got.Code != c.code || got.Status != c.status {
			t.Errorf("%d: %s %d, want %s %d", c.in.Code, got.Code, got.Status, c.code, c.status)
		}
		if got.Params["original_code"] != c.in.Code || got.Params["original_message"] != c.in.Message {
			t.Errorf("%d: params %#v", c.in.Code, got.Params)
		}
	}
	if problem.ErrUnknownError.Status != 500 || problem.ErrUnknownError.Params != nil {
		t.Fatal("FromFiberError changed the catalog")
	}
}
