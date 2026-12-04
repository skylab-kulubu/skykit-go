// Bu dosya skylab-kulubu/skynotify-backend@de5251439eeb internal/apperrors/apperror.go ve
// internal/apperrors/problem.go dosyalarından uyarlanmıştır.
// Copyright (c) 2026 Enes Genç. MIT Lisansı; tam metin: THIRD_PARTY_NOTICES.md.

package problem

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/gofiber/fiber/v3"
)

// Error is an error a handler returns for the service's error handler to
// answer as a problem (SendError): a stable code, a message for a person,
// optional params, the status to answer with and, when positive, the
// Retry-After seconds.
type Error struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Params  map[string]any `json:"params,omitempty"`
	Status  int            `json:"-"`
	// RetryAfter, when positive, is the Retry-After header's seconds: the
	// request may be tried again then.
	RetryAfter int `json:"-"`
}

// New is an Error with code, message and status.
func New(code string, message string, status int) *Error {
	return &Error{Code: code, Message: message, Status: status}
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// WithParams is a copy of e with params.
func (e *Error) WithParams(params map[string]any) *Error {
	copied := *e
	copied.Params = params
	return &copied
}

// WithRetryAfter is a copy of e answered with a Retry-After of seconds.
func (e *Error) WithRetryAfter(seconds int) *Error {
	copied := *e
	copied.RetryAfter = seconds
	return &copied
}

// Is reports whether target is an Error with e's code, so errors.Is matches
// a copy made by WithParams or WithRetryAfter.
func (e *Error) Is(target error) bool {
	var t *Error
	if !errors.As(target, &t) {
		return false
	}
	return e.Code == t.Code
}

// Problem is e answered with status at instance: e's code, e's message as
// the detail and as the extension member message, and e's params as the
// extension member params when it has any.
func (e *Error) Problem(status int, instance string) Problem {
	extensions := map[string]any{"message": e.Message}
	if e.Params != nil {
		extensions["params"] = e.Params
	}
	return Problem{
		Status:     status,
		Detail:     e.Message,
		Instance:   instance,
		Code:       e.Code,
		Extensions: extensions,
	}
}

// SendError answers e with status as c's response: a problem (Send) at the
// request's path, with e's Retry-After when it has one.
func SendError(c fiber.Ctx, status int, e *Error) error {
	if e.RetryAfter > 0 {
		c.Set(fiber.HeaderRetryAfter, strconv.Itoa(e.RetryAfter))
	}
	return Send(c, e.Problem(status, Instance(c)))
}

// FromFiberError is the Error a *fiber.Error is answered with: the
// catalog's for 404, 405, 422 and 429, ErrUnknownError otherwise, keeping
// the status Fiber chose when it is a 4xx or 5xx (431 header too large, 413
// body too large, 400 malformed request: the client's error, not the
// service's). Fiber's code and message go to the params.
func FromFiberError(f *fiber.Error) *Error {
	var err Error
	switch f.Code {
	case fiber.StatusNotFound:
		err = *ErrStatusNotFound
	case fiber.StatusMethodNotAllowed:
		err = *ErrStatusMethodNotAllowed
	case fiber.StatusUnprocessableEntity:
		err = *ErrValidation
	case fiber.StatusTooManyRequests:
		err = *ErrStatusTooManyRequests
	default:
		err = *ErrUnknownError
		if f.Code >= 400 && f.Code < 600 {
			err.Status = f.Code
		}
	}
	return err.WithParams(map[string]any{
		"original_code":    f.Code,
		"original_message": f.Message,
	})
}
