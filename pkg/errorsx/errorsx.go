package errorsx

import "errors"

// Error is a typed error carrying an API code and HTTP status.
type Error struct {
	Code   string
	Status int
	Msg    string
	Err    error
}

func (e *Error) Error() string {
	if e.Msg == "" {
		return e.Err.Error()
	}
	return e.Msg
}

func (e *Error) Unwrap() error { return e.Err }

func New(code string, status int, msg string) *Error {
	return &Error{Code: code, Status: status, Msg: msg}
}

func Wrap(code string, status int, msg string, err error) *Error {
	return &Error{Code: code, Status: status, Msg: msg, Err: err}
}

func From(err error) (*Error, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e, true
	}
	return nil, false
}

func Code(err error) string {
	if e, ok := From(err); ok {
		return e.Code
	}
	return "internal"
}

func Status(err error) int {
	if e, ok := From(err); ok {
		return e.Status
	}
	return 500
}
