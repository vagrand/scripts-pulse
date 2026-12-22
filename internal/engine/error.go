package engine

type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string { return e.Message }

func invalid(message string) error {
	return &Error{Status: 422, Code: "validation", Message: message}
}

func missing(message string) error {
	return &Error{Status: 404, Code: "not_found", Message: message}
}
