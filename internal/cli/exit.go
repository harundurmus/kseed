package cli

type exitError struct {
	code int
	msg  string
}

func (e *exitError) Error() string { return e.msg }
func (e *exitError) Code() int     { return e.code }

// Coder is implemented by errors that carry a process exit code.
type Coder interface{ Code() int }
