package utils

import (
	"fmt"
	"runtime/debug"

	"github.com/bytedance/sonic"
)

type FormulaErr struct {
	Err string
}

func (err *FormulaErr) Error() string {
	return err.Err
}

func (err *FormulaErr) MarshalJSON() ([]byte, error) {
	return sonic.Marshal(err.Err)
}

type AppError struct {
	Error   error
	Message string
	Code    int
}

// PanicToError turns panic into an error.
// It must be used with defer. (i.e. defer PanicToError())
func PanicToError(name string, err *error) {
	v := recover()
	if v == nil {
		return
	}

	e := fmt.Errorf("%s crashed: %v\n%s", name, v, debug.Stack())
	if err != nil {
		*err = e
	}
}
