package errorx

import (
	"errors"
	"fmt"
)

type IErr interface {
	error
	Code() int32   // 与 Protobuf/游戏协议对齐 0 表示成功
	Msg() string   // 对外安全文案
	Unwrap() error // 接入标准库 errors.Is / errors.As
}

type Err struct {
	code  int32
	msg   string
	cause error
}

func NewStringErr(msg string, code ...int) *Err {
	e := &Err{
		msg:  msg,
		code: 500,
	}
	if len(code) > 0 {
		e.code = int32(code[0])
	}
	return e
}

func New(code int32, msg string) *Err {
	return &Err{code: code, msg: msg}
}

func (e *Err) Code() int32   { return e.code }
func (e *Err) Msg() string   { return e.msg }
func (e *Err) Unwrap() error { return e.cause }

func (e *Err) Error() string {
	if e.cause == nil {
		return fmt.Sprintf("[%d] %s", e.code, e.msg)
	}
	return fmt.Sprintf("[%d] %s: %v", e.code, e.msg, e.cause)
}

func (e *Err) Is(target error) bool {
	var t IErr
	if errors.As(target, &t) {
		return e.code == t.Code()
	}
	return false
}

func (e *Err) WithMsg(msg string) *Err {
	return &Err{code: e.code, msg: msg, cause: e.cause}
}

func (e *Err) WithMsgf(format string, args ...any) *Err {
	return &Err{code: e.code, msg: fmt.Sprintf(format, args...), cause: e.cause}
}

func (e *Err) Wrap(cause error) *Err {
	if cause == nil {
		return e
	}
	return &Err{code: e.code, msg: e.msg, cause: cause}
}

func (e *Err) Wrapf(cause error, format string, args ...any) *Err {
	if cause == nil {
		return e
	}
	return &Err{code: e.code, msg: e.msg, cause: fmt.Errorf("%s: %w", fmt.Sprintf(format, args...), cause)}
}

func From(err error, fallback *Err) IErr {
	if err == nil {
		return nil
	}
	var ie IErr
	if errors.As(err, &ie) {
		return ie
	}
	return fallback.Wrap(err)
}
