package engine

func (e *Engine) NowUnix() int64 {
	return e.now().Unix()
}
