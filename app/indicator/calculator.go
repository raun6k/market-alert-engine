package indicator

import "math"

// Calculator computes one indicator incrementally from closing prices. Values
// follow TA-Lib, the library whose functions the Twelve Data API mirrors:
// recursive averages start from a simple average.
type Calculator interface {
	// Push adds the close of the next closed candle.
	Push(price float64)
	// Value returns an output line; ok is false until enough candles closed.
	Value(output string) (value float64, ok bool)
	// Clone returns an independent copy.
	Clone() Calculator
}

// window keeps the last n closes, oldest at next once it is full.
type window struct {
	values []float64
	next   int
	full   bool
}

func newWindow(n int) window { return window{values: make([]float64, n)} }

func (w *window) push(v float64) {
	w.values[w.next] = v
	w.next++
	if w.next == len(w.values) {
		w.next, w.full = 0, true
	}
}

func (w *window) clone() window {
	c := *w
	c.values = append([]float64(nil), w.values...)
	return c
}

// mean adds the values up each time: a running sum would collect rounding
// errors, and candles close rarely enough for this not to matter.
func (w *window) mean() float64 {
	sum := 0.0
	for _, v := range w.values {
		sum += v
	}
	return sum / float64(len(w.values))
}

type sma struct{ window window }

func newSMA(a Args) Calculator { return &sma{newWindow(a.Int("time_period"))} }

func (s *sma) Push(price float64)           { s.window.push(price) }
func (s *sma) Value(string) (float64, bool) { return s.window.mean(), s.window.full }
func (s *sma) Clone() Calculator            { return &sma{s.window.clone()} }

// average is an exponential average that starts from a simple average of its
// first n values.
type average struct {
	n, seen int
	alpha   float64
	value   float64
}

func newAverage(n int) average { return average{n: n, alpha: 2 / float64(n+1)} }

// newWilder returns an average with Wilder's smoothing, as used by RSI.
func newWilder(n int) average { return average{n: n, alpha: 1 / float64(n)} }

func (a *average) push(v float64) {
	if a.seen < a.n {
		a.seen++
		a.value += v / float64(a.n)
		return
	}
	a.value += a.alpha * (v - a.value)
}

func (a *average) ready() bool { return a.seen == a.n }

type ema struct{ average average }

func newEMA(a Args) Calculator { return &ema{newAverage(a.Int("time_period"))} }

func (e *ema) Push(price float64)           { e.average.push(price) }
func (e *ema) Value(string) (float64, bool) { return e.average.value, e.average.ready() }
func (e *ema) Clone() Calculator            { c := *e; return &c }

type rsi struct {
	last       float64
	started    bool
	gain, loss average
}

func newRSI(a Args) Calculator {
	n := a.Int("time_period")
	return &rsi{gain: newWilder(n), loss: newWilder(n)}
}

func (r *rsi) Push(price float64) {
	if r.started {
		change := price - r.last
		r.gain.push(max(change, 0))
		r.loss.push(max(-change, 0))
	}
	r.last, r.started = price, true
}

func (r *rsi) Value(string) (float64, bool) {
	if !r.gain.ready() {
		return 0, false
	}
	if r.loss.value == 0 {
		return 100, true
	}
	return 100 * r.gain.value / (r.gain.value + r.loss.value), true
}

func (r *rsi) Clone() Calculator { c := *r; return &c }

// macd starts both averages on the same candle, so the faster one skips the
// first closes.
type macd struct {
	skip               int
	fast, slow, signal average
}

func newMACD(a Args) Calculator {
	fast, slow := a.Int("fast_period"), a.Int("slow_period")
	if fast > slow {
		fast, slow = slow, fast
	}
	return &macd{skip: slow - fast, fast: newAverage(fast), slow: newAverage(slow), signal: newAverage(a.Int("signal_period"))}
}

func (m *macd) Push(price float64) {
	m.slow.push(price)
	if m.skip > 0 {
		m.skip--
		return
	}
	m.fast.push(price)
	if m.slow.ready() {
		m.signal.push(m.fast.value - m.slow.value)
	}
}

func (m *macd) Value(output string) (float64, bool) {
	line := m.fast.value - m.slow.value
	switch output {
	case "macd_signal":
		return m.signal.value, m.signal.ready()
	case "macd_hist":
		return line - m.signal.value, m.signal.ready()
	default:
		return line, m.signal.ready()
	}
}

func (m *macd) Clone() Calculator { c := *m; return &c }

type bbands struct {
	window window
	width  float64
}

func newBBands(a Args) Calculator {
	if a["ma_type"] != "SMA" {
		return nil
	}
	return &bbands{newWindow(a.Int("time_period")), a.Float("sd")}
}

func (b *bbands) Push(price float64) { b.window.push(price) }

func (b *bbands) Value(output string) (float64, bool) {
	if !b.window.full {
		return 0, false
	}
	mean, squares := b.window.mean(), 0.0
	for _, v := range b.window.values {
		squares += (v - mean) * (v - mean)
	}
	deviation := b.width * math.Sqrt(squares/float64(len(b.window.values)))
	switch output {
	case "lower_band":
		return mean - deviation, true
	case "middle_band":
		return mean, true
	default:
		return mean + deviation, true
	}
}

func (b *bbands) Clone() Calculator { return &bbands{b.window.clone(), b.width} }

// roc compares the last close with the one n candles earlier, so it keeps n+1.
type roc struct{ window window }

func newROC(a Args) Calculator { return &roc{newWindow(a.Int("time_period") + 1)} }

func (r *roc) Push(price float64) { r.window.push(price) }

func (r *roc) Value(string) (float64, bool) {
	oldest := r.window.values[r.window.next]
	if !r.window.full || oldest == 0 {
		return 0, false
	}
	n := len(r.window.values)
	latest := r.window.values[(r.window.next+n-1)%n]
	return (latest/oldest - 1) * 100, true
}

func (r *roc) Clone() Calculator { return &roc{r.window.clone()} }
