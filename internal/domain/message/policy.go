package message

import (
	"strconv"
	"time"
)

type Policy struct {
	Windows map[string]time.Duration
	Delays  []time.Duration
}

func (p Policy) Window(typ string) (time.Duration, bool) {
	duration, ok := p.Windows[typ]
	return duration, ok
}

func (p Policy) Delay(attempts int) time.Duration {
	if len(p.Delays) == 0 {
		return 0
	}
	index := attempts - 1
	if index < 0 {
		index = 0
	}
	if index >= len(p.Delays) {
		index = len(p.Delays) - 1
	}
	return p.Delays[index]
}

func DelayLabel(delay time.Duration) string {
	switch {
	case delay%time.Hour == 0:
		return strconv.FormatInt(int64(delay/time.Hour), 10) + "h"
	case delay%time.Minute == 0:
		return strconv.FormatInt(int64(delay/time.Minute), 10) + "m"
	default:
		return strconv.FormatFloat(float64(delay)/float64(time.Second), 'f', -1, 64) + "s"
	}
}
