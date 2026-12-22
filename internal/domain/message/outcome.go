package message

import "errors"

var ErrLostRace = errors.New("message state changed concurrently")

type OutcomeKind uint8

const (
	OutcomeSent OutcomeKind = iota + 1
	OutcomeTemporary
	OutcomePermanent
)

type Outcome struct {
	Kind              OutcomeKind
	ProviderMessageID string
	Detail            string
	HTTPStatus        int
}
