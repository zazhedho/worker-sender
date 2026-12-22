package message

type Status string

const (
	Queued     Status = "queued"
	Published  Status = "published"
	Processing Status = "processing"
	Retrying   Status = "retrying"
	Sent       Status = "sent"
	Failed     Status = "failed"
)

func (s Status) Terminal() bool { return s == Sent || s == Failed }

type Job struct {
	ID, Channel, Type, SenderID, Recipient, Subject, Status string
	Attempts                                                int
}
