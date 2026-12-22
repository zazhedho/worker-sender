package queue

type Delivery interface {
	Body() []byte
	Header(string) (any, bool)
	Ack() error
	NackRequeue() error
	RejectDiscard() error
}

type Message struct{ delivery Delivery }

func NewMessage(delivery Delivery) *Message { return &Message{delivery: delivery} }

func (m *Message) Body() []byte { return m.delivery.Body() }

func (m *Message) Attempt() (int, bool, bool) {
	value, ok := m.delivery.Header("x-sender-attempt")
	if !ok {
		return 0, false, true
	}
	switch value := value.(type) {
	case int:
		if value < 0 || int64(value) > 1<<31-1 {
			return 0, true, false
		}
		return value, true, true
	case int32:
		if value < 0 {
			return 0, true, false
		}
		return int(value), true, true
	case int64:
		if value < 0 || value > 1<<31-1 {
			return 0, true, false
		}
		return int(value), true, true
	default:
		return 0, true, false
	}
}

func (m *Message) Ack() error           { return m.delivery.Ack() }
func (m *Message) NackRequeue() error   { return m.delivery.NackRequeue() }
func (m *Message) RejectDiscard() error { return m.delivery.RejectDiscard() }
