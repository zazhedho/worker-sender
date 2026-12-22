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

func (m *Message) Attempt() (int, bool) {
	value, ok := m.delivery.Header("x-sender-attempt")
	if !ok {
		return 0, false
	}
	switch value := value.(type) {
	case int:
		if value < 0 {
			return 0, false
		}
		return value, true
	case int32:
		if value < 0 {
			return 0, false
		}
		return int(value), true
	case int64:
		maxInt := int64(^uint(0) >> 1)
		if value < 0 || value > maxInt {
			return 0, false
		}
		return int(value), true
	default:
		return 0, false
	}
}

func (m *Message) Ack() error           { return m.delivery.Ack() }
func (m *Message) NackRequeue() error   { return m.delivery.NackRequeue() }
func (m *Message) RejectDiscard() error { return m.delivery.RejectDiscard() }
