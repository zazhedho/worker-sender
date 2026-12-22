package queue

import "testing"

func TestAttemptHeaderTypes(t *testing.T) {
	tests := []struct {
		name  string
		value any
		ok    bool
		want  int
	}{
		{name: "int", value: 2, ok: true, want: 2},
		{name: "int32", value: int32(3), ok: true, want: 3},
		{name: "int64", value: int64(4), ok: true, want: 4},
		{name: "absent"},
		{name: "string", value: "2"},
		{name: "negative", value: int32(-1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			delivery := &deliveryStub{headers: map[string]any{"x-sender-attempt": test.value}}
			if test.name == "absent" {
				delivery.headers = nil
			}
			got, ok := NewMessage(delivery).Attempt()
			if got != test.want || ok != test.ok {
				t.Fatalf("Attempt = (%d, %t), want (%d, %t)", got, ok, test.want, test.ok)
			}
		})
	}
}

type deliveryStub struct {
	headers map[string]any
}

func (d *deliveryStub) Body() []byte { return []byte("body") }
func (d *deliveryStub) Header(name string) (any, bool) {
	value, ok := d.headers[name]
	return value, ok
}
func (*deliveryStub) Ack() error           { return nil }
func (*deliveryStub) NackRequeue() error   { return nil }
func (*deliveryStub) RejectDiscard() error { return nil }
